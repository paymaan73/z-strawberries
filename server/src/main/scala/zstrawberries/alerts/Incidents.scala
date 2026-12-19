// Turns the signals of one evaluation into incident changes and the messages to send:
//   - a group that fires and has no open incident opens one;
//   - an open incident whose group stopped firing for resolveAfterMinutes is resolved;
//   - an open incident is announced once (one message), unless its rule's quiet hours are
//     on, it was acknowledged, or its group had a message less than cooldownMinutes ago;
//     an incident still open after the quiet hours or the cooldown is announced then;
//   - optional reminders every remindEveryMinutes while open and not acknowledged;
//   - an announced incident gets one Resolved message.
// Pure: the runner stores what it returns and then sends the stored messages.
package zstrawberries.alerts

import java.time.{Instant, LocalTime, ZoneId}
import scala.util.Try
import zstrawberries.model.*

object Incidents:
  type Key = (String, String) // rule id, group

  /** The changed incidents, and when each group last fired (kept by the runner). */
  final case class Plan(changed: List[Incident], lastFiring: Map[Key, Long])

  /** `evaluated`: the rules that were looked at now (a cluster rule only on the default
    * project's leader); their open incidents may resolve. */
  def plan(
      state: AlertState,
      signals: Map[String, List[Signal]],
      evaluated: Set[String],
      lastFiring: Map[Key, Long],
      now: Long,
      newId: () => String): Plan =
    val work    = scala.collection.mutable.LinkedHashMap.from(state.incidents)
    val changed = scala.collection.mutable.LinkedHashSet.empty[String]
    var firing  = lastFiring
    def put(i: Incident): Unit = { work(i.id) = i; changed += i.id }
    def resolve(i: Incident, why: Option[String]): Unit =
      put(i.copy(resolvedAt = Some(now), detail = why.getOrElse(i.detail)))
      firing -= (i.ruleId -> i.group)
    val rules = state.rules.values.toList.sortBy(_.id)
    val latest = scala.collection.mutable.Map.empty[Key, Signal]

    for r <- rules do
      val opens = work.values.filter(i => i.open && i.ruleId == r.id).map(i => i.group -> i).toMap
      if !r.enabled then opens.values.foreach(resolve(_, Some("The rule was turned off.")))
      else if evaluated(r.id) then
        val sigs = signals.getOrElse(r.id, Nil)
        for s <- sigs do
          firing += (r.id -> s.group) -> now
          latest((r.id, s.group)) = s
          opens.get(s.group) match
            case Some(i) if Rules.counts(r.kind) =>
              put(i.copy(lastSeenAt = now, count = i.count + s.count, title = s.title,
                detail = s.detail, jobs = (s.jobs ++ i.jobs).distinct.take(5)))
            case Some(_) => () // still firing: nothing to store
            case None =>
              put(Incident(newId(), r.id, r.name, r.kind, r.severity, s.group, s.title, s.detail,
                s.labels, openedAt = now, lastSeenAt = now, count = s.count, jobs = s.jobs))
        for (g, i) <- opens if !sigs.exists(_.group == g) do
          val last = firing.getOrElse((r.id, g), i.lastSeenAt)
          if now - last >= r.resolveAfterMinutes.toLong * 60000L then resolve(i, None)

    for i <- work.values.toList if i.open && !state.rules.contains(i.ruleId) do
      resolve(i, Some("The rule was removed."))

    for i0 <- work.values.toList do
      val rule = state.rules.get(i0.ruleId)
      val i = latest.get((i0.ruleId, i0.group)).filter(_ => i0.open)
        .fold(i0)(s => i0.copy(title = s.title, detail = s.detail))
      val quiet = rule.flatMap(_.quietHours).exists(within(_, now))
      val targets = rule.fold(Nil)(targetsOf(_, i.severity, state.channels))
      def send(kind: NoticeKind, next: Incident): Unit =
        val notice = Option.when(targets.nonEmpty)(Notice(next.nextSeq, kind, now, targets))
        put(next.copy(nextSeq = next.nextSeq + notice.size, pending = next.pending ++ notice,
          lastNotifiedAt = Some(now)))
      if !quiet && rule.nonEmpty then
        val r = rule.get
        if i.open && i.announcedAt.isEmpty && i.ackedAt.isEmpty && r.enabled &&
            cooledDown(work.values, i, r, now) then
          send(NoticeKind.Opened, i.copy(announcedAt = Some(now)))
        else if i.open && i.announcedAt.isDefined && i.ackedAt.isEmpty &&
            r.remindEveryMinutes.exists(m => i.lastNotifiedAt.forall(now - _ >= m * 60000L)) then
          send(NoticeKind.Reminder, i)
        else if !i.open && i.announcedAt.isDefined && !i.resolvedNotified &&
            i.resolvedAt.exists(now - _ < 86400000L) then
          send(NoticeKind.Resolved, i.copy(resolvedNotified = true))
      // An incident resolved while its rule is gone still says so.
      else if rule.isEmpty && !i.open && i.announcedAt.isDefined && !i.resolvedNotified then
        put(i.copy(resolvedNotified = true))

    Plan(changed.toList.map(work), firing)

  // No other incident of the same rule and group sent a message within the cooldown.
  private def cooledDown(all: Iterable[Incident], i: Incident, r: AlertRule, now: Long): Boolean =
    val cooldown = r.cooldownMinutes.toLong * 60000L
    !all.exists(o => o.id != i.id && o.ruleId == i.ruleId && o.group == i.group &&
      o.lastNotifiedAt.exists(now - _ < cooldown))

  /** The channels a rule's message goes to: the rule's (or every enabled one), each only
    * for incidents of its minimum severity or higher. */
  def targetsOf(r: AlertRule, severity: Severity, channels: Map[String, AlertChannel])
      : List[String] =
    val named = if r.channels.isEmpty then channels.values.toList
                else r.channels.flatMap(channels.get)
    named.filter(c => c.enabled && severity.ordinal >= c.minSeverity.ordinal).map(_.name)
      .distinct.sorted

  /** True inside the quiet hours. A window may span midnight; from == to is no window. */
  def within(q: QuietHours, now: Long): Boolean =
    (for
      from <- Try(LocalTime.parse(q.from)).toOption
      to   <- Try(LocalTime.parse(q.to)).toOption
      zone <- Try(ZoneId.of(q.timeZone)).toOption
    yield
      val t = Instant.ofEpochMilli(now).atZone(zone).toLocalTime
      if from == to then false
      else if from.isBefore(to) then !t.isBefore(from) && t.isBefore(to)
      else !t.isBefore(from) || t.isBefore(to)
    ).getOrElse(false)
