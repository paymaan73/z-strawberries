// Runs one project's alert rules, next to its engine (so only on its leader):
//   every `every`: gather a Snapshot, evaluate the rules, plan the incidents (Incidents),
//   store the changed incidents with their messages, then send what is stored.
// A message is stored before it is sent and marked delivered after, one channel at a
// time; a send and its mark are one uninterruptible step. A handover interrupts the runner
// between steps only, so the next leader sends exactly what is still marked undelivered:
// no message twice, none lost. After a crash a message may go out twice; webhooks carry a
// stable X-ZS-Delivery id for that.
package zstrawberries.alerts

import zio.*
import zio.stream.*
import zstrawberries.engine.{Busy, Engine, Projects, Time}
import zstrawberries.model.*
import zstrawberries.store.JobStore

final class ProjectAlerts(
    engine: Engine,
    alerting: Alerting,
    lock: Semaphore,                        // one writer of alert state at a time
    firing: Ref[Map[Incidents.Key, Long]],  // when each group last fired (memory only)
    attempts: Ref[Vector[TimelineEvent]],   // failed attempts seen since the last round
    counted: Ref[Map[String, Long]],        // final failures counted lately: job@time -> at
    scanFrom: Ref[Long],                    // final failures are looked for from here
    down: Ref[Map[String, Long]],           // cluster: what is down, since when
    inFlight: Ref[Map[ProjectAlerts.Send, Option[Fiber.Runtime[Nothing, Unit]]]],
    started: Long
):
  private def store: JobStore = engine.store
  private def config = alerting.config
  val project: String = engine.project

  /** Evaluates the rules every `config.every`, forever (until the engine stops). */
  def run: URIO[Scope, Unit] =
    for
      // Senders end their current step before the engine's store closes (see the top).
      _ <- ZIO.addFinalizer(inFlight.get.flatMap(m => Fiber.interruptAll(m.values.flatten)))
      _ <- engine.recorder.liveEvents
             .filter(_.kind == EventKind.Retrying)
             .runForeach(e => attempts.update(a => (a :+ e).takeRight(10000)))
             .forkScoped
      _ <- (round.catchAllCause(c => ZIO.logWarningCause(s"alerts of project $project", c)) *>
             ZIO.sleep(config.every)).forever
    yield ()

  /** One evaluation round. */
  def round: Task[Unit] =
    lock.withPermit {
      for
        now     <- Time.now
        state   <- store.alerts
        may     <- alerting.mayWrite
        view    <- if needsCluster(state) then alerting.clusterView else ZIO.none
        snap    <- snapshot(state, now, view)
        rules    = state.rules.values.filter(r => r.enabled && evaluates(r, view)).toList
        signals  = rules.map(r => r.id -> Rules.evaluate(r, cut(r, snap, state))).toMap
        before  <- firing.get
        plan     = Incidents.plan(state, signals, rules.map(_.id).toSet, before, now,
                     () => java.util.UUID.randomUUID.toString)
        cursors  = rules.filter(r => Rules.counts(r.kind))
                     .map(r => r.id -> newest(cut(r, snap, state)))
                     .toMap
        _       <- ZIO.when(may)(ZIO.foreachDiscard(plan.changed)(i =>
                     store.saveAlert(AlertChange.IncidentSaved(i, cursors.getOrElse(i.ruleId, 0L))))
                     *> firing.set(plan.lastFiring))
      yield ()
    } *> deliverPending

  // ---- what the rules see ----

  private def needsCluster(s: AlertState): Boolean =
    project == Projects.builtInName && s.rules.values.exists(r => Rules.clusterWide(r.kind))

  // A cluster rule runs on the default project's leader, and only in a cluster.
  private def evaluates(r: AlertRule, view: Option[ClusterOverview]): Boolean =
    !Rules.clusterWide(r.kind) || (project == Projects.builtInName && view.isDefined)

  // A rule sees only the failures (and new error groups) it has not counted before (its
  // cursor is in the log).
  private def cut(r: AlertRule, s: Snapshot, state: AlertState): Snapshot =
    if !Rules.counts(r.kind) then s
    else
      val from = state.cursors.getOrElse(r.id, 0L)
      s.copy(failures = s.failures.filter(_.at > from), newErrors = s.newErrors.filter(_._2 > from))

  // The time of what a counting rule saw last, for its cursor.
  private def newest(s: Snapshot): Long =
    (s.failures.map(_.at) ++ s.newErrors.map(_._2)).maxOption.getOrElse(0L)

  private def snapshot(state: AlertState, now: Long, view: Option[ClusterOverview])
      : UIO[Snapshot] =
    val kinds = state.rules.values.filter(_.enabled).map(_.kind).toSet
    for
      failures <- if kinds(AlertKind.JobFailed) then failed(now)
                  else attempts.set(Vector.empty).as(Nil)
      ended    <- if !kinds(AlertKind.FailureRate) then ZIO.succeed(Nil)
                  else store.list(None, None, Int.MaxValue).map(_.filter(_.status.isFinished))
      queues   <- if kinds(AlertKind.QueueBacklog) || kinds(AlertKind.QueuePaused) then
                    engine.queues.infos
                  else ZIO.succeed(Nil)
      running  <- if kinds(AlertKind.JobStuck) then Busy.rows(engine) else ZIO.succeed(Nil)
      circuits <- if kinds(AlertKind.CircuitOpen) then engine.circuits.views else ZIO.succeed(Nil)
      drift    <- if kinds(AlertKind.SchemaDrift) then engine.schemas.recent
                  else ZIO.succeed(Map.empty)
      book     <- if kinds(AlertKind.NewError) || kinds(AlertKind.ErrorSpike) then
                    store.errors.map(Some(_))
                  else ZIO.none
      groups    = book.toList.flatMap(_.groups.values)
      // Seen first or regressed in the last 10 minutes (the rule's cursor drops the ones it
      // counted already); ignored groups never alert.
      fresh     = groups.filter(_.status == ErrorStatus.open).flatMap { g =>
                    val at = g.regressedAt.filter(_ >= g.firstSeen).getOrElse(g.firstSeen)
                    Option.when(at > now - ProjectAlerts.newErrorWindow)(g.view(now) -> at)
                  }
      spiking   = groups.filter(_.status == ErrorStatus.open).map(g => g.view(now) -> g.recent)
      since    <- down.updateAndGet(old =>
                    view.fold(Map.empty[String, Long])(v =>
                      Rules.downKeys(v).map(k => k -> old.getOrElse(k, now)).toMap))
    yield Snapshot(project, now, failures, ended, queues, running, view, since, circuits, drift,
      fresh, spiking)

  // Failed attempts come from the timeline as they happen; jobs that gave up from the
  // store (so none is missed when the live stream drops events under load).
  private def failed(now: Long): UIO[List[Failure]] =
    for
      events <- attempts.getAndSet(Vector.empty)
      tries  <- ZIO.foreach(events.toList)(e => store.get(e.jobId).map(_.flatMap(j =>
                  ProjectAlerts.attempt(e).map((code, message) =>
                    Failure(j.id, j.queue, j.handler, code, message, e.at, last = false)))))
      from   <- scanFrom.getAndSet(now - ProjectAlerts.overlap)
      gave   <- store.list(None, Some(JobStatus.Failed), Int.MaxValue)
                  .map(_.filter(_.updatedAt > from))
      seen   <- counted.get
      fresh   = gave.filterNot(j => seen.contains(s"${j.id}@${j.updatedAt}"))
      _      <- counted.set((seen ++ fresh.map(j => s"${j.id}@${j.updatedAt}" -> j.updatedAt))
                  .filter((_, at) => at > now - 10 * 60000L))
    yield tries.flatten ++ fresh.map(j => Failure(j.id, j.queue, j.handler,
      j.errorCode.getOrElse("error"), j.error.getOrElse(""), j.updatedAt, last = true))

  // ---- sending ----

  /** Starts a sender for every stored message that is not delivered or being sent. */
  def deliverPending: UIO[Unit] =
    for
      state <- store.alerts
      // Per incident and channel only the oldest message: "resolved" never overtakes
      // "opened". The next one starts when that one is marked.
      work   = state.incidents.values.toList.sortBy(_.openedAt).flatMap(i =>
                 i.pending.sortBy(_.seq).flatMap(n => n.channels.map(c => (i.id, n.seq, c)))
                   .groupBy(_._3).values.map(_.head))
      fresh <- inFlight.modify(now =>
                 (work.filterNot(now.contains), now ++ work.filterNot(now.contains).map(_ -> None)))
      _     <- ZIO.foreachDiscard(fresh) { k =>
                 deliver(k._1, k._2, k._3, 1).ensuring(inFlight.update(_ - k)).forkDaemon
                   .flatMap(f => inFlight.update(m =>
                     if m.contains(k) then m.updated(k, Some(f)) else m))
               }
    yield ()

  // One try: send, then mark, as one step that a handover can not cut in two.
  private def deliver(id: String, seq: Int, name: String, attempt: Int): UIO[Unit] =
    store.alerts.flatMap { state =>
      val notice = state.incidents.get(id).flatMap(_.pending.find(_.seq == seq))
        .filter(_.channels.contains(name))
      (state.incidents.get(id), notice) match
        case (Some(i), Some(n)) =>
          val out = Outgoing(project, i, n.kind, seq, config.publicUrl)
          val sent = state.channels.get(name).filter(_.enabled) match
            case None    => ZIO.fail(SendError("the channel was removed or turned off", true))
            case Some(c) => alerting.senders.send(c, out, config.slackInteractive)
          val step = sent.either.flatMap {
            case Right(_) => mark(id, seq, name, n.kind, ok = true, attempt, "").as(None)
            case Left(e) if e.permanent || attempt >= config.retries =>
              mark(id, seq, name, n.kind, ok = false, attempt, e.message).as(None)
            case Left(e) => ZIO.some(e)
          }.uninterruptible
          step.flatMap {
            case None => deliverPending
            case Some(e) =>
              val wait = e.retryAfter.getOrElse(config.retryBase * math.pow(2, attempt - 1))
              ZIO.logInfo(s"alerts of project $project: channel $name: ${e.message}; " +
                s"try ${attempt + 1} in ${wait.toMillis} ms") *>
                ZIO.sleep(wait) *> deliver(id, seq, name, attempt + 1)
          }
        case _ => ZIO.unit
    }

  private def mark(id: String, seq: Int, name: String, kind: NoticeKind, ok: Boolean,
      attempts: Int, message: String): UIO[Unit] =
    lock.withPermit {
      for
        now   <- Time.now
        state <- store.alerts
        _     <- ZIO.foreachDiscard(state.incidents.get(id)) { i =>
                   val pending = i.pending.map(n =>
                     if n.seq == seq then n.copy(channels = n.channels.filterNot(_ == name)) else n)
                     .filter(_.channels.nonEmpty)
                   val done = Delivery(seq, kind, name, ok, now, attempts, message)
                   store.saveAlert(AlertChange.IncidentSaved(i.copy(pending = pending,
                     deliveries = (done :: i.deliveries).take(20))))
                 }
        _     <- if ok then ZIO.logInfo(s"alerts of project $project: $kind message of " +
                   s"incident ${id.take(8)} sent to $name")
                 else ZIO.logWarning(s"alerts of project $project: $kind message of incident " +
                   s"${id.take(8)} not sent to $name after $attempts tries: $message")
      yield ()
    }.catchAllCause(c => ZIO.logWarningCause(s"alerts of project $project: not stored", c))

  // ---- what the API does through the runner (so it does not race a round) ----

  /** Acknowledges an open incident: no reminders, and no first message if none went out. */
  def ack(id: String, by: String): IO[ApiError, Incident] =
    lock.withPermit(ProjectAlerts.ack(store, id, by))

object ProjectAlerts:
  /** Final failures are looked for again this far back, so one stored a moment late is
    * not missed; failures already counted are remembered. */
  val overlap: Long = 60000L

  /** On a new leader: failures of this long ago may not have been looked at yet. */
  val lookback: Long = 120000L

  /** A NewError rule looks at error groups that were new (or regressed) this long ago. */
  val newErrorWindow: Long = 10 * 60000L

  /** One message to one channel: incident id, message number, channel name. */
  type Send = (String, Int, String)

  def make(engine: Engine, alerting: Alerting): UIO[ProjectAlerts] =
    for
      now      <- Time.now
      lock     <- Semaphore.make(1)
      firing   <- engine.store.alerts.flatMap(s => Ref.make(
                    s.open.map(i => (i.ruleId, i.group) -> i.lastSeenAt).toMap))
      attempts <- Ref.make(Vector.empty[TimelineEvent])
      counted  <- Ref.make(Map.empty[String, Long])
      from     <- Ref.make(now - lookback)
      down     <- Ref.make(Map.empty[String, Long])
      flying   <- Ref.make(Map.empty[Send, Option[Fiber.Runtime[Nothing, Unit]]])
    yield ProjectAlerts(engine, alerting, lock, firing, attempts, counted, from, down, flying, now)

  private val attemptLine = "^attempt \\d+ of \\d+ failed with ([^:]+): (.*)$".r

  /** The error code and message of a Retrying timeline line, as Runner writes it. */
  def attempt(e: TimelineEvent): Option[(String, String)] =
    e.message match
      case attemptLine(code, rest) =>
        Some(code.trim -> rest.replaceAll("; next attempt in .*$", ""))
      case _                       => None

  def ack(store: JobStore, id: String, by: String): IO[ApiError, Incident] =
    for
      now   <- Time.now
      state <- store.alerts
      i     <- ZIO.fromOption(state.incidents.get(id))
                 .orElseFail(ApiError.NotFound(s"no incident '$id'"))
      _     <- ZIO.when(!i.open)(ZIO.fail(ApiError.Conflict("the incident is resolved already")))
      next   = if i.ackedAt.isDefined then i else i.copy(ackedAt = Some(now), ackedBy = Some(by))
      _     <- ZIO.when(next ne i)(store.saveAlert(AlertChange.IncidentSaved(next))
                 .mapError(e => ApiError.Conflict(s"not stored: ${e.getMessage}; retry")))
    yield next
