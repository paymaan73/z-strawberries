// Alert rules and incidents as pure logic: which groups fire, how incidents open, group,
// cool down, wait out quiet hours, get acknowledged and resolve, and who gets the message.
package zstrawberries

import zio.test.*
import zstrawberries.alerts.*
import zstrawberries.model.*

object AlertRulesSpec extends ZIOSpecDefault:
  val now = 1_800_000_000_000L
  val min = 60000L

  def fail(job: String, queue: String = "emails", code: String = "smtp_down", last: Boolean = false,
      handler: String = "send_email", at: Long = now) =
    Failure(job, queue, handler, code, "the mail server is down", at, last)

  def job(id: String, queue: String, status: JobStatus, at: Long) =
    Job(id, queue, "h", Map.empty, None, status, 1, 0, None, None, None, None, None, at, at)

  def queueInfo(name: String, paused: Option[Long] = None, sat: Option[QueueSaturation] = None) =
    QueueInfo(QueueConfig(name), 3, 1, paused = paused.isDefined, pausedSince = paused,
      saturation = sat)

  val failed = AlertRule("r1", "Failures", AlertKind.JobFailed, cooldownMinutes = 30,
    resolveAfterMinutes = 5)
  val slack = AlertChannel("ops", ChannelKind.Slack, url = Some("https://hooks.slack.com/x"))
  val pager = AlertChannel("pager", ChannelKind.Webhook, url = Some("https://p.example.com"),
    minSeverity = Severity.Critical)

  def state(rules: AlertRule*) =
    AlertState(rules.map(r => r.id -> r).toMap, Map("ops" -> slack, "pager" -> pager))

  var ids = 0
  def newId(): String = { ids += 1; s"i$ids" }

  /** One evaluation: the rule's signals planned against the state, applied. */
  def step(s: AlertState, snap: Snapshot, firing: Map[Incidents.Key, Long] = Map.empty)
      : (AlertState, Incidents.Plan) =
    val rules = s.rules.values.filter(_.enabled).toList
    val signals = rules.map(r => r.id -> Rules.evaluate(r, snap)).toMap
    val plan = Incidents.plan(s, signals, rules.map(_.id).toSet, firing, snap.now, () => newId())
    (plan.changed.foldLeft(s)((acc, i) => acc.applied(AlertChange.IncidentSaved(i))), plan)

  def notices(s: AlertState) = s.incidents.values.toList.flatMap(_.pending)

  def spec = suite("alert rules")(
    test("failures are grouped by queue and error code; filters and lastAttemptOnly apply") {
      val snap = Snapshot("shop", now, List(fail("a"), fail("b"), fail("c", code = "timeout"),
        fail("d", queue = "payments", handler = "charge"), fail("e", last = true)))
      val all = Rules.evaluate(failed, snap)
      val only = Rules.evaluate(
        failed.copy(queues = List("emails"), errorCodes = List("smtp_down")), snap)
      val gaveUp = Rules.evaluate(failed.copy(lastAttemptOnly = true), snap)
      val byHandler = Rules.evaluate(failed.copy(handlers = List("charge")), snap)
      assertTrue(
        all.map(_.group) == List("queue=emails,errorCode=smtp_down",
          "queue=emails,errorCode=timeout", "queue=payments,errorCode=smtp_down"),
        all.head.count == 3, all.head.jobs.toSet == Set("a", "b", "e"),
        all.head.labels ==
          Map("project" -> "shop", "queue" -> "emails", "errorCode" -> "smtp_down"),
        only.size == 1 && only.head.count == 3,
        gaveUp.size == 1 && gaveUp.head.count == 1 && gaveUp.head.title.contains("gave up"),
        byHandler.map(_.labels.get("queue")) == List(Some("payments"))
      )
    },
    test("the failure rate fires at the limit with enough jobs, per queue") {
      val rule = AlertRule("r2", "Rate", AlertKind.FailureRate, percent = 25, minJobs = 4,
        windowMinutes = 10)
      val recent = List(job("1", "emails", JobStatus.Failed, now - min),
        job("2", "emails", JobStatus.Succeeded, now - min),
        job("3", "emails", JobStatus.Succeeded, now - min),
        job("4", "emails", JobStatus.Succeeded, now - 2 * min),
        job("5", "emails", JobStatus.Failed, now - 30 * min), // outside the window
        job("6", "reports", JobStatus.Failed, now - min))     // too few jobs
      val fires = Rules.evaluate(rule, Snapshot("shop", now, ended = recent))
      val below = Rules.evaluate(rule.copy(percent = 30), Snapshot("shop", now, ended = recent))
      assertTrue(fires.map(_.group) == List("queue=emails"),
        fires.head.title.contains("25%"), fires.head.detail.contains("1 of 4"), below.isEmpty)
    },
    test("backlog, paused queue, stuck job and cluster rules fire past their limits") {
      val sat = QueueSaturation(2, 2, 40, 1200, 400, Some("every lane busy: add lanes"))
      val q = List(queueInfo("emails", sat = Some(sat)), queueInfo("reports",
        paused = Some(now - 2 * 3600000L)), queueInfo("payments", paused = Some(now - min)))
      val old = Rules.evaluate(
        AlertRule("b", "Backlog", AlertKind.QueueBacklog, seconds = Some(900)),
        Snapshot("shop", now, queues = q))
      val young = Rules.evaluate(AlertRule("b", "B", AlertKind.QueueBacklog, seconds = Some(3600)),
        Snapshot("shop", now, queues = q))
      val hint = Rules.evaluate(AlertRule("b", "B", AlertKind.QueueBacklog, saturated = true),
        Snapshot("shop", now, queues = q))
      val paused = Rules.evaluate(AlertRule("p", "Paused", AlertKind.QueuePaused,
        seconds = Some(3600)), Snapshot("shop", now, queues = q))
      val busy = List(BusyJob("j1", "shop", "emails", "send_email", "n1", now - 3600000L, 3600000L,
        1, 3, 0, activityAt = Some(now - 10 * min)), BusyJob("j2", "shop", "emails", "send_email",
        "n1", now - min, min, 1, 3, 0, activityAt = Some(now - 10000L)))
      val stuck = Rules.evaluate(AlertRule("s", "Stuck", AlertKind.JobStuck, seconds = Some(1800)),
        Snapshot("shop", now, running = busy))
      val idle = Rules.evaluate(AlertRule("s", "Idle", AlertKind.JobStuck, seconds = Some(99999),
        idleSeconds = Some(30)), Snapshot("shop", now, running = busy))
      val view = ClusterOverview("n1", 5, List(NodeOverview("n1", true, ready = true),
        NodeOverview("n2", false, Some("timeout"))), List(ProjectPlacement("shop", None, "n2"),
        ProjectPlacement("default", Some("n1"), "n1")), partial = true)
      val down = Map("node:n2" -> (now - 5 * min), "project:shop" -> (now - 10000L))
      val nodes = Rules.evaluate(
        AlertRule("n", "Nodes", AlertKind.NodeNotReady, seconds = Some(60)),
        Snapshot("default", now, cluster = Some(view), downSince = down))
      val leaderless = Rules.evaluate(AlertRule("l", "Leaders", AlertKind.ProjectLeaderless,
        seconds = Some(60)), Snapshot("default", now, cluster = Some(view), downSince = down))
      assertTrue(
        old.map(_.group) == List("queue=emails"), old.head.title.contains("20 min"),
        young.isEmpty, hint.head.title.contains("saturated"),
        paused.map(_.group) == List("queue=reports"),
        stuck.map(_.labels("job")) == List("j1"),
        idle.map(_.labels("job")) == List("j1"),
        nodes.map(_.group) == List("node=n2"), nodes.head.title.contains("not reachable"),
        leaderless.isEmpty, // only 10 s without a leader
        Rules.downKeys(view) == Set("node:n2", "project:shop")
      )
    },
    test("a job the engine marked stuck fires JobStuck, and a heartbeat counts as activity") {
      val marked = BusyJob("j3", "shop", "emails", "send_email", "n1", now - min, min, 1, 3, 0,
        activityAt = Some(now - min), idleSeconds = 600, stuck = true)
      val beating = BusyJob("j4", "shop", "emails", "send_email", "n1", now - 10 * min, 10 * min,
        1, 3, 0, activityAt = Some(now - 10 * min), idleSeconds = 5)
      val rule = AlertRule("s", "Stuck", AlertKind.JobStuck, seconds = Some(99999),
        idleSeconds = Some(120))
      val fired = Rules.evaluate(rule, Snapshot("shop", now, running = List(marked, beating)))
      assertTrue(fired.map(_.labels("job")) == List("j3"), fired.head.title.contains("j3"))
    },
    test("an incident sends one message, counts more failures quietly and resolves once") {
      val s0 = state(failed)
      val (s1, _) = step(s0, Snapshot("shop", now, List(fail("a"))))
      val opened = s1.open
      val (s2, p2) = step(s1, Snapshot("shop", now + min, List(fail("b"), fail("c"))),
        Map(("r1", "queue=emails,errorCode=smtp_down") -> now))
      val (s3, p3) = step(s2, Snapshot("shop", now + 3 * min), p2.lastFiring)
      val (s4, p4) = step(s3, Snapshot("shop", now + 7 * min), p3.lastFiring)
      val (s5, _) = step(s4, Snapshot("shop", now + 8 * min), p4.lastFiring)
      val i = s5.incidents.values.head
      assertTrue(
        opened.size == 1,
        notices(s1).map(n => (n.kind, n.channels)) == List(NoticeKind.Opened -> List("ops")),
        s2.open.head.count == 3, notices(s2).size == 1, // no second message
        s3.open.size == 1,                                // 2 min quiet: not resolved yet
        s4.open.isEmpty, i.resolvedNotified,
        notices(s4).map(_.kind) == List(NoticeKind.Opened, NoticeKind.Resolved),
        s5 == s4                                          // nothing more
      )
    },
    test("the cooldown keeps a flapping group quiet, and announces it if it stays open") {
      val rule = failed.copy(resolveAfterMinutes = 0, cooldownMinutes = 30)
      val (s1, p1) = step(state(rule), Snapshot("shop", now, List(fail("a"))))
      val (s2, p2) = step(s1, Snapshot("shop", now + min), p1.lastFiring)           // resolves
      val (s3, p3) = step(s2, Snapshot("shop", now + 2 * min, List(fail("b"))), p2.lastFiring)
      val second = s3.open.head
      val (s4, p4) = step(s3, Snapshot("shop", now + 10 * min, List(fail("c"))), p3.lastFiring)
      val (s5, _) = step(s4, Snapshot("shop", now + 33 * min, List(fail("d"))), p4.lastFiring)
      assertTrue(
        s2.open.isEmpty,
        second.announcedAt.isEmpty,                   // within the cooldown: no message
        s4.open.head.announcedAt.isEmpty,
        s5.open.head.announcedAt.contains(now + 33 * min), // still open after it: announced
        s5.incidents.values.flatMap(_.pending).count(_.kind == NoticeKind.Opened) == 2
      )
    },
    test("quiet hours hold the message until they end; acknowledged incidents stay quiet") {
      // 22:00 to 07:00 UTC; `now` is 2027-01-15 08:00 UTC.
      val night = now - 9 * 60 * min + 30 * min // 23:30 UTC the evening before
      val rule = failed.copy(quietHours = Some(QuietHours("22:00", "07:00")),
        remindEveryMinutes = Some(60))
      val (s1, p1) = step(state(rule), Snapshot("shop", night, List(fail("a"))))
      val (s2, p2) = step(s1, Snapshot("shop", now, List(fail("b"))), p1.lastFiring)
      val (s3, _) = step(s2, Snapshot("shop", now + 61 * min, List(fail("c"))), p2.lastFiring)
      val acked = s1.applied(AlertChange.IncidentSaved(s1.open.head.copy(ackedAt = Some(night),
        ackedBy = Some("sara"))))
      val (s4, _) = step(acked, Snapshot("shop", now, List(fail("d"))), p1.lastFiring)
      assertTrue(
        Incidents.within(QuietHours("22:00", "07:00"), night),
        !Incidents.within(QuietHours("22:00", "07:00"), now),
        !Incidents.within(QuietHours("09:00", "09:00"), now),
        notices(s1).isEmpty,
        notices(s2).map(_.kind) == List(NoticeKind.Opened),
        notices(s3).map(_.kind) == List(NoticeKind.Opened, NoticeKind.Reminder),
        notices(s4).isEmpty
      )
    },
    test("channels: the rule's or every enabled one, each from its minimum severity") {
      val critical = failed.copy(severity = Severity.Critical)
      val off = Map("ops" -> slack.copy(enabled = false), "pager" -> pager)
      assertTrue(
        Incidents.targetsOf(failed, Severity.Warning, state().channels) == List("ops"),
        Incidents.targetsOf(critical, Severity.Critical, state().channels) == List("ops", "pager"),
        Incidents.targetsOf(failed.copy(channels = List("pager")), Severity.Critical,
          state().channels) == List("pager"),
        Incidents.targetsOf(critical, Severity.Critical, off) == List("pager")
      )
    },
    test("turning a rule off or removing it resolves its incidents, with a Resolved message") {
      val (s1, p1) = step(state(failed), Snapshot("shop", now, List(fail("a"))))
      val offState = s1.applied(AlertChange.RuleSaved(failed.copy(enabled = false)))
      val (s2, _) = step(offState, Snapshot("shop", now + min), p1.lastFiring)
      val gone = s1.applied(AlertChange.RuleDeleted("r1"))
      val (s3, _) = step(gone, Snapshot("shop", now + min), p1.lastFiring)
      assertTrue(
        s2.open.isEmpty, s2.incidents.values.head.detail.contains("turned off"),
        notices(s2).map(_.kind) == List(NoticeKind.Opened, NoticeKind.Resolved),
        s3.open.isEmpty, s3.incidents.values.head.detail.contains("removed"))
    },
    test("rules are checked: unknown queues and channels, bad values, quiet hours") {
      val ok = Validate.rule(failed.copy(queues = List("emails")), Set("emails"), Set("ops"))
      val badQueue = Validate.rule(failed.copy(queues = List("nope")), Set("emails"), Set.empty)
      val badChannel = Validate.rule(failed.copy(channels = List("x")), Set.empty, Set("ops"))
      val badQuiet = Validate.rule(failed.copy(quietHours = Some(QuietHours("25:00", "07:00"))),
        Set.empty, Set.empty)
      val badZone = Validate.rule(failed.copy(quietHours = Some(QuietHours("22:00", "07:00",
        "Mars/Base"))), Set.empty, Set.empty)
      val backlog = Validate.rule(AlertRule("", "B", AlertKind.QueueBacklog), Set.empty, Set.empty)
      val group = Validate.rule(failed.copy(groupBy = List("colour")), Set.empty, Set.empty)
      assertTrue(ok.isRight, badQueue.left.exists(_.contains("nope")),
        badChannel.left.exists(_.contains("add the channel")),
        badQuiet.isLeft, badZone.left.exists(_.contains("Mars")),
        backlog.left.exists(_.contains("saturated")), group.left.exists(_.contains("colour")))
    },
    test("channels are checked by kind") {
      val c = (k: ChannelKind) => AlertChannel("x", k)
      assertTrue(
        Validate.channel(c(ChannelKind.Slack)).isLeft,
        Validate.channel(c(ChannelKind.Slack).copy(token = Some("xoxb-1"), channel = Some("C1")))
          .isRight,
        Validate.channel(c(ChannelKind.Webhook).copy(url = Some("ftp://x"))).isLeft,
        Validate.channel(c(ChannelKind.Teams).copy(url = Some("https://x.example.com"))).isRight,
        Validate.channel(c(ChannelKind.Email).copy(to = List("a@b.c", "nope")))
          .left.exists(_.contains("nope")),
        Validate.channel(c(ChannelKind.Email).copy(name = "Bad Name", to = List("a@b.c"))).isLeft
      )
    }
  )
