// Alert state in the log: it survives a restart and compaction (snapshots), logs written
// before alerts existed replay unchanged, entries of older shape read with defaults, and a
// cluster node that does not know a change skips only that change.
package zstrawberries

import java.nio.file.{Files, Path}
import zio.*
import zio.json.*
import zio.test.*
import zstrawberries.alerts.*
import zstrawberries.cluster.JobStateMachine
import zstrawberries.model.*
import zstrawberries.store.*

object AlertLogSpec extends ZIOSpecDefault:
  val rule = AlertRule("r1", "Failures", AlertKind.JobFailed, queues = List("q"),
    quietHours = Some(QuietHours("22:00", "07:00", "Europe/Berlin")))
  val channel = AlertChannel("hook", ChannelKind.Webhook, url = Some("https://example.com/h"),
    secret = Some("key-123456"))
  val incident = Incident("i1", "r1", "Failures", AlertKind.JobFailed, Severity.Warning,
    "queue=q", "Job failed", "boom", Map("queue" -> "q"), 1000L, 2000L, count = 4,
    pending = List(Notice(1, NoticeKind.Opened, 1000L, List("hook"))))

  def config(dir: Path) = LogStoreConfig.default(dir.toString)

  def spec = suite("alert state in the log")(
    test("rules, channels, incidents and cursors come back after a restart") {
      for
        dir   <- ZIO.attempt(Files.createTempDirectory("zs-alerts-log"))
        _     <- ZIO.scoped(LogStore.make(config(dir)).flatMap(s => ZIO.foreachDiscard(List(
                   AlertChange.RuleSaved(rule), AlertChange.ChannelSaved(channel),
                   AlertChange.IncidentSaved(incident, cursor = 1500L),
                   AlertChange.RuleSaved(rule.copy(id = "r2", name = "gone")),
                   AlertChange.RuleDeleted("r2")))(s.saveAlert)))
        again <- ZIO.scoped(LogStore.make(config(dir)).flatMap(_.alerts))
      yield assertTrue(again.rules == Map("r1" -> rule), again.channels == Map("hook" -> channel),
        again.incidents == Map("i1" -> incident), again.cursors == Map("r1" -> 1500L))
    },
    test("a snapshot keeps everything, cursors included") {
      val state = MemoryState.empty(10).copy(alerts = AlertState()
        .applied(AlertChange.RuleSaved(rule)).applied(AlertChange.ChannelSaved(channel))
        .applied(AlertChange.IncidentSaved(incident, 1500L))
        .applied(AlertChange.CursorSaved("r9", 77L)))
      val lines = LogEntry.fromState(state).map(_.toJson).toList
      val back = lines.map(_.fromJson[LogEntry].toOption.get)
        .foldLeft(MemoryState.empty(10))(LogEntry.applyTo)
      assertTrue(back.alerts == state.alerts)
    },
    test("a log written before alerts existed replays unchanged, with no alert state") {
      for
        dir   <- ZIO.attempt(Files.createTempDirectory("zs-alerts-old"))
        // Lines as 0.10.0 wrote them.
        lines  = List(
                   """{"JobSaved":{"job":{"id":"j1","queue":"q","handler":"noop",""" +
                     """"payload":{},"key":null,"status":"Succeeded","attempts":1,""" +
                     """"progress":100,"parentId":null,"runAt":null,"everySeconds":null,""" +
                     """"cron":null,"error":null,"createdAt":1,"updatedAt":2}}}""",
                   """{"QueuePaused":{"queue":"q","paused":true,"at":5}}""",
                   """{"AiContextSaved":{"context":{"text":"payments = card charges",""" +
                     """"updatedAt":3}}}""")
        _     <- ZIO.attempt(Files.writeString(dir.resolve("segment-000001.log"),
                   lines.mkString("", "\n", "\n")))
        state <- ZIO.scoped(LogStore.make(config(dir)).flatMap(s =>
                   s.get("j1").zip(s.pausedQueues).zip(s.alerts)))
      yield assertTrue(state._1.map(_.status).contains(JobStatus.Succeeded),
        state._2 == Map("q" -> 5L), state._3.isEmpty)
    },
    test("entries of an older shape read with defaults") {
      val oldRule = """{"RuleSaved":{"rule":{"id":"a","name":"n","kind":"JobFailed"}}}"""
      val oldIncident = """{"IncidentSaved":{"incident":{"id":"i","ruleId":"a","ruleName":"n",""" +
        """"kind":"QueuePaused","severity":"Critical","group":"queue=q","title":"t",""" +
        """"detail":"d",""" +
        """"openedAt":1,"lastSeenAt":2}}}"""
      val r = oldRule.fromJson[AlertChange]
      val i = oldIncident.fromJson[AlertChange]
      assertTrue(
        r.exists {
          case AlertChange.RuleSaved(x) => x.cooldownMinutes == 30 && x.enabled
          case _                        => false
        },
        i.exists {
          case AlertChange.IncidentSaved(x, 0L) => x.open && x.pending.isEmpty
          case _                                => false
        })
    },
    test("a cluster batch with an alert change and an unknown change applies what it can read") {
      val known = (LogEntry.AlertChanged(AlertChange.RuleSaved(rule)): LogEntry).toJson
      val future = """{"SomethingNew":{"x":1}}"""
      val (read, bad) = JobStateMachine.decode(s"[$known,$future]")
      val state = read.foldLeft(MemoryState.empty(10))(LogEntry.applyTo)
      assertTrue(bad == 1, state.alerts.rules.keySet == Set("r1"))
    },
    test("resolved incidents are trimmed to the newest; open ones are always kept") {
      val many = (1 to AlertState.keepResolved + 20).map(n =>
        incident.copy(id = s"i$n", resolvedAt = Some(n.toLong), pending = Nil))
      val open = incident.copy(id = "open")
      val state = (many :+ open).foldLeft(AlertState())((s, i) =>
        s.applied(AlertChange.IncidentSaved(i)))
      assertTrue(state.incidents.size == AlertState.keepResolved + 1,
        state.incidents.contains("open"), !state.incidents.contains("i1"),
        state.incidents.contains(s"i${AlertState.keepResolved + 20}"))
    }
  ) @@ TestKit.aspects
