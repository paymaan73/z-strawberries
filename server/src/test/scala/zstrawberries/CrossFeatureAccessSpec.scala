// Access control over the routes and tools that came with other features: alerts, force
// kill, queue pause, off-site backups and the MCP tools (busy_jobs with stuck jobs,
// alert_incidents, pause and resume). Each needs its role, and every change, done or
// refused, is in the audit log.
package zstrawberries

import zio.*
import zio.http.*
import zio.json.*
import zio.test.*
import zstrawberries.SecurityTestKit.*
import zstrawberries.ai.{AiTools, JobSystem, Mcp, ToolSpecs}
import zstrawberries.alerts.AlertRoutes
import zstrawberries.api.{ApiRoutes, OffsiteRoutes, ProjectRoutes}
import zstrawberries.engine.*
import zstrawberries.model.*
import zstrawberries.model.Role.*
import zstrawberries.security.*
import zstrawberries.store.InMemoryStore

object CrossFeatureAccessSpec extends ZIOSpecDefault:
  /** One project, default, with its jobs, queues and alerts, and the backups route. */
  def app: ZIO[Scope & Client, Throwable,
      (Security, Routes[Client, Response], Engine, ProjectDirectory[ProjectRoutes.Answer])] =
    for
      sec    <- security()
      store  <- InMemoryStore.make()
      pair   <- AlertTestKit.engine(store, s = AiTestKit.setup)
      (e, a)  = pair
      base    = AiTestKit.directory(Map("default" -> e))
      dir     = new ProjectDirectory[ProjectRoutes.Answer]:
                  export base.{org, project, add, change, remove}
                  def find(name: String) = ZIO.succeed(Option.when(name == "default")(
                    ProjectRoutes.answer(ApiRoutes.routes(e) ++ AlertRoutes.routes(e, a))))
      routes  = sec.protect(ProjectRoutes.manage(dir) ++ OffsiteRoutes.routes(None) ++
                  ProjectRoutes.dispatch(dir))
    yield (sec, routes, e, dir)

  val rule: String = AlertRule("", "Failures", AlertKind.JobFailed).toJson

  def spec = suite("access control over alerts, kill, pause, backups and MCP tools")(
    test("each role gets what it should, and every change is audited") {
      for
        made   <- app
        (sec, r, _, _) = made
        v      <- key(sec, "v", Grant(Viewer))
        o      <- key(sec, "o", Grant(Operator))
        ad     <- key(sec, "a", Grant(Admin))
        got    <- ZIO.foreach(List(
          "viewer reads alerts" -> (get("/alerts", v), 200),
          "viewer reads incidents" -> (get("/alerts/incidents", v), 200),
          "viewer reads backups" -> (get("/backups", v), 200),
          "viewer can not pause" -> (post("/queues/emails/pause", v), 403),
          "viewer can not kill" -> (post("/jobs/nope/kill", v), 403),
          "viewer can not back up" -> (post("/backups", v), 403),
          "viewer can not ack" -> (post("/alerts/incidents/x/ack", v), 403),
          "operator pauses" -> (post("/queues/emails/pause", o), 200),
          "operator resumes" -> (post("/queues/emails/resume", o), 200),
          "operator may kill (no such job)" -> (post("/jobs/nope/kill", o), 404),
          "operator may back up (not configured)" -> (post("/backups", o), 409),
          "operator may ack (no such incident)" -> (post("/alerts/incidents/x/ack", o), 404),
          "operator can not add a rule" -> (post("/alerts/rules", o, rule), 403),
          "operator can not test a channel" -> (post("/alerts/channels/c/test", o), 403),
          "operator can not save a channel" -> (put("/alerts/channels/c", o, "{}"), 403),
          "admin adds a rule" -> (post("/alerts/rules", ad, rule), 200)
        )) { case (what, (req, want)) => code(r, req).map(c => (what, c, want)) }
        _      <- sec.audit.flush
        audit  <- sec.audit.query(AuditFilter(limit = 500))
        seen    = audit.records.map(x => (x.action, x.result)).toSet
      yield assertTrue(got.filter((_, c, w) => c != w).isEmpty,
        seen.contains(("queues.pause", "denied")), seen.contains(("queues.pause", "ok")),
        seen.contains(("jobs.kill", "denied")), seen.contains(("jobs.kill", "error")),
        seen.contains(("backups.now", "denied")), seen.contains(("backups.now", "error")),
        seen.contains(("alerts.rule-create", "denied")),
        seen.contains(("alerts.rule-create", "ok")),
        seen.contains(("alerts.ack", "denied")),
        !seen.exists(_._1 == "alerts.read")) // reads are not audited by default
    },
    test("MCP: a viewer reads busy jobs and incidents; every write tool needs an operator") {
      for
        made   <- app
        (sec, _, e, dir) = made
        server <- AiTestKit.serverRoutes(WorkSwitch(), List("default" -> e))
        system  = JobSystem(dir, server, None)
        routes  = sec.protect(Mcp(AiTools(system, true), "test").routes)
        v      <- key(sec, "v", Grant(Viewer))
        o      <- key(sec, "o", Grant(Operator))
        call    = (id: Int, tool: String, args: String) =>
                    s"""{"jsonrpc":"2.0","id":$id,"method":"tools/call",""" +
                      s""""params":{"name":"$tool","arguments":$args}}"""
        busy   <- body(routes, post("/mcp", v, call(1, "busy_jobs", "{}")))
        inc    <- body(routes, post("/mcp", v, call(2, "alert_incidents", "{}")))
        writes <- ZIO.foreach(ToolSpecs.write.map(_.name))(t =>
                    code(routes, post("/mcp", v, call(3, t, "{}"))).map(t -> _))
        pause  <- body(routes, post("/mcp", o, call(4, "pause_queue", """{"queue":"emails"}""")))
        _      <- sec.audit.flush
        audit  <- sec.audit.query(AuditFilter(action = Some(Permissions.mcpAction), limit = 500))
        denied  = audit.records.filter(_.result == "denied").map(_.target).toSet
      yield assertTrue(busy._1 == 200, !busy._2.contains("\"isError\":true"),
        inc._1 == 200, !inc._2.contains("\"isError\":true"),
        writes.forall(_._2 == 403), denied == ToolSpecs.write.map(_.name).toSet,
        pause._1 == 200, audit.records.exists(x => x.target == "pause_queue" && x.result == "ok"))
    }
  ).provideSome[Scope](Client.default) @@ TestKit.aspects
