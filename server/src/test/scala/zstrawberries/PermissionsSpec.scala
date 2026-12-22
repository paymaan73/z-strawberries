// The route -> permission table: every route the server serves has an entry (a new route
// without one fails here and at start), every entry needs the role the role model says, and
// the check gives each role exactly what it should, in the organization and in one project.
package zstrawberries

import zio.*
import zio.http.*
import zio.test.*
import zstrawberries.ai.{AiConfig, AiSetup, ContextStore}
import zstrawberries.alerts.{AlertEndpoints, AlertRoutes}
import zstrawberries.api.*
import zstrawberries.engine.*
import zstrawberries.examples.FakeWorld
import zstrawberries.model.*
import zstrawberries.model.Role.*
import zstrawberries.security.*
import zstrawberries.slack.{SlackConfig, SlackRoutes}

object PermissionsSpec extends ZIOSpecDefault:
  /** What the role model gives operators (on top of viewers) and only admins. */
  val operatorActions = Set("quiet.on", "quiet.off", "cluster.drain", "cluster.undrain",
    "assistant.confirm", "jobs.enqueue", "jobs.enqueue-bulk", "jobs.retry-many", "jobs.delete",
    "jobs.stop", "jobs.interrupt", "jobs.reschedule", "jobs.run-now", "jobs.retry",
    "batches.retry", "queues.pause", "queues.resume", "topics.publish", "races.start",
    "flows.start", "jobs.kill", "alerts.ack", "backups.now", "circuits.settings",
    "circuits.host-settings", "circuits.host-settings-remove", "circuits.open",
    "circuits.close", "circuits.reset", "jobs.replay", "jobs.replay-promote", "schemas.edit",
    "schemas.import", "schemas.pin", "schemas.unpin", "schemas.settings",
    "schemas.settings-reset", "errors.resolve", "errors.ignore", "errors.reopen",
    "errors.retry", "files.upload", "files.list", "files.delete")

  /** Uploads for stream_import: whoever may enqueue (operators, and workers). */
  val fileActions = Set("files.upload", "files.list", "files.delete")

  val adminActions = Set("projects.create", "projects.update", "projects.delete",
    "assistant.context.update", "keys.list", "keys.create", "keys.read", "keys.rotate",
    "keys.revoke", "users.list", "users.update", "users.remove", "users.revoke-sessions",
    "settings.read", "settings.update", "audit.read", "audit.export", "audit.verify",
    "scripts.create", "scripts.update", "scripts.delete", "scripts.test", "migrate.scan",
    "migrate.run", "topics.create", "topics.update", "topics.delete", "topics.subscribe",
    "topics.resubscribe", "topics.unsubscribe", "backup.download", "backup.restore",
    "console.run", "alerts.rule-create", "alerts.rule-update", "alerts.rule-delete",
    "alerts.channel-save", "alerts.channel-delete", "alerts.channel-test",
    "webhooks.secrets-list", "webhooks.secret-add", "webhooks.secret-remove")

  /** Pull workers (docs/workers.md): the worker role, which operators and admins cover. */
  val workerActions = Set("workers.lease", "jobs.heartbeat", "jobs.complete", "jobs.fail",
    "jobs.release")

  val rules = Permissions.org ++ Permissions.project

  def expected(action: String): Role =
    if adminActions(action) then Admin else if operatorActions(action) then Operator
    else if workerActions(action) then Worker else Viewer

  /** Every route set a single server serves, built for real. */
  val singleServer
      : ZIO[Scope & Client, Throwable, (Routes[?, ?], Routes[?, ?], Routes[?, ?])] =
    for
      store   <- zstrawberries.store.InMemoryStore.make()
      pair    <- AlertTestKit.engine(store, s = AiTestKit.setup)
      (engine, alerting) = pair
      work     = WorkSwitch()
      server  <- AiTestKit.serverRoutes(work, List("default" -> engine))
      dirs     = AiTestKit.directory(Map("default" -> engine))
      parts   <- AiSetup.parts(AiConfig.from(Map("ZSTRAWBERRIES_AI_WRITE" -> "on").get), dirs,
                   server, None, ContextStore.of(engine.store))
      ai       = AiSetup.routesOf(parts, "test")
      slack   <- SlackRoutes.make(SlackConfig.from(_ => None, "http://x"), parts)
      sec     <- SecurityTestKit.security()
      db      <- AppDb.make(s"perm-${java.util.UUID.randomUUID}")
      fake    <- FakeWorld.make(db)
      ready    = ZIO.succeed(Readiness("single", 6, true, "ready"))
      org      = ProjectRoutes.manage(dirs) ++ LiveRoutes.metrics ++ server ++ ai ++
                   OffsiteRoutes.routes(None) ++
                   sec.routes(ZIO.succeed(Set("default"))) ++ ProjectRoutes.dispatch(dirs) ++
                   sec.public ++ ApiRoutes.docs ++ StaticRoutes.routes("x.js") ++ fake.routes ++
                   HealthRoutes.routes(ready) ++ slack
      project  = ApiRoutes.routes(engine) ++ ApiRoutes.backups(engine) ++
                   LiveRoutes.events(engine) ++
                   LiveRoutes.console("http://127.0.0.1:1", None, "default") ++
                   AlertRoutes.routes(engine, alerting) ++
                   zstrawberries.schemas.SchemaRoutes.routes(engine)
    yield (org, project, slack)

  def principal(grants: Grant*): Principal = Principal("p", "p", "key", grants.toList)

  def decision(rule: Rule, project: Option[String]): Decision =
    Decision(rule.need, if rule.need.scope == Reach.Project then project else None, "")

  def spec = suite("route permissions")(
    test("every route of a single server has a permission entry") {
      for
        routes <- singleServer
        (org, project, slack) = routes
      yield assertTrue(Permissions.uncovered(org).isEmpty,
        Permissions.uncovered(project, projectRoutes = true).isEmpty,
        Permissions.unsigned(slack).isEmpty)
    },
    test("the Slack routes are public only because they check Slack's signature") {
      val slack = Permissions.org.filter(_.pattern.startsWith("/slack/"))
      val extra = Routes(Method.POST / "slack" / "unchecked" -> handler(Response.ok))
      for
        sec <- SecurityTestKit.security()
        out <- ZIO.attempt(sec.signed(extra)).either
      yield assertTrue(slack.size == 3, slack.forall(_.need.scope == Reach.Signed),
        slack.forall(!_.need.audit), Permissions.org.forall(r =>
          r.need.scope != Reach.Signed || r.pattern.startsWith("/slack/")),
        out.left.exists(_.getMessage.contains("POST /slack/unchecked")))
    },
    test("every documented endpoint has a permission entry") {
      val missing = (Endpoints.all.map(_.route.render) ++ SecurityEndpoints.all.map(_.route.render)
        ++ AlertEndpoints.all.map(_.route.render) ++ ReplayEndpoints.all.map(_.route.render)
        ++ zstrawberries.schemas.SchemaEndpoints.all.map(_.route.render)
        ++ zstrawberries.api.CircuitEndpoints.all.map(_.route.render)
        ++ zstrawberries.api.ErrorEndpoints.all.map(_.route.render))
        .filterNot(r => Permissions.covered(r, rules))
      assertTrue(missing.isEmpty)
    },
    test("a route without an entry is refused at start") {
      val extra = Routes(Method.GET / "secret-new-route" -> handler(Response.ok))
      for
        sec <- SecurityTestKit.security()
        out <- ZIO.attempt(sec.protect(extra)).either
      yield assertTrue(out.left.exists(_.getMessage.contains("GET /secret-new-route")))
    },
    test("every entry needs the role of the role model, and no action is named twice") {
      val wrong = rules.filter(r => r.need.scope != Reach.Public && r.need.scope != Reach.Signed)
        .filter(r => r.need.role != expected(r.need.action)).map(r => s"${r.method} ${r.pattern}")
      val actions =
        (operatorActions ++ adminActions).filterNot(a => rules.exists(_.need.action == a))
      val keys = rules.map(r => s"${r.method} ${r.pattern}")
      assertTrue(wrong.isEmpty, actions.isEmpty, keys.distinct.size == keys.size)
    },
    test("changes are audited, reads are not (except a backup download and an export)") {
      val audited = rules.filter(r => r.need.scope != Reach.Public && r.need.scope != Reach.Signed)
        .filter(r => r.need.audit !=
          (r.method != "GET" || Set("backup.download", "audit.export")(r.need.action)))
        .map(_.need.action).toSet
      assertTrue(audited == Set(Permissions.mcpAction, "assistant.chat", "mcp.end") ++ workerActions)
    },
    test("the permission matrix: each role, in the organization or one project") {
      val people = List(
        "viewer@org" -> principal(Grant(Viewer)), "operator@org" -> principal(Grant(Operator)),
        "admin@org" -> principal(Grant(Admin)),
        "viewer@shop" -> principal(Grant(Viewer, Some("shop"))),
        "operator@shop" -> principal(Grant(Operator, Some("shop"))),
        "admin@shop" -> principal(Grant(Admin, Some("shop"))),
        "worker@org" -> principal(Grant(Worker)),
        "worker@shop" -> principal(Grant(Worker, Some("shop"))), "nobody" -> principal())
      def should(who: String, r: Rule, project: String): Boolean =
        val (where, role) = who match
          case "nobody" => ("-", Viewer)
          case w        => (w.dropWhile(_ != '@').drop(1), Role.parse(w.takeWhile(_ != '@')).get)
        r.need.scope match
          case Reach.Public | Reach.Signed | Reach.SignedIn => true
          case _ if where == "-"             => false
          case Reach.Org                     => where == "org" && r.need.roles.exists(role.covers)
          case Reach.Anywhere                => r.need.roles.exists(role.covers)
          case Reach.Project =>
            (where == "org" || where == project) && r.need.roles.exists(role.covers)
      val wrong =
        for
          r            <- rules
          project      <- List("shop", "default")
          (who, p)     <- people
          if Access.allowed(p, decision(r, Some(project))) != should(who, r, project)
        yield s"$who ${r.method} ${r.pattern} in $project"
      assertTrue(wrong.isEmpty)
    },
    test("the worker role leases and runs jobs in its project and reads nothing else") {
      val worker = principal(Grant(Worker, Some("shop")))
      val allowed = rules.filter(r => r.need.scope != Reach.Public && r.need.scope != Reach.Signed &&
        r.need.scope != Reach.SignedIn && Access.allowed(worker, decision(r, Some("shop"))))
        .map(_.need.action).toSet
      val viewer   = principal(Grant(Viewer, Some("shop")))
      val operator = principal(Grant(Operator, Some("shop")))
      val lease    = rules.find(_.need.action == "workers.lease").get
      val list     = rules.find(_.need.action == "workers.list").get
      val enqueue  = rules.find(_.need.action == "jobs.enqueue").get
      val both     = principal(Grant(Viewer, Some("shop")), Grant(Worker, Some("shop")))
      assertTrue(
        // Enqueue too: a job run by a pull worker often enqueues follow-ups (and may upload
        // the file of a stream import).
        allowed == workerActions ++ fileActions + "workers.list" + "jobs.enqueue",
        Access.allowed(worker, decision(enqueue, Some("shop"))),
        !Access.allowed(worker, decision(enqueue, Some("default"))),
        !Access.allowed(viewer, decision(enqueue, Some("shop"))),
        enqueue.need.audit,
        !Access.allowed(worker, decision(lease, Some("default"))),
        !Access.allowed(viewer, decision(lease, Some("shop"))),
        Access.allowed(viewer, decision(list, Some("shop"))),
        Access.allowed(operator, decision(lease, Some("shop"))),
        Access.allowed(both, decision(lease, Some("shop"))),
        both.roleIn("shop").contains(Viewer),
        worker.roleIn("shop").contains(Worker))
    },
    test("the project of a call comes from the path, the X-Project header or the cookie") {
      val inPath   = Permissions.decide(Request.post("/projects/shop/jobs/abc/retry", Body.empty))
      val inHeader = Permissions.decide(
        Request.post("/jobs/abc/retry", Body.empty).addHeader("X-Project", "shop"))
      val inCookie = Permissions.decide(Request.get("/jobs").addHeader("Cookie", "zs_project=shop"))
      val builtIn  = Permissions.decide(Request.get("/jobs"))
      val manage   = Permissions.decide(Request.delete("/projects/shop"))
      val unknown  = Permissions.decide(Request.get("/projects/shop/nothing-here"))
      assertTrue(
        inPath.map(d => (d.need.action, d.project, d.target)) ==
          Some(("jobs.retry", Some("shop"), "abc")),
        inHeader.flatMap(_.project) == Some("shop"),
        inCookie.flatMap(_.project) == Some("shop"),
        builtIn.flatMap(_.project) == Some("default"),
        manage.map(d => (d.need.action, d.project)) == Some(("projects.delete", Some("shop"))),
        unknown.isEmpty)
    }
  ).provideSome[Scope](Client.default) @@ TestKit.aspects
