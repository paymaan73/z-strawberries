// Access control end to end, through the real routes: the server's own keys stay admin keys,
// named keys get exactly their role in the organization or in one project, keys are stored
// hashed, and rotating, revoking and expiring them takes effect at once.
package zstrawberries

import java.nio.file.Files
import zio.*
import zio.http.*
import zio.json.*
import zio.json.ast.Json
import zio.test.*
import zstrawberries.SecurityTestKit.*
import zstrawberries.ai.{AiTools, Mcp}
import zstrawberries.model.*
import zstrawberries.model.Role.*
import zstrawberries.security.*

object AccessSpec extends ZIOSpecDefault:
  def newKey(name: String, grants: Grant*): String = NewApiKey(name, grants.toList).toJson

  def spec = suite("access control")(
    test("the server's own keys are admin keys; no key is 401; a wrong key is 401") {
      for
        a       <- app()
        none    <- code(a.routes, Request.get("/jobs"))
        wrong   <- code(a.routes, get("/jobs", "nope"))
        ok      <- code(a.routes, get("/jobs", envKey))
        cookie  <- code(a.routes, Request.get("/jobs").addHeader("Cookie", s"zs_api_key=$envKey"))
        create  <- code(a.routes, post("/auth/keys", envKey, newKey("ci", Grant(Viewer))))
        me      <- body(a.routes, get("/auth/me", envKey))
        who     <- as[Whoami](me._2)
      yield assertTrue(none == 401, wrong == 401, ok == 200, cookie == 200, create == 200,
        who.kind == "env-key", who.orgRole.contains(Admin), !who.name.contains(envKey))
    },
    test("without keys and SSO the server is open, as before") {
      for
        a    <- app(config(envKeys = Set.empty))
        jobs <- code(a.routes, Request.get("/jobs"))
        enq  <- code(a.routes, Request.post("/jobs", Body.fromString(enqueueBody())))
        me   <- body(a.routes, Request.get("/auth/me")).flatMap(r => as[Whoami](r._2))
      yield assertTrue(jobs == 200, enq == 200, me.open, me.orgRole.contains(Admin))
    },
    test("each role gets what it should, in the organization and in one project") {
      for
        a        <- app()
        vOrg     <- key(a.sec, "v", Grant(Viewer))
        oOrg     <- key(a.sec, "o", Grant(Operator))
        aOrg     <- key(a.sec, "a", Grant(Admin))
        vShop    <- key(a.sec, "vs", Grant(Viewer, Some("shop")))
        oShop    <- key(a.sec, "os", Grant(Operator, Some("shop")))
        r         = a.routes
        results  <- ZIO.foreach(List(
          // reads
          "viewer reads jobs" -> (get("/jobs", vOrg), 200),
          "project viewer reads its project" -> (get("/projects/shop/jobs", vShop), 200),
          "project viewer reads no other project" -> (get("/jobs", vShop), 403),
          "project viewer via header" -> (get("/jobs", vShop).addHeader("X-Project", "shop"), 200),
          // operator actions
          "viewer can not enqueue" -> (post("/jobs", vOrg, enqueueBody()), 403),
          "operator enqueues" -> (post("/jobs", oOrg, enqueueBody()), 200),
          "project operator enqueues in its project" ->
            (post("/projects/shop/jobs", oShop, enqueueBody()), 200),
          "project operator not in another" ->
            (post("/projects/default/jobs", oShop, enqueueBody()), 403),
          "viewer can not pause" -> (post("/queues/payments/pause", vOrg), 403),
          "operator pauses" -> (post("/queues/payments/pause", oOrg), 200),
          "project operator can not quiet the server" -> (post("/quiet", oShop), 403),
          "operator quiets the server" -> (post("/quiet", oOrg), 200),
          // admin actions
          "operator can not create keys" ->
            (post("/auth/keys", oOrg, newKey("x", Grant(Viewer))), 403),
          "admin creates keys" -> (post("/auth/keys", aOrg, newKey("x", Grant(Viewer))), 200),
          "operator can not read the audit log" -> (get("/audit", oOrg), 403),
          "admin reads the audit log" -> (get("/audit", aOrg), 200),
          "operator can not download a backup" -> (get("/backup", oOrg), 403),
          "admin downloads a backup" -> (get("/backup", aOrg), 200),
          "operator can not create topics" -> (post("/topics", oOrg, """{"name":"t"}"""), 403),
          // unknown routes are refused, not passed on
          "unknown route" -> (get("/no-such-thing", aOrg), 404)
        )) { case (what, (req, want)) => code(r, req).map(got => (what, got, want)) }
        wrong = results.filter(x => x._2 != x._3)
      yield assertTrue(wrong.isEmpty)
    },
    test("lists show only the projects a project scoped key may see") {
      for
        a      <- app()
        vShop  <- key(a.sec, "vs", Grant(Viewer, Some("shop")))
        list   <- body(a.routes, get("/projects", vShop)).flatMap(r => as[List[ProjectInfo]](r._2))
        org    <- body(a.routes, get("/org", vShop)).flatMap(r => as[OrgInfo](r._2))
        all    <- body(a.routes, get("/projects", envKey)).flatMap(r => as[List[ProjectInfo]](r._2))
        busy   <- code(a.routes, get("/busy", vShop))
        metric <- code(a.routes, get("/quiet", vShop))
      yield assertTrue(list.map(_.name) == List("shop"), org.projects.map(_.name) == List("shop"),
        all.map(_.name).toSet == Set("default", "shop"), busy == 200, metric == 200)
    },
    test("a key is shown once and stored only as a SHA-256 hash") {
      for
        dir    <- tempDir
        sec    <- security(dir = Some(dir))
        routes  = sec.protect(sec.routes(ZIO.succeed(Set("default"))))
        made   <- body(routes, post("/auth/keys", envKey, newKey("ci", Grant(Viewer))))
        created <- as[CreatedApiKey](made._2)
        listed <- body(routes, get("/auth/keys", envKey))
        onDisk  = Files.readString(dir.resolve("security").resolve("changes.log"))
        st     <- sec.store.state
      yield assertTrue(made._1 == 200, created.token.startsWith("zsk_" + created.key.id + "_"),
        created.token.length > 40, !listed._2.contains(created.token),
        !onDisk.contains(created.token),
        onDisk.contains(Crypto.sha256Hex(created.token)),
        st.keys(created.key.id).hash == Crypto.sha256Hex(created.token))
    },
    test("rotating gives a new token; the old one stops at once, or after the grace period") {
      for
        a      <- app()
        token  <- key(a.sec, "ci", Grant(Viewer))
        id      = ApiKeys.idOf(token).get
        rot    <- body(a.routes, post(s"/auth/keys/$id/rotate", envKey, "{}"))
                    .flatMap(r => as[CreatedApiKey](r._2))
        old    <- code(a.routes, get("/jobs", token))
        fresh  <- code(a.routes, get("/jobs", rot.token))
        grace  <- body(a.routes, post(s"/auth/keys/$id/rotate", envKey, """{"graceSeconds":60}"""))
                    .flatMap(r => as[CreatedApiKey](r._2))
        still  <- code(a.routes, get("/jobs", rot.token))
        newest <- code(a.routes, get("/jobs", grace.token))
        tooLong <- code(a.routes,
                     post(s"/auth/keys/$id/rotate", envKey, """{"graceSeconds":9999999}"""))
      yield assertTrue(old == 401, fresh == 200, still == 200, newest == 200, rot.key.id == id,
        grace.key.previousValidUntil.isDefined, tooLong == 400)
    },
    test("a revoked or expired key stops working at once") {
      for
        a       <- app()
        token   <- key(a.sec, "ci", Grant(Admin))
        id       = ApiKeys.idOf(token).get
        before  <- code(a.routes, get("/jobs", token))
        revoked <- body(a.routes, delete(s"/auth/keys/$id", envKey))
                     .flatMap(r => as[ApiKeyInfo](r._2))
        after   <- code(a.routes, get("/jobs", token))
        rotate  <- code(a.routes, post(s"/auth/keys/$id/rotate", envKey, "{}"))
        (k, t)   = ApiKeys.create(NewApiKey("old", List(Grant(Admin))), "test", 0L)
        _       <- a.sec.store.change(
                     SecurityChange.KeyPut(k.copy(info = k.info.copy(expiresAt = Some(1L)))))
        expired <- code(a.routes, get("/jobs", t))
      yield assertTrue(before == 200, revoked.revokedAt.isDefined, after == 401, rotate == 409,
        expired == 401)
    },
    test("forged or malformed tokens are refused") {
      for
        a      <- app()
        token  <- key(a.sec, "ci", Grant(Admin))
        id      = ApiKeys.idOf(token).get
        forged  = s"zsk_${id}_" + "A" * 43
        bad     = List(forged, "zsk_", s"zsk_$id", "zsk_zzzz_abc", token.dropRight(1), " ")
        codes  <- ZIO.foreach(bad)(t =>
                    code(a.routes, get("/jobs", t)))
      yield assertTrue(codes.forall(_ == 401))
    },
    test("grants must name existing projects; a key needs a grant and a name") {
      for
        a        <- app()
        unknown  <- code(a.routes,
                      post("/auth/keys", envKey, newKey("x", Grant(Viewer, Some("nope")))))
        noGrant  <- code(a.routes, post("/auth/keys", envKey, NewApiKey("x", Nil).toJson))
        noName   <- code(a.routes, post("/auth/keys", envKey, newKey(" ", Grant(Viewer))))
        badJson  <- code(a.routes, post("/auth/keys", envKey, "{"))
      yield assertTrue(unknown == 404, noGrant == 400, noName == 400, badJson == 400)
    },
    test("every answer carries a request id; a given one is kept") {
      for
        a    <- app()
        mine <- a.routes.runZIO(get("/jobs", envKey).addHeader("X-Request-Id", "abc-123"))
        made <- a.routes.runZIO(get("/jobs", envKey))
        bad  <- a.routes.runZIO(get("/jobs", envKey).addHeader("X-Request-Id", "<script>"))
      yield assertTrue(mine.rawHeader("X-Request-Id").contains("abc-123"),
        made.rawHeader("X-Request-Id").exists(_.length == 36),
        bad.rawHeader("X-Request-Id").exists(_ != "<script>"))
    },
    test("MCP: read tools need a viewer of the organization, write tools an operator") {
      for
        engine  <- TestKit.engine(AiTestKit.setup)
        system  <- AiTestKit.system(engine)
        sec     <- security()
        routes   = sec.protect(Mcp(AiTools(system, true), "test").routes)
        viewer  <- key(sec, "v", Grant(Viewer))
        project <- key(sec, "vs", Grant(Viewer, Some("default")))
        op      <- key(sec, "o", Grant(Operator))
        call     = (id: Int, tool: String, args: String) =>
                     s"""{"jsonrpc":"2.0","id":$id,"method":"tools/call",""" +
                       s""""params":{"name":"$tool","arguments":$args}}"""
        read     = call(1, "list_projects", "{}")
        write    = call(2, "set_quiet", """{"on":false}""")
        r1      <- code(routes, post("/mcp", viewer, read))
        r2      <- code(routes, post("/mcp", project, read))
        w1      <- code(routes, post("/mcp", viewer, write))
        w2      <- body(routes, post("/mcp", op, write))
        _       <- sec.audit.flush
        audit   <- sec.audit.query(AuditFilter(action = Some(Permissions.mcpAction)))
      yield assertTrue(r1 == 200, r2 == 403, w1 == 403, w2._1 == 200, !w2._2.contains("\"error\""),
        audit.records.map(r => (r.result, r.target)).toSet ==
          Set(("denied", "set_quiet"), ("ok", "set_quiet")))
    },
    test("the console needs an admin: it runs commands with the server's key") {
      for
        a       <- app()
        engine   = a.engines("default")
        sec      = a.sec
        console  = zstrawberries.api.LiveRoutes.console("http://127.0.0.1:1", None, "default")
        routes   = sec.protect(console)
        op      <- key(sec, "o", Grant(Operator))
        denied  <- code(routes, post("/console", op, """{"line":"jobs"}"""))
      yield assertTrue(denied == 403)
    }
  ).provideSome[Scope](Client.default) @@ TestKit.aspects
