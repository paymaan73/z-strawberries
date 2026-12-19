// Access control in a 3-node cluster: keys, users and the audit log go through the meta Raft
// group, so a key made on any node works on every node and every node has the same audit
// chain; nothing is written before every node runs protocol 6; the meta snapshot keeps the
// security state and stays readable by older builds; every cluster route has a permission.
package zstrawberries

import java.nio.file.Files
import zio.*
import zio.http.*
import zio.test.*
import zstrawberries.ClusterSpec.*
import zstrawberries.cluster.*
import zstrawberries.engine.Projects.{Saved, SavedProject}
import zstrawberries.model.*
import zstrawberries.model.Role.*
import zstrawberries.security.*

object SecurityClusterSpec extends ZIOSpecDefault:
  def entry(n: Int, node: String): AuditRecord =
    AuditRecord(0, java.lang.System.currentTimeMillis, s"actor$n", "key", "operator", "jobs.retry",
      "POST", s"/jobs/$n/retry", s"$n", "default", "ok", 200, "10.0.0.1", s"req-$n", node)

  def spec = suite("access control in a cluster")(
    test("a key made on one node works on every node; audit chains are the same everywhere") {
      for
        dir     <- ZIO.attempt(Files.createTempDirectory("zs-sec-cluster"))
        started <- cluster(dir)
        (_, nodes) = started
        _       <- gateOpen(nodes)
        stores  <- ZIO.foreach(nodes)(n => ClusterSecurity.store(n.server))
        meta    <- metaLeader(nodes)
        follower = nodes.indexWhere(_ != meta)
        (k, token) =
          ApiKeys.create(NewApiKey("ci", List(Grant(Operator, Some("default")))), "test", 1L)
        _       <- stores(follower).change(SecurityChange.KeyPut(k))
        _       <- ZIO.foreachDiscard(nodes)(n => retrying(s"${n.id} has no key")(
                     ZIO.succeed(n.server.registry.security.keys.get(k.info.id))))
        // Audit records written on different nodes end up in one chain, the same on all.
        _       <- ZIO.foreachDiscard(nodes.zip(stores).zipWithIndex) { case ((n, s), i) =>
                     s.audit(Chunk(entry(i * 2, n.id), entry(i * 2 + 1, n.id)))
                   }
        _       <- ZIO.foreachDiscard(nodes)(n => retrying(s"${n.id} misses audit records")(
                     ZIO.succeed(Option.when(n.server.registry.security.audit.size == 6)(()))))
        chains   = nodes.map(_.server.registry.security)
        // A revocation on another node is seen everywhere at once after it returns.
        sec     <- ZIO.foreach(stores)(s => SecurityTestKit.security().map(t =>
                     Security(t.config, s, t.audit, None, None, None)))
        now      = java.lang.System.currentTimeMillis
        req      = Request.get("/jobs").addHeader("Authorization", s"Bearer $token")
        known   <- ZIO.foreach(sec)(s => s.store.state.map(st => Access.resolve(s, req, st, now)))
        _       <- stores(2).change(SecurityChange.KeyRevoked(k.info.id, now, "test"))
        gone    <- stores(2).state.map(st =>
                     Access.resolve(sec(2), req, st, now))
        _       <- ZIO.foreachDiscard(nodes.reverse)(_.scope.close(Exit.unit))
      yield assertTrue(
        chains.map(_.audit).distinct.size == 1, chains.forall(_.verify.ok),
        chains.head.audit.map(_.seq) == (1L to 6L).toVector,
        known.forall(_.exists(_.id == k.info.id)), gone.isLeft)
    },
    test("before every node runs protocol 6 nothing is written: changes answer 409") {
      for
        dir     <- ZIO.attempt(Files.createTempDirectory("zs-sec-old"))
        started <- cluster(dir, old = Set("n3"))
        (_, nodes) = started
        _       <- metaLeader(nodes)
        store   <- ClusterSecurity.store(nodes.head.server)
        (k, _)   = ApiKeys.create(NewApiKey("ci", List(Grant(Viewer))), "test", 1L)
        out     <- store.change(SecurityChange.KeyPut(k)).either
        audit   <- store.audit(Chunk(entry(1, "n1"))).either
        _       <- ZIO.foreachDiscard(nodes.reverse)(_.scope.close(Exit.unit))
      yield assertTrue(out.left.exists(_.isInstanceOf[ApiError.Conflict]), audit.isLeft,
        nodes.forall(_.server.registry.security == SecurityState.empty))
    },
    test("the meta snapshot keeps the security state beside the project list") {
      val saved = Saved(List(SavedProject("shop", "Shop", 1L, Nil)), clusterVersion = 6)
      val (k, _) = ApiKeys.create(NewApiKey("ci", List(Grant(Admin))), "test", 1L)
      val state = SecurityState.applyChange(
        SecurityState.applyChange(SecurityState.empty, SecurityChange.KeyPut(k)),
        SecurityChange.AuditAppended(List(entry(1, "n1"), entry(2, "n2"))))
      val text  = ClusterSecurity.snapshot(saved, state)
      val plain = ClusterSecurity.snapshot(saved, SecurityState.empty)
      import zio.json.*
      assertTrue(ClusterSecurity.fromSnapshot(text) == state, text.fromJson[Saved] == Right(saved),
        plain == saved.toJson, ClusterSecurity.fromSnapshot(plain) == SecurityState.empty)
    },
    test("every cluster route has a permission entry") {
      for
        dir     <- ZIO.attempt(Files.createTempDirectory("zs-sec-routes"))
        started <- cluster(dir)
        (_, nodes) = started
        n        = nodes.head
        client  <- ZIO.service[Client]
        monitor <- zstrawberries.api.SystemMonitor.make(ZIO.succeed("n1"), dir.toString)
        extras   = ClusterRoutes.Extras(monitor, n.work)
        routes   = ClusterRoutes.manage(n.projects) ++
                     ClusterRoutes.status(n.projects, n.control, extras) ++
                     ClusterRoutes.overview(n.projects, n.control, extras, client, None) ++
                     ClusterRoutes.drain(n.projects, n.control)
        missing  = Permissions.uncovered(routes)
        _       <- ZIO.foreachDiscard(nodes.reverse)(_.scope.close(Exit.unit))
      yield assertTrue(missing.isEmpty)
    }
  ).provideSome[Scope](Client.default) @@ TestKit.aspects @@ TestAspect.sequential @@
    TestAspect.timeout(180.seconds)
