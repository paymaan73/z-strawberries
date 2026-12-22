// Pull workers in a 3-node cluster: leases are taken on the project's leader; a follower
// answers the worker routes as it answers every other route of the leader (it forwards, or
// says 503 when it can not); a failover runs the leased job again on the new leader and the
// old lease is lost. Until every node runs protocol 12, external queues and the worker role
// answer 409.
package zstrawberries

import java.nio.file.Files
import zio.*
import zio.http.*
import zio.json.*
import zio.test.*
import zstrawberries.ClusterSpec.*
import zstrawberries.TestKit.*
import zstrawberries.cluster.*
import zstrawberries.engine.*
import zstrawberries.model.*
import zstrawberries.security.{ApiKeys, SecurityChange}

object PullWorkersClusterSpec extends ZIOSpecDefault:
  val rails = queue("rails").copy(external = true, maxAttempts = 3, backoffMillis = 10)

  def lease(e: Engine): Task[List[LeasedJob]] =
    e.queues.lease(LeaseRequest("w1", List("rails"), Some(1), Some(30), Some(10)))
      .mapError(err => RuntimeException(err.message))

  def answer(node: TestNode, req: Request): Task[Response] =
    node.projects.member("shop").someOrFail(RuntimeException(s"${node.id} has no shop"))
      .flatMap(m => ZIO.scoped(ClusterRoutes.project("shop", m, Routes.empty)(req)))
      .provide(Client.default)

  def spec = suite("pull workers in a cluster")(
    test("leases on the leader, a follower answers like other routes, a failover loses the lease") {
      for
        dir     <- ZIO.attempt(Files.createTempDirectory("zs-pull-cluster"))
        started <- cluster(dir)
        (_, nodes) = started
        _       <- gateOpen(nodes)
        meta    <- metaLeader(nodes)
        _       <- meta.projects.add(NewProject("shop", None, List(rails)))
        found   <- projectLeader(nodes, "shop")
        (leader, engine) = found
        follower = nodes.filterNot(_ == leader).head
        job     <- enqueue(engine, request("rails", "ReportJob"))
        first   <- lease(engine)
        _       <- ZIO.foreachDiscard(nodes)(n => retrying(s"${n.id}: not running")(
                     n.projects.member("shop").map(_.flatMap(_.node.machine.current.jobs.get(job.id))
                       .filter(_.status == JobStatus.Running))))
        // On the leader the route answers from its engine; a follower that may not forward
        // again (the header of a forwarded call) answers 503, as for GET /queues.
        body     = """{"worker":"w2","queues":["rails"],"waitSeconds":0}"""
        onLeader <- answer(leader, Request.post("/workers/lease", Body.fromString(body)))
        list     <- answer(leader, Request.get("/workers")).flatMap(_.body.asString)
        mark     = "X-ZStrawberries-Forwarded" -> "1"
        onOther  <- answer(follower, Request.post("/workers/lease", Body.fromString(body))
                      .addHeader(mark._1, mark._2))
        queues   <- answer(follower, Request.get("/queues").addHeader(mark._1, mark._2))
        // The leader goes away: the job runs again on the next leader, the old lease is lost.
        _       <- leader.scope.close(Exit.unit)
        others   = nodes.filterNot(_ == leader)
        next    <- projectLeader(others, "shop")
        (_, e2)  = next
        lostOld <- e2.leases.heartbeat(job.id, HeartbeatRequest(first.head.leaseToken)).either
        again   <- lease(e2)
        _       <- e2.leases.complete(job.id, CompleteRequest(again.head.leaseToken))
                     .mapError(p => RuntimeException(p.toString))
        done    <- waitForStatus(e2, job.id, JobStatus.Succeeded)
        lines   <- e2.store.timeline(job.id).map(_.map(_.kind))
        _       <- ZIO.foreachDiscard(others)(_.scope.close(Exit.unit))
      yield assertTrue(
        first.map(_.id) == List(job.id), first.head.attempt == 1,
        onLeader.status == Status.Ok, list.contains("\"name\":\"w1\""),
        onOther.status == Status.ServiceUnavailable, queues.status == onOther.status,
        lostOld.left.exists {
          case Leases.Problem.Lost(l) => l.error == "lease_lost"
          case _                      => false
        },
        again.map(_.id) == List(job.id), again.head.attempt == 2, done.attempts == 2,
        lines.contains(EventKind.Recovered))
    } @@ TestAspect.timeout(150.seconds),
    test("until every node runs protocol 12, external queues and the worker role answer 409") {
      for
        dir     <- ZIO.attempt(Files.createTempDirectory("zs-pull-old"))
        ports   <- ZIO.foreach(List(1, 2, 3))(_ => freePort)
        members  = List("n1", "n2", "n3").zip(ports).map((id, p) => s"$id=127.0.0.1:$p:0").mkString(",")
        configs <- ZIO.foreach(List("n1", "n2", "n3"))(id =>
                     ZIO.fromEither(ClusterConfig.parse(id, members)).mapError(RuntimeException(_)))
        // n3 runs the build before pull workers: the cluster stays at the version before.
        before   = Protocol.pullWorkers - 1
        nodes   <- ZIO.foreach(configs)(c =>
                     start(c, dir, if c.self.id == "n3" then before else Protocol.version))
        meta    <- metaLeader(nodes)
        _       <- meta.server.submitMeta(RegistryMachine.Change.SetClusterVersion(before))
        _       <- ZIO.foreachDiscard(nodes)(n => retrying(s"${n.id}: cluster version not set")(
                     ZIO.succeed(Option.when(n.server.registry.current.clusterVersion == before)(()))))
        queue   <- meta.projects.add(NewProject("shop", None, List(rails))).either
        plain   <- meta.projects.add(NewProject("shop", None, List(TestKit.queue("rails")))).either
        store   <- ZIO.scoped(ClusterSecurity.store(meta.server).flatMap { s =>
                     val (k, _) = ApiKeys.create(NewApiKey("ci",
                       List(Grant(Role.Worker, Some("shop")))), "test", 1L)
                     val (v, _) = ApiKeys.create(NewApiKey("ro", List(Grant(Role.Viewer))), "test", 1L)
                     s.change(SecurityChange.KeyPut(k)).either
                       .zip(s.change(SecurityChange.KeyPut(v)).either)
                   })
        (worker, viewer) = store
        _       <- ZIO.foreachDiscard(nodes.reverse)(_.scope.close(Exit.unit))
      yield assertTrue(
        queue.left.exists(e => e.isInstanceOf[ApiError.Conflict] && e.message.contains("upgraded")),
        plain.isRight,
        worker.left.exists(_.message.contains("worker role")), viewer.isRight)
    } @@ TestAspect.timeout(150.seconds)
  ) @@ TestKit.aspects @@ TestAspect.sequential @@ TestAspect.timeout(320.seconds)
