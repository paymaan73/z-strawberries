// A 3-node Raft cluster in one JVM: jobs are replicated to every node, the leader's view and
// the replicated view agree, and when the leader goes away another node finishes its job.
package zstrawberries

import java.nio.file.{Files, Path}
import zio.*
import zio.test.*
import zstrawberries.TestKit.*
import zstrawberries.cluster.*
import zstrawberries.engine.*
import zstrawberries.model.*

object ClusterSpec extends ZIOSpecDefault:
  val setup = Setup(
    List(queue("q")),
    List(JobHandler("noop", _ => ZIO.unit), JobHandler("slow", _ => ZIO.sleep(2.seconds))),
    Nil
  )

  final case class TestNode(id: String, raft: RaftNode, leader: LeaderEngine, scope: Scope.Closeable,
      server: ClusterServer, projects: ClusterProjects, work: WorkSwitch)

  // Short, so the tests do not wait long; the server's default is 5 s.
  val lease: Duration = 1.second

  def freePort: Task[Int] =
    ZIO.attempt { val socket = java.net.ServerSocket(0); try socket.getLocalPort finally socket.close() }

  def start(config: ClusterConfig, dir: Path): Task[TestNode] =
    for
      scope  <- Scope.make
      calls  <- Ref.make(Vector.empty[String])
      db     <- AppDb.make(s"cluster-${config.self.id}-${java.util.UUID.randomUUID}")
      work    = WorkSwitch()
      tools   = Tools(FakeHttp(calls), db, "http://fake", work = work)
      server <- scope.extend[Any](ClusterServer.make(config, dir.resolve(config.self.id).toString, 10000))
      ps     <- scope.extend[Any](ClusterProjects.make("acme", "Acme", server, setup, tools, 100, 5.millis,
                  (_, _) => (_ => ZIO.succeed(zio.http.Response.ok)), lease))
      member <- ps.member("default").someOrFail(RuntimeException("no default project"))
    yield TestNode(config.self.id, member.node, member.leader, scope, server, ps, work)

  def cluster(dir: Path): Task[(List[ClusterConfig], List[TestNode])] =
    for
      ports   <- ZIO.foreach(List(1, 2, 3))(_ => freePort)
      members  = List("n1", "n2", "n3").zip(ports).map((id, p) => s"$id=127.0.0.1:$p:0").mkString(",")
      configs <- ZIO.foreach(List("n1", "n2", "n3"))(id =>
                   ZIO.fromEither(ClusterConfig.parse(id, members)).mapError(RuntimeException(_)))
      nodes   <- ZIO.foreach(configs)(start(_, dir))
    yield (configs, nodes)

  def retrying[A](what: String)(get: Task[Option[A]]): Task[A] =
    get.someOrFail(RuntimeException(what)).retry(Schedule.spaced(100.millis) && Schedule.recurs(300))

  /** Waits (max 20 s) until one of the nodes runs the engine. */
  def leaderOf(nodes: List[TestNode]): Task[(TestNode, Engine)] =
    ZIO.foreach(nodes)(n => n.leader.engine.map(_.map(n -> _)))
      .map(_.flatten.headOption)
      .someOrFail(RuntimeException("no leader yet"))
      .retry(Schedule.spaced(100.millis) && Schedule.recurs(200))

  /** Waits until every node's replicated copy says the job has this status. */
  def replicated(nodes: List[TestNode], id: String, status: JobStatus): Task[Unit] =
    ZIO.foreachDiscard(nodes) { n =>
      ZIO.succeed(n.raft.machine.current.jobs.get(id).map(_.status))
        .filterOrFail(_.contains(status))(RuntimeException(s"${n.id} has not got $id yet"))
        .retry(Schedule.spaced(50.millis) && Schedule.recurs(200))
    }

  def spec = suite("cluster")(
    test("jobs reach every node, and a new leader finishes the job of a leader that left") {
      for
        dir     <- ZIO.attempt(Files.createTempDirectory("zs-cluster"))
        ports   <- ZIO.foreach(List(1, 2, 3))(_ => freePort)
        members  = List("n1", "n2", "n3").zip(ports).map((id, p) => s"$id=127.0.0.1:$p:0").mkString(",")
        configs <- ZIO.foreach(List("n1", "n2", "n3"))(id =>
                     ZIO.fromEither(ClusterConfig.parse(id, members)).mapError(RuntimeException(_)))
        nodes   <- ZIO.foreach(configs)(start(_, dir))
        // 1. Many quick jobs: all succeed and every node has all of them.
        found   <- leaderOf(nodes)
        (first, engine) = found
        quick   <- ZIO.foreach(1 to 200)(_ => enqueue(engine, request("q", "noop")))
        _       <- ZIO.foreachDiscard(quick)(job => replicated(nodes, job.id, JobStatus.Succeeded))
        // The leader's own view and the replicated view are the same, change for change.
        mine    <- engine.store.list(None, None, Int.MaxValue).map(_.map(j => j.id -> j).toMap)
        copy     = first.raft.machine.current.jobs
        // 2. A slow job is running when its leader goes away.
        slow    <- enqueue(engine, request("q", "slow"))
        _       <- replicated(nodes, slow.id, JobStatus.Running)
        gone    <- Clock.nanoTime
        _       <- first.scope.close(Exit.unit)
        others   = nodes.filterNot(_ == first)
        again   <- leaderOf(others)
        took    <- Clock.nanoTime.map(t => Duration.fromNanos(t - gone))
        (second, next) = again
        done    <- waitForStatus(next, slow.id, JobStatus.Succeeded)
        events  <- next.store.timeline(slow.id).map(_.map(_.kind))
        // 3. The old leader comes back as a follower and catches up.
        back    <- start(configs.find(_.self.id == first.id).get, dir)
        _       <- replicated(List(back), slow.id, JobStatus.Succeeded)
        _       <- ZIO.foreachDiscard(back :: others)(_.scope.close(Exit.unit))
      yield assertTrue(
        mine == copy,
        second.id != first.id,
        took >= lease, // a new leader waits out the old leader's lease before it runs jobs
        done.status == JobStatus.Succeeded,
        events.contains(EventKind.Recovered)
      )
    }
    ,
    test("rolling update: the leader goes quiet, its running job ends, then the next leader takes over") {
      for
        dir     <- ZIO.attempt(Files.createTempDirectory("zs-cluster-rolling"))
        started <- cluster(dir)
        (_, nodes) = started
        found   <- leaderOf(nodes)
        (first, engine) = found
        slow    <- enqueue(engine, request("q", "slow"))
        _       <- replicated(nodes, slow.id, JobStatus.Running)
        // What a stop signal does on the leader: quiet, then wait for the running jobs.
        left    <- first.work.drain(10.seconds)
        waiting <- enqueue(engine, request("q", "noop")) // accepted while quiet, not started
        _       <- replicated(nodes, slow.id, JobStatus.Succeeded)
        held    <- engine.store.get(waiting.id).map(_.map(_.status))
        leads   <- first.leader.engine.map(_.isDefined) // the lease held all along
        _       <- first.scope.close(Exit.unit)
        others   = nodes.filterNot(_ == first)
        again   <- leaderOf(others)
        (_, next) = again
        done    <- waitForStatus(next, waiting.id, JobStatus.Succeeded)
        events  <- next.store.timeline(slow.id).map(_.map(_.kind))
        _       <- ZIO.foreachDiscard(others)(_.scope.close(Exit.unit))
      yield assertTrue(
        left == 0,
        held.contains(JobStatus.Enqueued),
        leads,
        done.status == JobStatus.Succeeded,
        !events.contains(EventKind.Recovered) // it ended before the restart: nothing ran twice
      )
    },
    test("a leader cut off from the majority stops its jobs before any new leader may start them") {
      for
        dir     <- ZIO.attempt(Files.createTempDirectory("zs-cluster-fence"))
        started <- cluster(dir)
        (_, nodes) = started
        found   <- leaderOf(nodes)
        (first, engine) = found
        slow    <- enqueue(engine, request("q", "slow"))
        _       <- replicated(nodes, slow.id, JobStatus.Running)
        // The two followers go away: the leader can no longer reach a majority, but Raft
        // alone would let it think it leads for a while.
        _       <- ZIO.foreachDiscard(nodes.filterNot(_ == first))(_.scope.close(Exit.unit))
        cut     <- Clock.nanoTime // from here no majority can confirm the leader
        _       <- first.leader.engine.filterOrFail(_.isEmpty)(RuntimeException("still running jobs"))
                     .retry(Schedule.spaced(20.millis) && Schedule.recurs(500))
        fenced  <- Clock.nanoTime.map(t => Duration.fromNanos(t - cut))
        _       <- first.scope.close(Exit.unit)
      yield assertTrue(
        // A new leader is elected after the last renewal was sent and then waits a whole
        // lease, so stopping within the lease means the two never run jobs at the same time.
        fenced < lease
      )
    },
    test("every project is its own Raft group, with its own leader and its own jobs") {
      for
        dir     <- ZIO.attempt(Files.createTempDirectory("zs-cluster-projects"))
        started <- cluster(dir)
        (_, nodes) = started
        meta    <- retrying("no leader of the project list")(
                     ZIO.foreach(nodes)(n => n.server.metaLeaderReady.map(Option.when(_)(n))).map(_.flatten.headOption))
        names    = List("shop", "mobile", "billing", "search", "ads", "crm")
        _       <- ZIO.foreachDiscard(names)(n => meta.projects.add(NewProject(n, None, List(queue("q")))))
        // Every node joins every project's group; each group elects a leader that runs its engine.
        leaders <- ZIO.foreach(names) { name =>
                     retrying(s"no leader for $name")(
                       ZIO.foreach(nodes)(n => n.projects.member(name).flatMap {
                         case Some(m) => m.leader.engine.map(_.map(e => (n, e)))
                         case None    => ZIO.none
                       }).map(_.flatten.headOption)).map(name -> _)
                   }
        byName   = leaders.toMap
        (shopNode, shop) = byName("shop")
        job     <- enqueue(shop, request("q", "noop"))
        _       <- waitForStatus(shop, job.id, JobStatus.Succeeded)
        // The job is in shop's group on every node, and in no other project's.
        _       <- ZIO.foreachDiscard(nodes)(n => retrying(s"${n.id} has not got the shop job")(
                     n.projects.member("shop").map(_.flatMap(_.node.machine.current.jobs.get(job.id)))
                       .map(_.filter(_.status == JobStatus.Succeeded))))
        elsewhere <- ZIO.foreach(nodes)(n => n.projects.member("mobile").map(_.flatMap(_.node.machine.current.jobs.get(job.id))))
        // Removing a project: every node leaves its group.
        _       <- meta.projects.remove("ads")
        _       <- ZIO.foreachDiscard(nodes)(n => retrying(s"${n.id} still in ads")(
                     n.projects.member("ads").map(m => Option.when(m.isEmpty)(()))))
        org     <- nodes.last.projects.org
        _       <- ZIO.foreachDiscard(nodes)(_.scope.close(Exit.unit))
        masters  = leaders.map(_._2._1.id).distinct
      yield assertTrue(
        elsewhere.forall(_.isEmpty),
        masters.size >= 2, // the projects are led by different nodes: multi-master
        org.projects.map(_.name) == List("default", "shop", "mobile", "billing", "search", "crm"),
        org.projects.find(_.name == "shop").exists(_.jobs == 1)
      )
    }
  ) @@ TestKit.aspects @@ TestAspect.sequential @@ TestAspect.timeout(180.seconds)
