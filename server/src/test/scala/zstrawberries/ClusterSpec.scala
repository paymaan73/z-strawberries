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

  final case class TestNode(id: String, raft: RaftNode, leader: LeaderEngine, scope: Scope.Closeable)

  def freePort: Task[Int] =
    ZIO.attempt { val socket = java.net.ServerSocket(0); try socket.getLocalPort finally socket.close() }

  def start(config: ClusterConfig, dir: Path): Task[TestNode] =
    for
      scope  <- Scope.make
      calls  <- Ref.make(Vector.empty[String])
      db     <- AppDb.make(s"cluster-${config.self.id}-${java.util.UUID.randomUUID}")
      tools   = Tools(FakeHttp(calls), db, "http://fake")
      raft   <- scope.extend[Any](RaftNode.make(config, dir.resolve(config.self.id).toString, 10000))
      leader <- scope.extend[Any](LeaderEngine.make(raft, setup, tools, 100, 5.millis))
    yield TestNode(config.self.id, raft, leader, scope)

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
        _       <- first.scope.close(Exit.unit)
        others   = nodes.filterNot(_ == first)
        again   <- leaderOf(others)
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
        done.status == JobStatus.Succeeded,
        events.contains(EventKind.Recovered)
      )
    }
  ) @@ TestKit.aspects @@ TestAspect.timeout(120.seconds)
