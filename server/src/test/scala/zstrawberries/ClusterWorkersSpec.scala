// Worker management in a 3-node cluster: a paused queue stays paused on the next leader,
// pausing waits for the cluster version, and the cluster view lists nodes that do not answer.
package zstrawberries

import java.nio.file.Files
import zio.*
import zio.http.*
import zio.json.*
import zio.test.*
import zstrawberries.ClusterSpec.*
import zstrawberries.TestKit.*
import zstrawberries.api.SystemMonitor
import zstrawberries.cluster.*
import zstrawberries.model.*

object ClusterWorkersSpec extends ZIOSpecDefault:
  def pause(e: zstrawberries.engine.Engine, on: Boolean) =
    e.queues.pause("q", on).mapError(err => RuntimeException(err.message))

  def spec = suite("worker management in a cluster")(
    test("a paused queue stays paused on the next leader, which starts nothing until resumed") {
      for
        dir     <- ZIO.attempt(Files.createTempDirectory("zs-cluster-pause"))
        nodes   <- cluster(dir).map(_._2)
        _       <- gateOpen(nodes)
        first   <- leaderOf(nodes)
        (old, engine) = first
        _       <- pause(engine, on = true)
        job     <- enqueue(engine, request("q", "noop"))
        _       <- replicated(nodes, job.id, JobStatus.Enqueued)
        // Every node's copy of the log knows the pause, so any node can list it.
        seen    <- ZIO.foreach(nodes)(n => retrying(s"${n.id}: pause not replicated")(
                     n.projects.pausedQueues.map(p => Option.when(p.exists(_.queue == "q"))(p))))
        _       <- old.scope.close(Exit.unit)
        others   = nodes.filterNot(_ == old)
        next    <- leaderOf(others)
        (_, e2)  = next
        paused  <- e2.queues.paused
        held    <- ZIO.sleep(1.second) *> e2.store.get(job.id).map(_.map(_.status))
        _       <- pause(e2, on = false)
        done    <- waitForStatus(e2, job.id, JobStatus.Succeeded)
        _       <- ZIO.foreachDiscard(others)(_.scope.close(Exit.unit))
      yield assertTrue(
        seen.forall(_.map(_.project) == List("default")),
        paused.map(_._1) == List("q"),
        held.contains(JobStatus.Enqueued),
        done.status == JobStatus.Succeeded
      )
    },
    test("until every node runs protocol version 3, pausing a queue answers 409") {
      for
        dir     <- ZIO.attempt(Files.createTempDirectory("zs-cluster-pause-gate"))
        nodes   <- cluster(dir, old = Set("n3")).map(_._2) // n3 acts as an older node
        found   <- leaderOf(nodes)
        (_, e)   = found
        _       <- ZIO.sleep(2.seconds) // several upkeep rounds: the version must not rise
        err     <- e.queues.pause("q", on = true).flip
        version  = nodes.head.server.registry.current.clusterVersion
        _       <- ZIO.foreachDiscard(nodes)(_.scope.close(Exit.unit))
      yield assertTrue(version < Protocol.queuePause, err.isInstanceOf[ApiError.Conflict],
        err.message.contains("upgraded"))
    },
    test("the cluster overview lists this node with what it leads, and nodes that do not answer") {
      for
        dir     <- ZIO.attempt(Files.createTempDirectory("zs-cluster-overview"))
        nodes   <- cluster(dir).map(_._2)
        found   <- leaderOf(nodes)
        (n, _)   = found
        client  <- ZIO.service[Client]
        monitor <- SystemMonitor.make(ZIO.succeed("test"), dir.toString)
        // The test nodes have no HTTP port, so the other two can not be asked.
        extras   = ClusterRoutes.Extras(monitor, n.work)
        routes   = ClusterRoutes.overview(n.projects, n.control, extras, client, None, 500.millis)
        request  = Request.get(URL.decode("/cluster/overview").toOption.get)
        text    <- routes.runZIO(request).flatMap(_.body.asString)
        view     = text.fromJson[ClusterOverview].toOption.get
        self     = view.nodes.find(_.node == n.id).get
        _       <- ZIO.foreachDiscard(nodes)(_.scope.close(Exit.unit))
      yield assertTrue(
        view.answeredBy == n.id, view.nodes.size == 3, view.partial,
        self.reachable, self.leading.contains("default"), self.version == Protocol.version,
        view.nodes.count(!_.reachable) == 2,
        view.projects.exists(p => p.project == "default" && p.leader.contains(n.id))
      )
    }.provideSome[Scope](Client.default)
  ) @@ TestKit.aspects @@ TestAspect.sequential @@ TestAspect.timeout(180.seconds)
