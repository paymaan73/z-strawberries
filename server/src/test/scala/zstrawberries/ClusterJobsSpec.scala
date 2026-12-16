// The new job features in a 3-node cluster: a project's queues change on its leader without
// a restart, a unique key is decided by the project's leader and still holds after a
// failover, and while one node runs an older version unique jobs are refused.
package zstrawberries

import java.nio.file.Files
import zio.*
import zio.test.*
import zstrawberries.ClusterSpec.*
import zstrawberries.TestKit.*
import zstrawberries.cluster.*
import zstrawberries.model.*

object ClusterJobsSpec extends ZIOSpecDefault:
  def uniqueLong(key: String) = request("q", "long").copy(uniqueKey = Some(key))

  def spec = suite("cluster: queue changes and unique jobs")(
    test("a queue change reaches the project's leader: same engine, the running job goes on") {
      for
        dir     <- ZIO.attempt(Files.createTempDirectory("zs-cluster-queues"))
        started <- cluster(dir)
        (_, nodes) = started
        meta    <- metaLeader(nodes)
        _       <- meta.projects.add(NewProject("shop", None, List(queue("q"))))
        found   <- projectLeader(nodes, "shop")
        (node, engine) = found
        slow    <- enqueue(engine, request("q", "slow"))
        _       <- retrying("slow job not running")(
                     engine.store.get(slow.id).map(_.filter(_.status == JobStatus.Running)))
        _       <- meta.projects.change("shop",
                     ProjectChange(None, Some(List(queue("q", 2), queue("extra")))))
        _       <- retrying("queue extra not there")(ZIO.succeed(engine.queues.config("extra")))
        same    <- node.projects.member("shop")
                     .flatMap(m => ZIO.foreach(m)(_.leader.engine)).map(_.flatten)
        extra   <- enqueue(engine, request("extra", "noop"))
        _       <- waitForStatus(engine, extra.id, JobStatus.Succeeded)
        done    <- waitForStatus(engine, slow.id, JobStatus.Succeeded)
        events  <- engine.store.timeline(slow.id).map(_.map(_.kind))
        _       <- ZIO.foreachDiscard(nodes)(_.scope.close(Exit.unit))
      yield assertTrue(
        same.exists(_ eq engine),
        engine.queues.config("q").exists(_.partitions == 2),
        events.count(_ == EventKind.Started) == 1,
        !events.contains(EventKind.Recovered)
      )
    } @@ TestAspect.timeout(120.seconds),
    test("the leader decides a unique key; after a failover the new leader still sees it held") {
      for
        dir     <- ZIO.attempt(Files.createTempDirectory("zs-cluster-unique"))
        started <- cluster(dir)
        (configs, nodes) = started
        _       <- gateOpen(nodes)
        found   <- leaderOf(nodes)
        (first, engine) = found
        job     <- enqueue(engine, uniqueLong("nightly"))
        dup     <- engine.jobs.enqueue(uniqueLong("nightly")).flip
        _       <- replicated(nodes, job.id, JobStatus.Running)
        _       <- first.scope.close(Exit.unit)
        others   = nodes.filterNot(_ == first)
        again   <- leaderOf(others)
        (_, next) = again
        dup2    <- next.jobs.enqueue(uniqueLong("nightly")).flip
        _       <- waitForStatus(next, job.id, JobStatus.Succeeded)
        free    <- enqueue(next, request("q", "noop").copy(uniqueKey = Some("nightly")))
        _       <- ZIO.foreachDiscard(others)(_.scope.close(Exit.unit))
      yield assertTrue(
        dup.asInstanceOf[ApiError.Conflict].jobId.contains(job.id),
        dup2.asInstanceOf[ApiError.Conflict].jobId.contains(job.id),
        free.id != job.id
      )
    } @@ TestAspect.timeout(120.seconds),
    test("while one node runs an older version, a unique enqueue is a 409 and nothing is written") {
      for
        dir     <- ZIO.attempt(Files.createTempDirectory("zs-cluster-unique-old"))
        started <- cluster(dir, old = Set("n3"))
        (_, nodes) = started
        found   <- leaderOf(nodes)
        (_, engine) = found
        no      <- engine.jobs.enqueue(request("q", "noop").copy(uniqueKey = Some("k"))).flip
        plain   <- enqueue(engine, request("q", "noop").copy(priority = Some(9)))
        _       <- waitForStatus(engine, plain.id, JobStatus.Succeeded)
        all     <- engine.store.list(None, None, 10)
        _       <- ZIO.foreachDiscard(nodes)(_.scope.close(Exit.unit))
      yield assertTrue(
        no.isInstanceOf[ApiError.Conflict], no.message.contains("upgraded"),
        all.map(_.id) == List(plain.id), all.head.priority == 9)
    } @@ TestAspect.timeout(120.seconds)
  ) @@ TestKit.aspects @@ TestAspect.sequential @@ TestAspect.timeout(300.seconds)
