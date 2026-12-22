// Error groups and webhook secrets in a 3-node cluster: a failure, a status set by hand and a
// secret are in the replicated log, so every node has them and the next leader keeps them.
// Until every node knows error groups (cluster version 11), changes answer 409.
package zstrawberries

import java.nio.file.Files
import zio.*
import zio.http.Client
import zio.test.*
import zstrawberries.AlertClusterSpec.cluster
import zstrawberries.ClusterSpec.{leaderOf, gateOpen, retrying}
import zstrawberries.engine.ErrorGrouping
import zstrawberries.model.*

object ErrorClusterSpec extends ZIOSpecDefault:
  def job(id: String): Job =
    Job(id, "q", "charge", Map.empty, None, JobStatus.Failed, 1, 0, None, None, None, None, None,
      0L, 0L)

  def ok[A](io: IO[ApiError, A]): Task[A] = io.mapError(e => RuntimeException(e.message))

  def spec = suite("error groups in a cluster")(
    test("a group's status and a webhook secret reach every node and stay with the next leader") {
      for
        dir    <- ZIO.attempt(Files.createTempDirectory("zs-errors-cluster"))
        all    <- cluster(dir)
        nodes   = all.map(_._1)
        _      <- gateOpen(nodes)
        first  <- leaderOf(nodes)
        (old, e1) = first
        now    <- Clock.currentTime(java.util.concurrent.TimeUnit.MILLISECONDS)
        f       = ErrorGrouping.failure(job("j1"), "default", 1, now, "Timeout", "took 31 s")
        _      <- e1.store.save(job("j1"))
        _      <- e1.store.recordFailure(f)
        set    <- ok(e1.errors.setStatus(f.group, ErrorStatus.resolved, Some("ops")))
        added  <- ok(e1.webhooks.add(NewWebhookSecret(None)))
        copies <- ZIO.foreach(nodes)(n => retrying(s"${n.id}: not replicated")(ZIO.succeed {
                    val st = n.raft.machine.current
                    Option.when(st.errors.groups.get(f.group).exists(_.status == ErrorStatus.resolved)
                      && st.webhooks.secrets.exists(_.id == added.info.id))(())
                  }))
        _      <- old.scope.close(Exit.unit)
        others  = nodes.filterNot(_ == old)
        next   <- leaderOf(others)
        (_, e2) = next
        seen   <- ok(e2.errors.get(f.group))
        hooks  <- e2.webhooks.view
        _      <- ZIO.foreachDiscard(others)(_.scope.close(Exit.unit))
      yield assertTrue(set.status == ErrorStatus.resolved, copies.size == 3,
        seen.group.status == ErrorStatus.resolved, seen.group.statusBy.contains("ops"),
        seen.group.count == 1, hooks.secrets.map(_.id) == List(added.info.id))
    },
    test("until every node knows error groups (cluster version 11), changes answer 409") {
      for
        dir   <- ZIO.attempt(Files.createTempDirectory("zs-errors-gate"))
        all   <- cluster(dir, old = Set("n3"))
        nodes  = all.map(_._1)
        found <- leaderOf(nodes)
        (_, e) = found
        _     <- ZIO.sleep(2.seconds)
        res   <- e.errors.setStatus("0123456789abcdef", ErrorStatus.resolved, None).either
        key   <- e.webhooks.add(NewWebhookSecret(None)).either
        book  <- e.store.errors
        _     <- ZIO.foreachDiscard(nodes)(_.scope.close(Exit.unit))
      yield assertTrue(res.left.exists(_.message.contains("upgraded")),
        key.left.exists(_.message.contains("upgraded")), book.groups.isEmpty)
    }
  ).provide(Client.default) @@ TestKit.aspects @@ TestAspect.sequential @@
    TestAspect.timeout(180.seconds)
