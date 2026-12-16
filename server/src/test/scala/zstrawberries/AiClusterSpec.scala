// The business context in a 3-node cluster: the default project's leader commits it through
// Raft, and every node reads it from its own replicated copy.
package zstrawberries

import java.nio.file.Files
import zio.*
import zio.http.Client
import zio.test.*
import zstrawberries.cluster.ClusterContext
import zstrawberries.model.*

object AiClusterSpec extends ZIOSpecDefault:
  def spec = suite("ai in a cluster")(
    test("the leader commits the business context; every node reads it") {
      for
        client <- ZIO.service[Client]
        dir <- ZIO.attempt(Files.createTempDirectory("zs-ai-cluster"))
        nodes <- ClusterSpec.cluster(dir).map(_._2)
        leader <- ClusterSpec.leaderOf(nodes).map(_._1)
        stores = nodes.map(n => n -> ClusterContext.store(n.projects, client, None))
        _ <- stores.find(_._1 == leader).get._2.save(AssistantContext("payments = card charges", 1))
        seen <- ZIO.foreach(stores)((_, store) =>
          store.get.someOrFail(RuntimeException("not replicated yet"))
            .retry(Schedule.spaced(50.millis) && Schedule.recurs(200)))
        _ <- ZIO.foreachDiscard(nodes)(_.scope.close(Exit.unit))
      yield assertTrue(seen.size == 3, seen.forall(_.text == "payments = card charges"))
    }
  ).provide(Client.default) @@ TestKit.aspects @@ TestAspect.timeout(120.seconds)
