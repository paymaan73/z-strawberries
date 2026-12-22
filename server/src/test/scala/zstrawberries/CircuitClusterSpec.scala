// Circuit breakers in a 3-node cluster: the project's leader owns them; a state forced by
// hand is in the replicated log, so every node has it and the next leader keeps it. Until
// every node knows circuits (cluster version 8), forcing answers 409.
package zstrawberries

import java.nio.file.Files
import zio.*
import zio.http.Client
import zio.test.*
import zstrawberries.AlertClusterSpec.cluster
import zstrawberries.ClusterSpec.{leaderOf, gateOpen, retrying}
import zstrawberries.model.*

object CircuitClusterSpec extends ZIOSpecDefault:
  val host = "api.stripe.com"

  def spec = suite("circuits in a cluster")(
    test("a forced state reaches every node and stays with the next leader") {
      for
        dir    <- ZIO.attempt(Files.createTempDirectory("zs-circuits-cluster"))
        all    <- cluster(dir)
        nodes   = all.map(_._1)
        _      <- gateOpen(nodes)
        first  <- leaderOf(nodes)
        (old, e1) = first
        forced <- e1.circuits.force("api.stripe.com", CircuitForce.Open)
                    .mapError(e => RuntimeException(e.message))
        copies <- ZIO.foreach(nodes)(n => retrying(s"${n.id}: not replicated")(ZIO.succeed(
                    Option.when(n.raft.machine.current.circuits.forced.contains(host))(()))))
        _      <- old.scope.close(Exit.unit)
        others  = nodes.filterNot(_ == old)
        next   <- leaderOf(others)
        (_, e2) = next
        seen   <- e2.circuits.view("api.stripe.com").mapError(e => RuntimeException(e.message))
        _      <- ZIO.foreachDiscard(others)(_.scope.close(Exit.unit))
      yield assertTrue(forced.state == CircuitState.Open, copies.size == 3,
        seen.state == CircuitState.Open, seen.forced.contains(CircuitForce.Open))
    },
    test("until every node knows circuits (cluster version 8), forcing answers 409") {
      for
        dir   <- ZIO.attempt(Files.createTempDirectory("zs-circuits-gate"))
        all   <- cluster(dir, old = Set("n3"))
        nodes  = all.map(_._1)
        found <- leaderOf(nodes)
        (_, e) = found
        _     <- ZIO.sleep(2.seconds)
        res   <- e.circuits.force("api.stripe.com", CircuitForce.Open).either
        book  <- e.store.circuits
        _     <- ZIO.foreachDiscard(nodes)(_.scope.close(Exit.unit))
      yield assertTrue(res.left.exists(_.message.contains("upgraded")), book.isEmpty)
    }
  ).provide(Client.default) @@ TestKit.aspects @@ TestAspect.sequential @@
    TestAspect.timeout(180.seconds)
