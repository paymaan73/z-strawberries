// Encryption at rest in cluster mode: once every node runs protocol version 7, Raft batches
// and snapshots are encrypted (no payload in clear text in any node's Raft files) and every
// node still applies them; while an older node is in the cluster, nothing is encrypted.
package zstrawberries

import java.nio.charset.StandardCharsets.ISO_8859_1
import java.nio.file.{Files, Path}
import java.util.Base64
import scala.jdk.CollectionConverters.*
import zio.*
import zio.test.*
import zstrawberries.ClusterSpec.*
import zstrawberries.model.*
import zstrawberries.store.EncryptionKeys

object ClusterEncryptionSpec extends ZIOSpecDefault:
  val cipher = EncryptionKeys.fromEnv(Map(
    "ZSTRAWBERRIES_ENCRYPTION" -> "on",
    "ZSTRAWBERRIES_ENCRYPTION_KEYS" ->
      s"k1:${Base64.getEncoder.encodeToString(Array.fill[Byte](32)(3))}"
  ))
    .toOption.get

  val secret = "iban-DE89370400440532013000"

  // Everything every node wrote under its Raft folder, as text.
  def raftText(dir: Path): Task[String] =
    ZIO.attempt(Files.walk(dir).iterator.asScala.toList.filter(Files.isRegularFile(_))
      .map(p => String(Files.readAllBytes(p), ISO_8859_1)).mkString("\n"))

  def run(dir: Path, old: Set[String]): Task[(String, List[TestNode], String)] =
    for
      started <- cluster(dir, old, cipher)
      (_, nodes) = started
      _       <- ZIO.when(old.isEmpty)(gateOpen(nodes))
      leading <- leaderOf(nodes)
      (_, engine) = leading
      job  <- TestKit.enqueue(engine, TestKit.request("q", "noop", "account" -> secret))
      _    <- replicated(nodes, job.id, JobStatus.Succeeded)
      text <- raftText(dir)
    yield (text, nodes, job.id)

  def spec = suite("cluster encryption")(
    test("with every node on version 7, Raft logs and snapshots hold no payload in clear text") {
      for
        dir <- ZIO.attempt(Files.createTempDirectory("zs-cluster-enc"))
        ran <- run(dir, Set.empty)
        (text, nodes, id) = ran
        node              = nodes.head
        _    <- ZIO.attempt(node.raft.machine.takeSnapshot())
        snap <- raftText(dir)
        _    <- ZIO.attempt(node.raft.machine.reinitialize())
        after = node.raft.machine.current.jobs.get(id).map(_.payload("account"))
        _ <- ZIO.foreachDiscard(nodes)(_.scope.close(Exit.unit))
      yield assertTrue(
        !text.contains(secret),
        text.contains("enc1:k1:"),
        !snap.contains(secret),
        after.contains(secret)
      )
    },
    test("while an older node is in the cluster, batches stay plain (it could not read them)") {
      for
        dir <- ZIO.attempt(Files.createTempDirectory("zs-cluster-enc-old"))
        ran <- run(dir, Set("n3"))
        (text, nodes, _) = ran
        _ <- ZIO.foreachDiscard(nodes)(_.scope.close(Exit.unit))
      yield assertTrue(
        text.contains(secret),
        nodes.forall(_.server.registry.current.clusterVersion < 7)
      )
    }
  ) @@ TestKit.aspects @@ TestAspect.sequential @@ TestAspect.timeout(120.seconds)
