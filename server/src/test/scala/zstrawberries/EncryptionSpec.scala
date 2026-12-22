// Encryption at rest: lines round trip, keys rotate (old lines stay readable), an existing
// plain data dir can be switched on (and off), wrong or missing keys stop the start with a
// clear message, compaction snapshots and cluster batches are encrypted, and the payload
// never appears on disk in clear text.
package zstrawberries

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import java.util.Base64
import scala.jdk.CollectionConverters.*
import zio.*
import zio.json.*
import zio.test.*
import zstrawberries.cluster.{JobStateMachine, Protocol}
import zstrawberries.model.*
import zstrawberries.store.*

object EncryptionSpec extends ZIOSpecDefault:
  private def key(seed: Int): String =
    Base64.getEncoder.encodeToString(Array.fill[Byte](32)(seed.toByte))
  private val k1 = key(1)
  private val k2 = key(2)

  def cipher(env: (String, String)*): LineCipher =
    EncryptionKeys.fromEnv(env.toMap).fold(e => throw RuntimeException(e), identity)

  val on1 = cipher("ZSTRAWBERRIES_ENCRYPTION" -> "on", "ZSTRAWBERRIES_ENCRYPTION_KEYS" -> s"k1:$k1")
  val on2 =
    cipher("ZSTRAWBERRIES_ENCRYPTION" -> "on", "ZSTRAWBERRIES_ENCRYPTION_KEYS" -> s"k2:$k2,k1:$k1")
  val only2 =
    cipher("ZSTRAWBERRIES_ENCRYPTION" -> "on", "ZSTRAWBERRIES_ENCRYPTION_KEYS" -> s"k2:$k2")
  val wrong1 =
    cipher("ZSTRAWBERRIES_ENCRYPTION" -> "on", "ZSTRAWBERRIES_ENCRYPTION_KEYS" -> s"k1:$k2")
  val readOff =
    cipher("ZSTRAWBERRIES_ENCRYPTION" -> "off", "ZSTRAWBERRIES_ENCRYPTION_KEYS" -> s"k1:$k1")

  val secret = "card-4242-4242-4242-4242"

  def job(n: Int): Job =
    Job(
      s"job-$n",
      "q",
      "noop",
      Map("card" -> s"$secret-$n"),
      None,
      JobStatus.Enqueued,
      0,
      0,
      None,
      None,
      None,
      None,
      None,
      n.toLong,
      n.toLong,
      checkpoints = Map("step:charge" -> s"\"ch_$n\"")
    )

  val tempDir: Task[Path] = ZIO.attempt(Files.createTempDirectory("zs-encryption-test"))

  def config(dir: Path, c: LineCipher) = LogStoreConfig.default(dir.toString).copy(cipher = c)

  def write(dir: Path, c: LineCipher, range: Range): Task[Unit] =
    ZIO.scoped(LogStore.make(config(dir, c)).flatMap(s =>
      ZIO.foreachDiscard(range)(n => s.save(job(n)))
    ))

  def read(dir: Path, c: LineCipher): Task[List[Job]] =
    ZIO.scoped(LogStore.make(config(dir, c)).flatMap(_.list(None, None, 10000)))

  def lines(dir: Path): Task[List[String]] =
    ZIO.attempt(
      Files.list(dir).iterator.asScala.toList.filter(Files.isRegularFile(_)).sortBy(_.toString)
        .flatMap(p => Files.readAllLines(p, UTF_8).asScala)
    )

  def spec = suite("encryption at rest")(
    suite("lines")(
      test("a line round trips, plain lines pass, each line gets its own IV") {
        val a = on1.seal("""{"x":1}""")
        val b = on1.seal("""{"x":1}""")
        assertTrue(
          a.startsWith("enc1:k1:"),
          a != b,
          on1.open(a) == Right("""{"x":1}"""),
          on1.open("""{"plain":true}""") == Right("""{"plain":true}"""),
          LineCipher.off.open("""{"plain":true}""") == Right("""{"plain":true}""")
        )
      },
      test("unknown key id, wrong key, a changed byte and a swapped key id are errors") {
        val line  = on1.seal("hello")
        val body  = line.drop("enc1:k1:".length)
        val bytes = Base64.getDecoder.decode(body)
        bytes(20) = (bytes(20) ^ 1).toByte
        val tampered = "enc1:k1:" + Base64.getEncoder.encodeToString(bytes)
        // Same ciphertext under another configured id: the id is bound into the tag.
        val swapped = "enc1:k2:" + body
        val both    = cipher("ZSTRAWBERRIES_ENCRYPTION_KEYS" -> s"k1:$k1,k2:$k1")
        assertTrue(
          only2.open(line) == Left(OpenError.UnknownKey("k1")),
          LineCipher.off.open(line) == Left(OpenError.UnknownKey("k1")),
          wrong1.open(line) == Left(OpenError.Damaged("k1")),
          on1.open(tampered) == Left(OpenError.Damaged("k1")),
          both.open(swapped) == Left(OpenError.Damaged("k2")),
          on1.open("enc1:k") == Left(OpenError.Damaged("k")) // cut off inside the id
        )
      }
    ),
    suite("keys from the environment")(
      test("bad settings are refused with messages that never contain a key") {
        val short = Base64.getEncoder.encodeToString(Array.fill[Byte](16)(7))
        val errs = List(
          EncryptionKeys.fromEnv(Map("ZSTRAWBERRIES_ENCRYPTION" -> "on")),
          EncryptionKeys.fromEnv(Map("ZSTRAWBERRIES_ENCRYPTION_KEYS" -> s"k1:$short")),
          EncryptionKeys.fromEnv(Map("ZSTRAWBERRIES_ENCRYPTION_KEYS" -> "k1:not base64!")),
          EncryptionKeys.fromEnv(Map("ZSTRAWBERRIES_ENCRYPTION_KEYS" -> s"k1:$k1,k1:$k2")),
          EncryptionKeys.fromEnv(Map(
            "ZSTRAWBERRIES_ENCRYPTION_KEYS"   -> s"k1:$k1",
            "ZSTRAWBERRIES_ENCRYPTION_KEY_ID" -> "k9"
          )),
          EncryptionKeys.fromEnv(Map("ZSTRAWBERRIES_ENCRYPTION" -> "maybe"))
        ).map(_.left.toOption)
        assertTrue(
          errs.forall(_.isDefined),
          errs.flatten.forall(e => !e.contains(k1) && !e.contains(short)),
          errs(1).exists(_.contains("32"))
        )
      },
      test("keys from a file and a command; the first is active unless one is named") {
        for
          dir <- tempDir
          file = dir.resolve("keys")
          _ <- ZIO.attempt(Files.writeString(file, s"# rotated in December\nk2:$k2\nk1:$k1\n"))
          viaF = cipher(
            "ZSTRAWBERRIES_ENCRYPTION"           -> "on",
            "ZSTRAWBERRIES_ENCRYPTION_KEYS_FILE" -> file.toString
          )
          viaC = cipher(
            "ZSTRAWBERRIES_ENCRYPTION"              -> "on",
            "ZSTRAWBERRIES_ENCRYPTION_KEYS_COMMAND" -> s"cat $file",
            "ZSTRAWBERRIES_ENCRYPTION_KEY_ID"       -> "k1"
          )
        yield assertTrue(
          viaF.activeKeyId.contains("k2"),
          viaC.activeKeyId.contains("k1"),
          viaF.open(viaC.seal("x")) == Right("x"),
          !LineCipher.off.writes,
          LineCipher.off.activeKeyId.isEmpty
        )
      }
    ),
    suite("log store")(
      test("payloads and saved steps are never on disk in clear text; a restart reads them") {
        for
          dir  <- tempDir
          _    <- write(dir, on1, 1 to 50)
          text <- lines(dir)
          back <- read(dir, on1)
        yield assertTrue(
          text.nonEmpty,
          text.forall(_.startsWith("enc1:k1:")),
          !text.exists(_.contains(secret)),
          !text.exists(_.contains("ch_")),
          back.size == 50,
          back.find(_.id == "job-7").exists(_.payload("card") == s"$secret-7"),
          back.find(_.id == "job-7").exists(_.checkpoints("step:charge") == "\"ch_7\"")
        )
      },
      test("turning it on for an existing plain data dir: old lines stay, new ones are encrypted") {
        for
          dir  <- tempDir
          _    <- write(dir, LineCipher.off, 1 to 10)
          _    <- write(dir, on1, 11 to 20)
          text <- lines(dir)
          back <- read(dir, on1)
        yield assertTrue(
          text.count(_.startsWith("{")) == 10,
          text.count(_.startsWith("enc1:")) == 10,
          back.size == 20
        )
      },
      test("key rotation: new writes use the new key, old lines stay readable with the old key") {
        for
          dir   <- tempDir
          _     <- write(dir, on1, 1 to 10)
          _     <- write(dir, on2, 11 to 20)
          text  <- lines(dir)
          back  <- read(dir, on2)
          noOld <- read(dir, only2).either
        yield assertTrue(
          text.count(_.startsWith("enc1:k1:")) == 10,
          text.count(_.startsWith("enc1:k2:")) == 10,
          back.size == 20,
          noOld.left.exists(_.getMessage.contains("key 'k1', which is not configured"))
        )
      },
      test("turning it off with the keys kept: old lines readable, new ones plain") {
        for
          dir  <- tempDir
          _    <- write(dir, on1, 1 to 5)
          _    <- write(dir, readOff, 6 to 10)
          text <- lines(dir)
          back <- read(dir, readOff)
        yield assertTrue(text.count(_.startsWith("{")) == 5, back.size == 10)
      },
      test("a wrong key or no key stops the start; nothing is skipped silently") {
        for
          dir   <- tempDir
          _     <- write(dir, on1, 1 to 5)
          wrong <- read(dir, wrong1).either
          none  <- read(dir, LineCipher.off).either
        yield assertTrue(
          wrong.left.exists(_.getMessage.contains("could not be decrypted")),
          none.left.exists(_.getMessage.contains("not configured"))
        )
      },
      test("a wrong key is noticed even when a segment has only one cut-off line") {
        for
          dir <- tempDir
          _ <-
            ZIO.attempt(Files.writeString(dir.resolve("segment-000001.log"), on1.seal("{}") + "\n"))
          wrong <- read(dir, wrong1).either
        yield assertTrue(wrong.left.exists(_.getMessage.contains("could not be decrypted")))
      },
      test("a half-written encrypted last line (a crash) is skipped like a plain one") {
        for
          dir <- tempDir
          _   <- write(dir, on1, 1 to 5)
          seg  = dir.resolve("segment-000001.log")
          half = on1.seal(job(6).toJson).take(40)
          _    <- ZIO.attempt(Files.writeString(seg, half, java.nio.file.StandardOpenOption.APPEND))
          back <- read(dir, on1)
        yield assertTrue(back.size == 5)
      },
      test("compaction snapshots are encrypted too") {
        for
          dir <- tempDir
          small = config(dir, on1).copy(segmentBytes = 4000, compactAfter = 2)
          _ <- ZIO.scoped(LogStore.make(small).flatMap(s =>
            ZIO.foreachDiscard(1 to 200)(n => s.save(job(n)))
          ))
          snaps <- ZIO.attempt(
            Files.list(dir).iterator.asScala.toList.filter(_.toString.endsWith(".jsonl"))
          )
          text <- ZIO.attempt(snaps.flatMap(p => Files.readAllLines(p, UTF_8).asScala))
          back <- ZIO.scoped(LogStore.make(small).flatMap(_.list(None, None, 1000)))
        yield assertTrue(
          snaps.nonEmpty,
          text.nonEmpty,
          text.forall(_.startsWith("enc1:k1:")),
          back.size == 200
        )
      }
    ),
    suite("cluster")(
      test("batches are encrypted only once the cluster version has reached 7") {
        var version = 6
        val machine = JobStateMachine(100, on1, () => version)
        val entries = List(LogEntry.JobSaved(job(1)))
        val before  = machine.encode(entries)
        version = Protocol.encryption
        val after    = machine.encode(entries)
        val plainOff = JobStateMachine(100).encode(entries)
        assertTrue(
          Protocol.version >= Protocol.encryption,
          before.startsWith("["),
          after.startsWith("enc1:k1:"),
          plainOff.startsWith("["),
          on1.open(after).map(JobStateMachine.decode).map(_._1) == Right(entries)
        )
      }
    )
  ) @@ TestAspect.withLiveClock @@ TestAspect.withLiveRandom @@ TestAspect.silentLogging @@
    TestAspect.timeout(60.seconds) @@ TestAspect.sequential
