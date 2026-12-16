// Off-site backups to S3, against an in-process fake S3: SigV4 signing (the AWS example), a
// backup and restore round trip of a data dir with projects, damaged files and manifests
// refused before anything is restored, encrypted backups, retention, a cluster node's
// snapshot backups, the half-written line of the live segment, settings and the API.
package zstrawberries

import java.net.URI
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import java.util.Base64
import scala.jdk.CollectionConverters.*
import zio.*
import zio.http.*
import zio.json.*
import zio.test.*
import zstrawberries.api.OffsiteRoutes
import zstrawberries.backup.*
import zstrawberries.engine.Projects
import zstrawberries.model.*
import zstrawberries.store.*

object OffsiteBackupSpec extends ZIOSpecDefault:
  val tempDir: Task[Path] = ZIO.attempt(Files.createTempDirectory("zs-offsite-test"))

  def settings(port: Int, keep: Int = 24, keepDays: Int = 0): S3Settings =
    S3Settings(
      URI.create(s"http://127.0.0.1:$port"),
      "us-east-1",
      FakeS3.bucket,
      "zs",
      pathStyle = true,
      FakeS3.accessKey,
      FakeS3.secretKey,
      None,
      everyMinutes = 0,
      keep = keep,
      keepDays = keepDays
    )

  def job(n: Int, queue: String = "q"): Job =
    Job(
      s"job-$n",
      queue,
      "noop",
      Map("n" -> n.toString),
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
      n.toLong
    )

  val key = Base64.getEncoder.encodeToString(Array.fill[Byte](32)(9))
  val encrypted = EncryptionKeys.fromEnv(Map(
    "ZSTRAWBERRIES_ENCRYPTION"      -> "on",
    "ZSTRAWBERRIES_ENCRYPTION_KEYS" -> s"k1:$key"
  )).toOption.get

  /** A data dir like a single server's: the default project (10 jobs) and "shop" (3 jobs). */
  def dataDir(cipher: LineCipher = LineCipher.off): Task[Path] =
    for
      dir <- tempDir
      cfg = LogStoreConfig.default(dir.toString).copy(cipher = cipher)
      _ <- ZIO.scoped(LogStore.make(cfg).flatMap(s =>
        ZIO.foreachDiscard(1 to 10)(n => s.save(job(n)))
      ))
      _ <- ZIO.scoped(LogStore.make(cfg.copy(dir = dir.resolve("projects/shop")))
        .flatMap(s => ZIO.foreachDiscard(1 to 3)(n => s.save(job(n, "orders")))))
      saved = Projects.Saved(List(Projects.SavedProject("shop", "Shop", 1L, Nil)))
      _ <- ZIO.attempt(Files.writeString(Projects.fileOf(dir), saved.toJson))
    yield dir

  def offsite(s: S3Settings, dir: Path, source: BackupSource, cipher: LineCipher = LineCipher.off) =
    OffsiteBackups.make(s, source, dir, "acme", "single", "test", "files", cipher.activeKeyId)

  def jobsIn(dir: Path, cipher: LineCipher = LineCipher.off): Task[Int] =
    ZIO.scoped(LogStore.make(LogStoreConfig.default(dir.toString).copy(cipher = cipher))
      .flatMap(_.list(None, None, 1000).map(_.size)))

  def fail(e: String) = RuntimeException(e)

  def spec = suite("off-site backups")(
    test("SigV4 signs the example request of the AWS documentation") {
      val auth = SigV4.authorization(
        "GET",
        "/test.txt",
        Nil,
        Map(
          "host"                 -> "examplebucket.s3.amazonaws.com",
          "range"                -> "bytes=0-9",
          "x-amz-content-sha256" -> SigV4.emptySha256,
          "x-amz-date"           -> "20130524T000000Z"
        ),
        SigV4.emptySha256,
        "20130524T000000Z",
        "us-east-1",
        "AKIAIOSFODNN7EXAMPLE",
        "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
      )
      assertTrue(
        auth.endsWith("Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"),
        auth.contains("SignedHeaders=host;range;x-amz-content-sha256;x-amz-date")
      )
    },
    test("a backup of a data dir with projects restores into a data dir with the same jobs") {
      for
        s3     <- FakeS3.start()
        dir    <- dataDir()
        b      <- offsite(settings(s3.port), dir, BackupSource.DataDir(dir))
        made   <- b.now.mapError(fail)
        status <- b.status
        keys   <- s3.objects.get.map(_.keys.toList)
        target <- tempDir.map(_.resolve("restored"))
        client = S3Client.make(settings(s3.port))
        found <-
          BackupRestore.find(client, settings(s3.port), "acme", "latest", None).mapError(fail)
        report <-
          BackupRestore.restore(client, found, target, LineCipher.off, check = true).mapError(fail)
        main   <- jobsIn(target)
        shop   <- jobsIn(target.resolve("projects/shop"))
        list   <- ZIO.attempt(Files.readString(Projects.fileOf(target)))
        staged <- ZIO.attempt(Files.exists(dir.resolve(BackupSource.stagingDir).resolve(made.id)))
      yield assertTrue(
        made.complete,
        made.files == 3,
        status.backups.map(_.id) == List(made.id),
        status.lastSuccess.isDefined,
        keys.contains(s"zs/acme/single/${made.id}/manifest.json"),
        keys.contains(s"zs/acme/single/${made.id}/files/projects/shop/segment-000001.log"),
        report.jobs == Map("default" -> 10, "shop" -> 3),
        main == 10,
        shop == 3,
        list.contains("shop"),
        !staged // the staging folder is cleaned up
      )
    },
    test("a damaged file is found by its checksum and nothing is restored") {
      for
        s3   <- FakeS3.start()
        dir  <- dataDir()
        b    <- offsite(settings(s3.port), dir, BackupSource.DataDir(dir))
        made <- b.now.mapError(fail)
        fileKey = s"zs/acme/single/${made.id}/files/segment-000001.log"
        _      <- s3.objects.update(m => m.updated(fileKey, m(fileKey).updated(5, 'X'.toByte)))
        target <- tempDir.map(_.resolve("restored"))
        client = S3Client.make(settings(s3.port))
        key    = s"zs/acme/single/${made.id}/manifest.json"
        restore <- BackupRestore.restore(client, key, target, LineCipher.off, check = true).either
        verify  <- BackupRestore.verify(client, key, LineCipher.off).either
        exists  <- ZIO.attempt(Files.exists(target))
        left    <- ZIO.attempt(Files.list(target.getParent).iterator.asScala.toList)
      yield assertTrue(
        restore.left.exists(_.contains("segment-000001.log is damaged")),
        verify.left.exists(_.contains("is damaged")),
        !exists,
        left.isEmpty
      )
    },
    test("a changed manifest file list, or an unsafe path in it, is refused") {
      for
        s3   <- FakeS3.start()
        dir  <- dataDir()
        b    <- offsite(settings(s3.port), dir, BackupSource.DataDir(dir))
        made <- b.now.mapError(fail)
        key    = s"zs/acme/single/${made.id}/manifest.json"
        client = S3Client.make(settings(s3.port))
        m <- BackupRestore.manifest(client, key).mapError(fail)
        bigger = m.copy(files = m.files.map(f => f.copy(size = f.size + 1)))
        _      <- s3.objects.update(_.updated(key, Chunk.fromArray(bigger.toJson.getBytes(UTF_8))))
        listed <- BackupRestore.manifest(client, key).either
        evil   = m.copy(files = List(BackupFile("../outside", 1, "00")))
        evilOk = evil.copy(listSha256 = BackupManifest.listSha256(evil.files))
        _      <- s3.objects.update(_.updated(key, Chunk.fromArray(evilOk.toJson.getBytes(UTF_8))))
        unsafe <- BackupRestore.manifest(client, key).either
      yield assertTrue(
        listed.left.exists(_.contains("does not match its checksum")),
        unsafe.left.exists(_.contains("unsafe path"))
      )
    },
    test("an encrypted data dir gives an encrypted backup; a restore needs the key") {
      for
        s3      <- FakeS3.start()
        dir     <- dataDir(encrypted)
        b       <- offsite(settings(s3.port), dir, BackupSource.DataDir(dir), encrypted)
        made    <- b.now.mapError(fail)
        objects <- s3.objects.get
        files  = objects.filter(_._1.contains("/files/segment-")).values.map(FakeS3.text)
        client = S3Client.make(settings(s3.port))
        key    = s"zs/acme/single/${made.id}/manifest.json"
        m <- BackupRestore.manifest(client, key).mapError(fail)
        noKey <- tempDir.flatMap(d =>
          BackupRestore.restore(client, key, d.resolve("r"), LineCipher.off, true).either
        )
        target <- tempDir.map(_.resolve("restored"))
        _      <- BackupRestore.restore(client, key, target, encrypted, check = true).mapError(fail)
        count  <- jobsIn(target, encrypted)
        unchecked <- tempDir.flatMap(d =>
          BackupRestore.restore(client, key, d.resolve("r"), LineCipher.off, check = false).either
        )
      yield assertTrue(
        files.nonEmpty,
        files.forall(_.linesIterator.forall(_.startsWith("enc1:k1:"))),
        m.encryptionKeyId.contains("k1"),
        noKey.left.exists(_.contains("not configured")),
        count == 10,
        unchecked.isRight
      )
    },
    test("retention keeps the newest backups and drops old and stale incomplete ones") {
      val day = 24L * 3600 * 1000
      def b(id: String, at: Long, complete: Boolean = true) =
        OffsiteBackup(id, "n1", at, 1, 1, complete)
      val all = List(
        b("5", 5 * day),
        b("4", 4 * day),
        b("3", 3 * day, complete = false),
        b("2", 2 * day),
        b("1", day)
      )
      for
        s3  <- FakeS3.start(pageSize = 2) // listings come in pages of 2
        dir <- dataDir()
        off <- offsite(settings(s3.port, keep = 2), dir, BackupSource.DataDir(dir))
        _ <- off.now.mapError(fail) *> ZIO.sleep(1100.millis) *> off.now.mapError(fail) *>
          ZIO.sleep(1100.millis) *> off.now.mapError(fail)
        left <- off.backups.mapError(fail)
      yield assertTrue(
        left.size == 2,
        left.forall(_.complete),
        OffsiteBackups.expired(all, keep = 2, keepDays = 0, now = 6 * day).map(_.id) == List(
          "2",
          "1",
          "3"
        ),
        OffsiteBackups.expired(all, keep = 10, keepDays = 3, now = 6 * day).map(_.id) == List(
          "2",
          "1",
          "3"
        ),
        // The newest complete backup is never deleted, however old.
        OffsiteBackups.expired(all, keep = 10, keepDays = 1, now = 60 * day).map(_.id).contains(
          "5"
        ) == false
      )
    } @@ TestAspect.withLiveClock,
    test("a cluster node backs up every project's state; it restores as a single-server data dir") {
      val default = (1 to 4).map(job(_)).foldLeft(MemoryState.empty(100))(_.saveJob(_))
      val shop    = (1 to 2).map(job(_, "orders")).foldLeft(MemoryState.empty(100))(_.saveJob(_))
      val saved =
        Projects.Saved(List(Projects.SavedProject("shop", "Shop", 1L, Nil)), clusterVersion = 7)
      for
        s3  <- FakeS3.start()
        dir <- tempDir
        source = BackupSource.States(
          ZIO.succeed(List("default" -> default, "shop" -> shop)),
          ZIO.succeed(saved),
          encrypted
        )
        b <- OffsiteBackups.make(
          settings(s3.port),
          source,
          dir,
          "acme",
          "n2",
          "test",
          "states",
          Some("k1")
        )
        made <- b.now.mapError(fail)
        client = S3Client.make(settings(s3.port))
        key <-
          BackupRestore.find(client, settings(s3.port), "acme", made.id, Some("n2")).mapError(fail)
        target <- tempDir.map(_.resolve("restored"))
        report <- BackupRestore.restore(client, key, target, encrypted, check = true).mapError(fail)
        list   <- ZIO.attempt(Files.readString(Projects.fileOf(target)).fromJson[Projects.Saved])
      yield assertTrue(
        report.manifest.mode == "states",
        report.jobs == Map("default" -> 4, "shop" -> 2),
        list.exists(_.clusterVersion == 0)
      )
    },
    test("the segment being written is copied up to its last full line") {
      for
        dir <- dataDir()
        seg = dir.resolve("segment-000001.log")
        _ <- ZIO.attempt(Files.writeString(
          seg,
          """{"JobSaved":{"job":{"id":"half""",
          java.nio.file.StandardOpenOption.APPEND
        ))
        into <- tempDir
        _    <- BackupSource.DataDir(dir).stage(into)
        text <- ZIO.attempt(Files.readString(into.resolve("segment-000001.log")))
        names <- ZIO.attempt(Files.walk(into).iterator.asScala.toList.filter(Files.isRegularFile(_))
          .map(into.relativize(_).toString).sorted)
      yield assertTrue(
        text.endsWith("\n"),
        !text.contains("half"),
        names == List("projects.json", "projects/shop/segment-000001.log", "segment-000001.log")
      )
    },
    test(
      "settings: off without a bucket, credentials required, path style by endpoint, " +
        "no secret shown"
    ) {
      val base = Map(
        "ZSTRAWBERRIES_BACKUP_S3_BUCKET" -> "b",
        "AWS_ACCESS_KEY_ID"              -> "AK",
        "AWS_SECRET_ACCESS_KEY"          -> "very-secret"
      )
      val aws = S3Settings.fromEnv(base).toOption.flatten
      val minio =
        S3Settings.fromEnv(base + ("ZSTRAWBERRIES_BACKUP_S3_ENDPOINT" -> "http://minio:9000"))
          .toOption.flatten
      assertTrue(
        S3Settings.fromEnv(Map.empty) == Right(None),
        S3Settings.fromEnv(base - "AWS_SECRET_ACCESS_KEY").isLeft,
        S3Settings.fromEnv(base + ("ZSTRAWBERRIES_BACKUP_KEEP" -> "0")).isLeft,
        aws.exists(s =>
          !s.pathStyle && s.endpoint.getHost == "s3.us-east-1.amazonaws.com" && s.everyMinutes == 60
        ),
        minio.exists(_.pathStyle),
        !aws.get.toString.contains("very-secret"),
        !aws.get.target.contains("AK")
      )
    },
    test("GET and POST /backups: 409 when not configured, a backup when it is") {
      def call(routes: Routes[Any, Response], method: Method) =
        ZIO.scoped(routes.runZIO(Request(
          method = method,
          url = URL.decode("/backups").toOption.get
        )))
      for
        off    <- call(OffsiteRoutes.routes(None), Method.POST)
        offGet <- call(OffsiteRoutes.routes(None), Method.GET).flatMap(_.body.asString)
        s3     <- FakeS3.start()
        dir    <- dataDir()
        b      <- offsite(settings(s3.port), dir, BackupSource.DataDir(dir))
        made   <- call(OffsiteRoutes.routes(Some(b)), Method.POST)
        body   <- made.body.asString
        listed <- call(OffsiteRoutes.routes(Some(b)), Method.GET).flatMap(_.body.asString)
        down   <- offsite(settings(1), dir, BackupSource.DataDir(dir)) // nothing listens on port 1
        broken <- call(OffsiteRoutes.routes(Some(down)), Method.POST)
      yield assertTrue(
        off.status == Status.Conflict,
        offGet.fromJson[OffsiteStatus].exists(!_.enabled),
        made.status == Status.Ok,
        body.fromJson[OffsiteBackup].exists(_.complete),
        listed.fromJson[OffsiteStatus].exists(s => s.enabled && s.backups.size == 1),
        broken.status == Status.BadGateway
      )
    }
  ) @@ TestKit.aspects @@ TestAspect.sequential
