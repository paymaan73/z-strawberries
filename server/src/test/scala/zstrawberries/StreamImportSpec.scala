// stream_import against a real HTTP app on a random port: chunks and their bodies (quoted CSV
// fields, JSON Lines), signing, resume after a failed chunk, rejected rows (the app's and
// malformed ones) and their CSV, Stop with undo newest first, uploads (stored on disk, the
// size limit, list and delete) and the source errors.
package zstrawberries

import java.nio.file.{Files, Path}
import zio.*
import zio.http.*
import zio.json.*
import zio.json.ast.Json
import zio.stream.ZStream
import zio.test.*
import zstrawberries.TestKit.*
import zstrawberries.api.FileRoutes
import zstrawberries.engine.*
import zstrawberries.examples.StreamImport
import zstrawberries.model.*
import zstrawberries.store.InMemoryStore

object StreamImportSpec extends ZIOSpecDefault:
  /** One request the app received. */
  final case class Seen(path: String, headers: Map[String, String], body: Json.Obj, raw: String):
    def field(name: String): Option[Json] = body.fields.toMap.get(name)
    def num(name: String): Long = field(name).collect { case Json.Num(n) => n.longValue }.getOrElse(-1L)
    def rows: List[Map[String, Json]] =
      field("rows").collect { case Json.Arr(items) => items.toList.collect { case Json.Obj(f) => f.toMap } }
        .getOrElse(Nil)

  /** How the app answers a chunk: by chunk number, a status and body, or a wait. */
  final case class Plan(fail: Set[Long] = Set.empty, reject: Map[Long, String] = Map.empty,
      slow: Set[Long] = Set.empty)

  def app(seen: Ref[Vector[Seen]], plan: Ref[Plan], source: Ref[String]): Routes[Any, Response] =
    def keep(req: Request): UIO[Seen] =
      req.body.asString.orDie.flatMap { b =>
        val s = Seen(req.path.encode,
          req.headers.toList.map(h => h.headerName.toLowerCase -> h.renderedValue).toMap,
          b.fromJson[Json.Obj].getOrElse(Json.Obj()), b)
        seen.update(_ :+ s).as(s)
      }
    Routes(
      Method.POST / "chunks" -> handler((req: Request) =>
        for
          s <- keep(req)
          n  = s.num("chunk")
          p <- plan.get
          _ <- ZIO.when(p.slow(n))(ZIO.never)
          failure = Response.json("""{"error_class":"ImportError","error":"database busy"}""")
                      .status(Status.InternalServerError)
          r <- if p.fail(n) then plan.update(x => x.copy(fail = x.fail - n)).as(failure)
               else ZIO.succeed(Response.json(p.reject.getOrElse(n, "{}")))
        yield r),
      Method.POST / "undo" -> handler((req: Request) => keep(req).as(Response.ok)),
      Method.GET / "source" -> handler(source.get.map(t => Response.text(t))),
      Method.GET / "missing" -> handler(Response.status(Status.NotFound))
    )

  final case class World(engine: Engine, port: Int, seen: Ref[Vector[Seen]], plan: Ref[Plan],
      source: Ref[String], uploads: Uploads):
    def url(path: String): String = s"http://127.0.0.1:$port/$path"
    def chunks: UIO[Vector[Seen]] = seen.get.map(_.filter(_.path == "/chunks"))
    def undos: UIO[Vector[Seen]] = seen.get.map(_.filter(_.path == "/undo"))
    def upload(text: String): Task[String] =
      uploads.save("default", "users.csv", ZStream.fromChunk(Chunk.fromArray(text.getBytes("UTF-8"))))
        .mapError(p => RuntimeException(p.toString)).map(_.id)

  def tempDir: ZIO[Scope, Throwable, Path] =
    ZIO.acquireRelease(ZIO.attempt(Files.createTempDirectory("zs-files")))(dir =>
      ZIO.attempt {
        val all = Files.walk(dir)
        try all.sorted(java.util.Comparator.reverseOrder()).forEach(p => Files.deleteIfExists(p))
        finally all.close()
      }.ignore)

  def world(queue: QueueConfig = QueueConfig("imports", maxAttempts = 1), maxBytes: Long = 1L << 30,
      node: String = Tools.singleNode): ZIO[Scope & Client & Server, Throwable, World] =
    for
      seen    <- Ref.make(Vector.empty[Seen])
      plan    <- Ref.make(Plan())
      source  <- Ref.make("")
      port    <- Server.install(app(seen, plan, source))
      client  <- ZIO.service[Client]
      db      <- AppDb.make(s"stream-${java.util.UUID.randomUUID}")
      store   <- InMemoryStore.make()
      dir     <- tempDir
      uploads  = Uploads(dir, maxBytes, 7)
      tools    = Tools(ZioHttpCalls(client), db, "http://fake", uploads = uploads, node = node)
      e       <- Engine.make(Setup(List(queue), List(StreamImport.handler), Nil))
                   .provideSome[Scope](ZLayer.succeed(store: zstrawberries.store.JobStore),
                     ZLayer.succeed(tools))
    yield World(e, port, seen, plan, source, uploads)

  def start(w: World, source: String, extra: (String, String)*): Task[Job] =
    enqueue(w.engine, request("imports", "stream_import",
      (List("source" -> source, "url" -> w.url("chunks")) ++ extra)*))

  /** A CSV of `n` users; row 2 has a comma and a line break inside quotes. */
  def users(n: Int): String =
    val rows = (1 to n).map {
      case 2 => "2,\"Doe, Jane\",\"line one\nline \"\"two\"\"\""
      case i => s"$i,user$i,note$i"
    }
    ("id,name,note" +: rows).mkString("", "\n", "\n")

  def spec = suite("stream_import")(
    test("1234 rows in chunks of 500: three signed calls, quoted fields read right") {
      for
        w      <- world()
        _      <- w.engine.webhooks.add(NewWebhookSecret(Some("stream-secret-0123456789")))
                    .mapError(e => RuntimeException(e.message))
        id     <- w.upload(users(1234))
        job    <- start(w, s"upload:$id", "chunk_rows" -> "500", "list" -> "march")
        done   <- waitForStatus(w.engine, job.id, JobStatus.Succeeded)
        calls  <- w.chunks
        first   = calls.head
        two     = first.rows(1)
        now    <- Clock.currentTime(java.util.concurrent.TimeUnit.SECONDS)
        lines  <- w.engine.store.timeline(job.id)
      yield assertTrue(
        calls.map(_.num("chunk")) == Vector(1L, 2L, 3L),
        calls.map(_.num("first_row")) == Vector(1L, 501L, 1001L),
        calls.map(_.rows.size) == Vector(500, 500, 234),
        first.field("chunk_key").contains(Json.Str(s"${job.id}:chunk:1")),
        first.field("columns").contains(Json.Arr(Json.Str("id"), Json.Str("name"), Json.Str("note"))),
        first.field("list").contains(Json.Str("march")),
        first.field("job_id").contains(Json.Str(job.id)),
        first.field("url").isEmpty, first.field("source").isEmpty,
        two("name") == Json.Str("Doe, Jane"),
        two("note") == Json.Str("line one\nline \"two\""),
        calls(2).rows.last("id") == Json.Str("1234"),
        calls.forall(c => c.headers.contains("x-zs-signature") && c.headers.contains("x-zs-timestamp")),
        WebhookSigning.verify(first.headers("x-zs-signature"), List("stream-secret-0123456789"),
          first.headers("x-zs-timestamp").toLong, first.raw, now),
        done.progress == 100,
        done.checkpoints.get("rows_done").contains("1234"),
        done.checkpoints.get("chunks_done").contains("3"),
        done.checkpoints.get("rows_rejected").contains("0"),
        lines.exists(_.message == "imported 1234 rows in 3 chunks, 0 rejected"))
    },
    test("JSON Lines from a URL; columns from the rows; values kept as JSON") {
      for
        w     <- world()
        _     <- w.source.set("{\"id\":1,\"tags\":[\"a\"]}\n\n{\"id\":2,\"email\":\"b@c.d\"}\n")
        job   <- start(w, w.url("source"), "format" -> "jsonl")
        done  <- waitForStatus(w.engine, job.id, JobStatus.Succeeded)
        calls <- w.chunks
      yield assertTrue(calls.size == 1, calls.head.rows.size == 2,
        calls.head.rows.head("id") == Json.Num(1),
        calls.head.rows.head("tags") == Json.Arr(Json.Str("a")),
        calls.head.field("columns").contains(Json.Arr(Json.Str("id"), Json.Str("tags"), Json.Str("email"))),
        calls.head.field("row_numbers").contains(Json.Arr(Json.Num(1), Json.Num(2))),
        done.checkpoints.get("rows_done").contains("2"))
    },
    test("a failed chunk: the retry sends that chunk and the next only") {
      for
        w     <- world(QueueConfig("imports", maxAttempts = 2, backoffMillis = 10))
        _     <- w.plan.set(Plan(fail = Set(2L)))
        id    <- w.upload(users(1234))
        job   <- start(w, s"upload:$id", "chunk_rows" -> "500")
        done  <- waitForStatus(w.engine, job.id, JobStatus.Succeeded)
        calls <- w.chunks
        tries <- w.engine.store.failures(job.id)
        lines <- w.engine.store.timeline(job.id)
      yield assertTrue(calls.map(_.num("chunk")) == Vector(1L, 2L, 2L, 3L),
        calls.map(_.num("attempt")) == Vector(1L, 1L, 2L, 2L),
        done.attempts == 2, tries.size == 1,
        done.checkpoints.get("rows_done").contains("1234"),
        done.checkpoints.get("chunks_done").contains("3"),
        lines.exists(_.message.contains("resuming after 500 rows")))
    },
    test("rejected rows: the app's and malformed ones, counted, kept and given as CSV") {
      val text = "id,name\n1,a\n2,b\n3,c,extra\n4,d\n5,\"never closed\n"
      for
        w     <- world()
        _     <- w.plan.set(Plan(reject = Map(1L ->
                   """{"rejected":[{"row":2,"error":"name, too short"},{"row":99,"error":"x"}]}""")))
        id    <- w.upload(text)
        job   <- start(w, s"upload:$id")
        done  <- waitForStatus(w.engine, job.id, JobStatus.Succeeded)
        calls <- w.chunks
        res   <- FileRoutes.rejects(w.engine).runZIO(Request.get(URL.root / "jobs" / job.id / "rejects"))
        csv   <- res.body.asString
        none  <- ZIO.scoped(FileRoutes.rejects(w.engine).runZIO(
                   Request.get(URL.root / "jobs" / "nope" / "rejects")))
        kept   = StreamImports.rejected(done.checkpoints)
      yield assertTrue(
        calls.head.rows.map(_("id")) == List(Json.Str("1"), Json.Str("2"), Json.Str("4")),
        calls.head.field("row_numbers").contains(Json.Arr(Json.Num(1), Json.Num(2), Json.Num(4))),
        done.checkpoints.get("rows_done").contains("5"),
        done.checkpoints.get("rows_rejected").contains("3"),
        kept.map(_.row) == List(2L, 3L, 5L),
        kept.head == RejectedRow(2, "name, too short", "2,b"),
        kept(1).error == "expected 2 fields, found 3",
        kept(2).error.contains("not closed"),
        res.status == Status.Ok,
        res.header(Header.ContentType).exists(_.mediaType == MediaType.text.csv),
        csv.startsWith("row,error,data\r\n2,\"name, too short\",\"2,b\"\r\n"),
        none.status == Status.NotFound,
        done.status == JobStatus.Succeeded)
    },
    test("Stop mid-file: every chunk sent goes to undo_url, newest first") {
      for
        w     <- world()
        _     <- w.plan.set(Plan(slow = Set(3L)))
        id    <- w.upload(users(30))
        job   <- start(w, s"upload:$id", "chunk_rows" -> "10", "undo_url" -> w.url("undo"))
        _     <- w.chunks.repeatUntil(_.size == 3).timeoutFail(RuntimeException("no 3rd chunk"))(10.seconds)
        _     <- w.engine.jobs.stop(job.id).mapError(e => RuntimeException(e.message))
        done  <- waitForStatus(w.engine, job.id, JobStatus.Stopped)
        undos <- w.undos
        lines <- w.engine.store.timeline(job.id)
      yield assertTrue(undos.map(_.num("chunk")) == Vector(2L, 1L),
        undos.map(_.num("first_row")) == Vector(11L, 1L),
        undos.forall(_.headers.contains("x-zs-timestamp")),
        !done.checkpoints.contains("rows_done"),
        lines.exists(_.message.contains("reverting 2 side effects")))
    },
    test("a missing upload fails at once with source_missing; a cluster node says to use a URL") {
      for
        w     <- world(QueueConfig("imports", maxAttempts = 3, backoffMillis = 10))
        job   <- start(w, "upload:0b8f3c52-6a1e-4c1f-9d0e-2f7a1c9e4b11")
        done  <- waitForStatus(w.engine, job.id, JobStatus.Failed)
        c     <- world(node = "node-2")
        other <- start(c, "upload:0b8f3c52-6a1e-4c1f-9d0e-2f7a1c9e4b11")
        there <- waitForStatus(c.engine, other.id, JobStatus.Failed)
        bad   <- start(w, "ftp://x/y.csv")
        badD  <- waitForStatus(w.engine, bad.id, JobStatus.Failed)
      yield assertTrue(done.attempts == 1, done.errorCode.contains("source_missing"),
        there.error.exists(_.contains("use a URL")), badD.errorCode.contains("bad_payload"),
        badD.attempts == 1)
    },
    test("an HTTP source that answers 404 fails the attempt with source_unreadable") {
      for
        w    <- world(QueueConfig("imports", maxAttempts = 2, backoffMillis = 10))
        job  <- start(w, w.url("missing"))
        done <- waitForStatus(w.engine, job.id, JobStatus.Failed)
      yield assertTrue(done.attempts == 2, done.errorCode.contains("source_unreadable"),
        done.error.exists(_.contains("404")))
    },
    test("uploads: streamed to disk with size and sha256; list, delete; 413 over the limit") {
      for
        w       <- world(maxBytes = 1000)
        routes   = FileRoutes.routes(w.uploads, "default")
        body     = ZStream.fromIterable("a,b\n1,2\n".getBytes("UTF-8")).rechunk(3)
        sent    <- routes.runZIO(Request.post(URL.root / "files", Body.fromStreamChunked(body))
                     .addQueryParam("name", "../../etc/users.csv"))
        info    <- sent.body.asString.flatMap(t => ZIO.fromEither(t.fromJson[UploadedFile])
                     .mapError(RuntimeException(_)))
        onDisk  <- ZIO.attempt(Files.readString(w.uploads.dir.resolve(info.id)))
        listed  <- routes.runZIO(Request.get(URL.root / "files")).flatMap(_.body.asString)
        other   <- FileRoutes.routes(w.uploads, "shop").runZIO(Request.get(URL.root / "files"))
                     .flatMap(_.body.asString)
        big     <- routes.runZIO(Request.post(URL.root / "files",
                     Body.fromStreamChunked(ZStream.fromIterable(Array.fill(5000)(1.toByte)).rechunk(100))))
        left    <- ZIO.attempt(Files.list(w.uploads.dir).toArray.length)
        gone    <- routes.runZIO(Request.delete(URL.root / "files" / info.id))
        again   <- routes.runZIO(Request.delete(URL.root / "files" / info.id))
        found   <- w.uploads.find("default", info.id)
      yield assertTrue(sent.status == Status.Created, info.name == "users.csv", info.bytes == 8L,
        info.sha256 == java.security.MessageDigest.getInstance("SHA-256")
          .digest("a,b\n1,2\n".getBytes("UTF-8")).map(b => f"${b & 0xff}%02x").mkString,
        onDisk == "a,b\n1,2\n", listed.contains(info.id), other == "[]",
        big.status == Status.RequestEntityTooLarge, left == 2,
        gone.status == Status.Ok, again.status == Status.NotFound, found.isEmpty,
        zstrawberries.security.Permissions.uncovered(routes, projectRoutes = true).isEmpty,
        zstrawberries.security.Permissions.uncovered(FileRoutes.rejects(w.engine), projectRoutes = true)
          .isEmpty)
    },
    test("bodies of other routes are read whole up to the limit; uploads stream past it") {
      val echo = Routes(
        Method.POST / "jobs" -> handler((req: Request) => req.body.asString.orDie.map(t => Response.text(t))),
        Method.POST / "files" -> handler((req: Request) =>
          req.body.asStream.runCount.orDie.map(n => Response.text(n.toString))))
      val limited = FileRoutes.limitBodies(100)(echo)
      for
        small <- limited.runZIO(Request.post(URL.root / "jobs", Body.fromString("hello")))
        text  <- small.body.asString
        large <- limited.runZIO(Request.post(URL.root / "jobs",
                   Body.fromStreamChunked(ZStream.fromIterable(Array.fill(500)(1.toByte)).rechunk(10))))
        file  <- limited.runZIO(Request.post(URL.root / "files",
                   Body.fromStreamChunked(ZStream.fromIterable(Array.fill(500)(1.toByte)).rechunk(10))))
        count <- file.body.asString
      yield assertTrue(text == "hello", large.status == Status.RequestEntityTooLarge, count == "500")
    },
    test("kept rejected rows stop at 1000 rows or about 256 KB of text, all still counted") {
      import zstrawberries.model.RejectedRow
      import zstrawberries.examples.StreamImport
      val small = Vector.tabulate(1500)(i => RejectedRow(i + 1L, "bad", "x"))
      val big   = Vector.tabulate(200)(i => RejectedRow(i + 1L, "e" * 300, "d" * 2000))
      val byRows  = StreamImport.keep(Vector.empty, small)
      val bySize  = StreamImport.keep(Vector.empty, big)
      val topped  = StreamImport.keep(bySize, big)
      assertTrue(byRows.size == 1000, byRows.last.row == 1000L,
        bySize.size < 200, bySize.map(r => r.error.length + r.data.length).sum <= 256 * 1024,
        topped == bySize)
    },
    test("the CSV reader: no header, semicolons, a byte order mark, CRLF, blank lines") {
      val text = "\uFEFFa;\"b;c\"\r\n\r\nd;e\r\n"
      val in   = java.io.ByteArrayInputStream(text.getBytes("UTF-8"))
      val r    = RowReader.open(in, RowReader.Format.Csv, header = false, delimiter = ';')
      val rows = Iterator.continually(r.next()).takeWhile(_.isDefined).flatten.toList
      assertTrue(r.columns == List("c1", "c2"), rows.map(_.number) == List(1L, 2L),
        rows.head.values == Right(List("c1" -> Json.Str("a"), "c2" -> Json.Str("b;c"))),
        rows(1).raw == "d;e",
        RowReader.csvLine("x,\"y,z\",") == Right(List("x", "y,z", "")),
        StreamImport.settings(Map("source" -> "upload:x", "url" -> "http://a", "chunk_rows" -> "0")).isLeft,
        StreamImport.settings(Map("source" -> "upload:x", "url" -> "http://a", "delimiter" -> "\t"))
          .exists(_.delimiter == '\t'))
    }
  ).provideSome[Scope](Client.default, Server.defaultWith(_.onAnyOpenPort)) @@ TestKit.aspects @@
    TestAspect.sequential
