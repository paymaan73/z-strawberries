// Learned payload schemas in an engine and over HTTP: learning from enqueues, versions,
// mode Enforce (422, only once a schema exists, bulk refuses every row), pin, edit, export
// and import, the cluster version gate, the SchemaDrift alert rule, and the log: versions
// survive a restart and no payload value is ever written with them.
package zstrawberries

import java.nio.file.{Files, Path}
import zio.*
import zio.http.*
import zio.json.*
import zio.json.ast.Json
import zio.test.*
import zstrawberries.TestKit.*
import zstrawberries.alerts.{Rules, Snapshot}
import zstrawberries.api.ApiRoutes
import zstrawberries.engine.*
import zstrawberries.model.*
import zstrawberries.schemas.*
import zstrawberries.store.*

object SchemaEngineSpec extends ZIOSpecDefault:
  val setup = Setup(List(queue("q")),
    List(JobHandler("send_email", _ => ZIO.unit), JobHandler("other", _ => ZIO.unit)), Nil)
  val small = SchemaSettings(window = 20, minPayloads = 10, deprecateAfter = 20)

  final case class Answer(code: Int, body: String)

  def call(routes: Routes[Any, Response], request: Request): URIO[Scope, Answer] =
    for
      response <- routes.runZIO(request)
      body     <- response.body.asString.orDie
    yield Answer(response.status.code, body)

  def json(method: Method, path: String, body: String): Request =
    Request(method = method, url = URL.decode(path).toOption.get, body = Body.fromString(body))
      .addHeader(Header.ContentType(MediaType.application.json))

  def field(body: String, name: String): Option[Json] =
    body.fromJson[Json.Obj].toOption.flatMap(_.get(name))

  def routes(e: Engine) = ApiRoutes.routes(e) ++ SchemaRoutes.routes(e)

  def email(i: Int) = Map("to" -> s"user$i@example.com", "subject" -> "hello", "count" -> s"$i")

  def enqueueAll(e: Engine, payloads: Seq[Map[String, String]]): Task[Unit] =
    ZIO.foreachDiscard(payloads)(p => enqueue(e, EnqueueRequest("q", "send_email", p)))

  /** An engine with small learning numbers, and a learned schema after 20 enqueues. */
  def learned(store: Option[JobStore] = None): ZIO[Scope, Throwable, Engine] =
    for
      st <- store.fold(InMemoryStore.make().map(s => s: JobStore))(ZIO.succeed(_))
      _  <- st.saveSchema(SchemaChange.SettingsSaved(SchemaState.project, small))
      e  <- TestKit.engine(setup, st)
      _  <- enqueueAll(e, (1 to 20).map(email))
      _  <- e.schemas.tick
    yield e

  def spec = suite("payload schemas: engine, API and log")(
    test("enqueues teach the schema: version 1 with the fields and types seen") {
      for
        e    <- learned()
        view <- e.schemas.view("send_email")
        list <- e.schemas.summaries
      yield assertTrue(
        view.current.map(_.version).contains(1),
        view.current.get.source == SchemaSource.Learned,
        view.current.get.fields == List(SchemaField("count", List("integer")),
          SchemaField("subject", List("string")), SchemaField("to", List("string"))),
        view.fields.forall(_.stage == FieldStage.Learned), view.payloads == 20L,
        list.map(_.handler) == List("send_email"))
    },
    test("Enforce refuses a payload that breaks the schema with 422 and the problems; " +
        "Observe records the drift and lets it in") {
      for
        e      <- learned()
        r       = routes(e)
        _      <- e.schemas.saveSettings("send_email", small.copy(mode = SchemaMode.Enforce))
        bad     = """{"queue":"q","handler":"send_email",""" +
                    """"payload":{"subject":"x","count":"many"}}"""
        refused <- call(r, json(Method.POST, "/jobs", bad))
        error    = refused.body.fromJson[ApiError.Invalid].toOption.get
        good    <- call(r, json(Method.POST, "/jobs",
                     """{"queue":"q","handler":"send_email","payload":""" +
                       """{"to":"a@b.c","subject":"x","count":"1","extra":"y"}}"""))
        _       <- e.schemas.saveSettings("send_email", small)
        let     <- call(r, json(Method.POST, "/jobs", bad))
        view    <- e.schemas.view("send_email")
        missing  = view.drift.find(d => d.kind == DriftKind.Missing && d.path == "to").get
      yield assertTrue(
        refused.code == 422,
        error.message.contains("does not match the schema of send_email (version 1)"),
        error.message.contains("field to is missing"),
        error.message.contains("field count is string, the schema says integer"),
        error.problems.map(_.kind).toSet == Set(DriftKind.Missing, DriftKind.TypeChanged),
        good.code == 200, // an unexpected field is information only
        let.code == 200,
        missing.count == 2L, missing.rejected == 1L,
        view.drift.exists(d => d.kind == DriftKind.Unexpected && d.path == "extra"))
    },
    test("Enforce does nothing before a schema is learned or pinned; Off learns nothing") {
      for
        st   <- InMemoryStore.make()
        _    <- st.saveSchema(SchemaChange.SettingsSaved("send_email",
                  small.copy(mode = SchemaMode.Enforce)))
        _    <- st.saveSchema(
                  SchemaChange.SettingsSaved("other", small.copy(mode = SchemaMode.Off)))
        e    <- TestKit.engine(setup, st)
        ok   <- e.jobs.enqueue(EnqueueRequest("q", "send_email", Map("anything" -> "1"))).either
        _    <- enqueue(e, EnqueueRequest("q", "other", Map("a" -> "1")))
        view <- e.schemas.view("send_email")
        off  <- e.schemas.view("other")
      yield assertTrue(ok.isRight, !view.enforcing, view.note.contains("Enforce starts once"),
        off.payloads == 0L, off.fields.isEmpty)
    },
    test("a bulk enqueue with one bad row is refused whole under Enforce") {
      for
        e      <- learned()
        _      <- e.schemas.saveSettings("send_email", small.copy(mode = SchemaMode.Enforce))
        before <- e.store.list(None, None, 1000).map(_.size)
        out    <- e.jobs.enqueueMany(BulkEnqueue("q", "send_email",
                    List(email(1), email(2) - "to", email(3)))).either
        after  <- e.store.list(None, None, 1000).map(_.size)
      yield assertTrue(out.left.exists(_.message.startsWith("row 2: ")), before == after)
    },
    test("pin freezes the schema; edit and import make new pinned versions; export") {
      for
        e       <- learned()
        r        = routes(e)
        pinned  <- call(r, json(Method.POST, "/schemas/send_email/pin", """{"note":"release"}"""))
        _       <- enqueueAll(e, (1 to 20).map(i => email(i) + ("phone" -> "555")))
        _       <- e.schemas.tick
        still   <- e.schemas.view("send_email")
        edit    <- call(r, json(Method.PUT, "/schemas/send_email",
                     """{"fields":[{"path":"to","types":["string"]},""" +
                       """{"path":"phone","types":["string"],"required":false}],""" +
                       """"note":"by hand"}"""))
        out     <- call(r, Request.get(URL.decode("/schemas/send_email/export").toOption.get))
        old     <- call(r,
                     Request.get(URL.decode("/schemas/send_email/export?version=1").toOption.get))
        doc      = """{"$schema":"https://json-schema.org/draft/2020-12/schema",""" +
                     """"type":"object",""" +
                     """"required":["to","amount"],"properties":{"to":{"type":"string"},""" +
                     """"amount":{"type":"number"}}}"""
        imp     <- call(r, json(Method.POST, "/schemas/send_email/import", doc))
        bad     <- call(r, json(Method.POST, "/schemas/send_email/import", """{"type":"string"}"""))
        history <- call(r, Request.get(URL.decode("/schemas/send_email/history").toOption.get))
        versions = history.body.fromJson[List[SchemaVersionView]].toOption.get
        unpin   <- call(r, json(Method.POST, "/schemas/send_email/unpin", ""))
        _       <- e.schemas.tick
        moved   <- e.schemas.view("send_email")
        missing <- call(r, Request.get(URL.decode("/schemas/nobody").toOption.get))
      yield assertTrue(
        pinned.code == 200, still.pinned, still.current.map(_.version).contains(1),
        still.fields.find(_.path == "phone").exists(_.stage == FieldStage.Candidate),
        edit.code == 200, out.code == 200,
        field(out.body, "$schema")
          .contains(Json.Str("https://json-schema.org/draft/2020-12/schema")),
        field(out.body, "x-zs-version").contains(Json.Num(2)),
        field(old.body, "x-zs-version").contains(Json.Num(1)),
        imp.code == 200, bad.code == 400,
        versions.map(_.schema.version) == List(3, 2, 1),
        versions.map(_.schema.source) ==
          List(SchemaSource.Imported, SchemaSource.Edited, SchemaSource.Learned),
        versions.head.changes.contains("+ amount (number, required)"),
        versions.head.changes.contains("- phone"),
        unpin.code == 200, !moved.pinned,
        moved.current.map(_.version).contains(4), // learning again: count, subject, phone back
        missing.code == 404)
    },
    test("pin with nothing learned yet takes the candidates; with none it is a 409") {
      for
        st    <- InMemoryStore.make()
        e     <- TestKit.engine(setup, st)
        empty <- e.schemas.pin("send_email", SchemaPin()).either
        _     <- enqueueAll(e, (1 to 3).map(email))
        v     <- e.schemas.pin("send_email", SchemaPin())
      yield assertTrue(empty.left.exists(_.isInstanceOf[ApiError.Conflict]),
        v.pinned, v.current.map(_.source).contains(SchemaSource.Pinned),
        v.current.get.fields.map(_.path) == List("count", "subject", "to"))
    },
    test("before cluster version 10 nothing is written: no version, changes refused") {
      for
        st   <- InMemoryStore.make()
        e    <- TestKit.engineAt(setup, zstrawberries.cluster.Protocol.schemas - 1, Some(st))
        _    <- ZIO.foreachDiscard(1 to 120)(i =>
                  enqueue(e, EnqueueRequest("q", "send_email", email(i))))
        _    <- e.schemas.tick
        pin  <- e.schemas.pin("send_email", SchemaPin()).either
        set  <- e.schemas.saveSettings("send_email", small).either
        mem  <- st.schemas
        view <- e.schemas.view("send_email")
      yield assertTrue(mem.isEmpty, pin.isLeft, set.isLeft, view.payloads == 120L,
        view.note.contains("being upgraded"))
    },
    test("the SchemaDrift rule fires on a field missing in enough of the newest jobs, " +
        "never on unexpected fields") {
      val rule = AlertRule("d", "Drift", AlertKind.SchemaDrift, percent = 30, minJobs = 5,
        lastJobs = 10)
      def check(i: Int, problems: List[(DriftKind, String)]) =
        DriftCheck(1_800_000_000_000L + i, problems)
      val checks = (1 to 10).map(i => check(i,
        (if i > 6 then List(DriftKind.Missing -> "to") else Nil) ++
          List(DriftKind.Unexpected -> "extra"))).toVector
      val snap = Snapshot("shop", 1_800_000_100_000L, drift = Map("send_email" -> checks))
      val signals = Rules.evaluate(rule, snap)
      val quiet = Rules.evaluate(rule.copy(percent = 50), snap)
      val other = Rules.evaluate(rule.copy(handlers = List("charge")), snap)
      assertTrue(signals.size == 1, signals.head.group == "handler=send_email,field=to",
        signals.head.title.startsWith(
          "Payload for send_email changed: field `to` missing in 40% of the last 10 jobs since"),
        signals.head.labels("field") == "to", quiet.isEmpty, other.isEmpty)
    },
    test("versions, pins and settings survive a restart; no payload value is in the log") {
      for
        dir  <- ZIO.attempt(Files.createTempDirectory("zs-schemas-log"))
        cfg   = LogStoreConfig.default(dir.toString)
        _    <- ZIO.scoped(LogStore.make(cfg).flatMap { st =>
                  learned(Some(st)).flatMap(e => e.schemas.pin("send_email", SchemaPin("v1")))
                })
        back <- ZIO.scoped(LogStore.make(cfg).flatMap(_.schemas))
        text <- ZIO.attempt(Files.list(dir).toArray.toList.map(_.asInstanceOf[Path])
                  .filter(_.getFileName.toString.endsWith(".log"))
                  .flatMap(p => Files.readAllLines(p).toArray.toList.map(_.toString)))
        lines = text.filter(_.contains("SchemaChanged"))
      yield assertTrue(back.current("send_email").map(_.version).contains(1),
        back.isPinned("send_email"), back.settingsOf("other") == small,
        lines.nonEmpty, !lines.exists(l => l.contains("example.com") || l.contains("hello")))
    },
    test("a snapshot keeps the schema state; a log without schemas replays with none") {
      val v = PayloadSchema("h", 1, List(SchemaField("a", List("string"))), SchemaSource.Edited, 5L)
      val state = MemoryState.empty(10).copy(schemas = SchemaState()
        .applied(SchemaChange.SettingsSaved("h", small))
        .applied(SchemaChange.VersionSaved(v)).applied(SchemaChange.Pinned("h", true, 6L)))
      val back = LogEntry.fromState(state).map(_.toJson).toList
        .map(_.fromJson[LogEntry].toOption.get).foldLeft(MemoryState.empty(10))(LogEntry.applyTo)
      val old = MemoryState.empty(10)
      assertTrue(back.schemas == state.schemas, old.schemas.isEmpty)
    }
  ) @@ TestKit.aspects @@ TestAspect.sequential
