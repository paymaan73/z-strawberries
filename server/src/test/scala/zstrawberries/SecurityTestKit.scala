// Helpers for the access control tests: a Security on a temporary data dir, an app with two
// projects (default and shop) behind it, named keys of each role, and request helpers.
package zstrawberries

import java.nio.file.{Files, Path}
import zio.*
import zio.http.*
import zio.json.*
import zstrawberries.api.{BusyRoutes, LiveRoutes, ProjectRoutes}
import zstrawberries.engine.*
import zstrawberries.model.*
import zstrawberries.security.*

object SecurityTestKit:
  val envKey = "env-secret-key-for-tests"
  val secret: Array[Byte] = "a-session-secret-of-at-least-32-characters!".getBytes

  def tempDir: ZIO[Scope, Throwable, Path] =
    ZIO.acquireRelease(ZIO.attemptBlocking(Files.createTempDirectory("zs-security")))(dir =>
      ZIO.attemptBlocking {
        val walk = Files.walk(dir)
        try walk.sorted(java.util.Comparator.reverseOrder()).forEach(p => Files.delete(p))
        finally walk.close()
      }.ignore)

  def config(envKeys: Set[String] = Set(envKey), sso: Option[SsoConfig] = None,
      publicUrl: String = "http://localhost:8080"): SecurityConfig =
    SecurityConfig(envKeys, sso, publicUrl, Some(secret), 8, trustProxy = false, node = "single")

  def security(cfg: SecurityConfig = config(), dir: Option[Path] = None)
      : ZIO[Scope & Client, Throwable, Security] =
    for
      d      <- dir.fold(tempDir)(ZIO.succeed(_))
      store  <- FileSecurityStore.make(d.toString)
      client <- ZIO.service[Client]
      sec    <- Security.make(cfg, store, client, d.toString, cluster = false)
    yield sec

  /** Routes behind the server's env keys (the old ZSTRAWBERRIES_API_KEYS behaviour). */
  def locked[R](keys: Set[String])(routes: Routes[R, Response])
      : ZIO[Scope & Client, Throwable, Routes[R, Response]] =
    security(config(envKeys = keys)).map(_.protect(routes))

  final case class App(sec: Security, routes: Routes[Client, Response],
      engines: Map[String, Engine],
      work: WorkSwitch)

  /** Two projects, default and shop, each with queue "payments" and "emails", behind Access. */
  def app(cfg: SecurityConfig = config()): ZIO[Scope & Client, Throwable, App] =
    for
      sec      <- security(cfg)
      default  <- TestKit.engine(AiTestKit.setup)
      shop     <- TestKit.engine(AiTestKit.setup)
      engines   = Map("default" -> default, "shop" -> shop)
      dir       = directory(engines)
      work      = WorkSwitch()
      busy      = BusyRoutes.routes(
                    BusyRoutes.Local("single", ZIO.succeed(engines.toList), ZIO.succeed(Nil)))
      node      = LiveRoutes.quiet(work) ++ busy
      names     = ZIO.succeed(engines.keySet)
      locked    = sec.protect(ProjectRoutes.manage(dir) ++ node ++ sec.routes(names) ++
                    ProjectRoutes.dispatch(dir))
    yield App(sec, locked ++ sec.public, engines, work)

  /** Like AiTestKit.directory, with each project's live events and backups too. */
  def directory(engines: Map[String, Engine]): ProjectDirectory[ProjectRoutes.Answer] =
    val base = AiTestKit.directory(engines)
    new ProjectDirectory[ProjectRoutes.Answer]:
      export base.{org, project, add, change, remove}
      def find(name: String) = ZIO.succeed(engines.get(name).map(e =>
        ProjectRoutes.answer(zstrawberries.api.ApiRoutes.routes(e) ++
          zstrawberries.api.ApiRoutes.backups(e) ++ LiveRoutes.events(e))))

  /** A named key with these grants, made through the store; returns its token. */
  def key(sec: Security, name: String, grants: Grant*): Task[String] =
    val now        = java.lang.System.currentTimeMillis
    val (k, token) = ApiKeys.create(NewApiKey(name, grants.toList), "test", now)
    sec.store.change(SecurityChange.KeyPut(k)).mapError(e => RuntimeException(e.message)).as(token)

  def bearer(req: Request, token: String): Request =
    req.addHeader("Authorization", s"Bearer $token")

  def url(path: String): URL = URL.decode(path).toOption.get

  def get(path: String, token: String): Request = bearer(Request.get(url(path)), token)

  def post(path: String, token: String, body: String = "{}"): Request =
    bearer(Request.post(path, Body.fromString(body)), token)
      .addHeader(Header.ContentType(MediaType.application.json))

  def put(path: String, token: String, body: String): Request =
    bearer(Request.put(path, Body.fromString(body)), token)
      .addHeader(Header.ContentType(MediaType.application.json))

  def delete(path: String, token: String): Request = bearer(Request.delete(path), token)

  def code(routes: Routes[Client, Response], req: Request): ZIO[Client & Scope, Nothing, Int] =
    routes.runZIO(req).map(_.status.code)

  def body(routes: Routes[Client, Response], req: Request)
      : ZIO[Client & Scope, Nothing, (Int, String)] =
    routes.runZIO(req).flatMap(r => r.body.asString.orDie.map(r.status.code -> _))

  def as[A: JsonDecoder](text: String): Task[A] =
    ZIO.fromEither(text.fromJson[A]).mapError(e => RuntimeException(s"$e in $text"))

  def enqueueBody(queue: String = "payments", handler: String = "ok"): String =
    EnqueueRequest(queue, handler).toJson
