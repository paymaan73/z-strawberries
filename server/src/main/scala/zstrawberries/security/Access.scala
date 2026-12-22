// The access check in front of every protected route. For each request it finds the caller
// (an API key, one of the server's own keys, an SSO session, or anyone on an open server),
// looks the route up in Permissions, checks the role and, for SSO sessions, the CSRF token,
// runs the route with the caller known (Access.current), filters lists to the projects the
// caller may see, and writes the audit record. Every answer carries X-Request-Id.
package zstrawberries.security

import java.util.concurrent.TimeUnit.MILLISECONDS
import zio.*
import zio.http.*
import zio.json.*
import zio.json.ast.Json
import zstrawberries.api.ProjectRoutes
import zstrawberries.model.*
import zstrawberries.model.Role.label

object Access:
  /** The caller of the request being answered (None outside a protected route). */
  val current: FiberRef[Option[Principal]] =
    Unsafe.unsafe(implicit u => FiberRef.unsafe.make(Option.empty[Principal]))

  /** A note a route leaves for the audit record (what it created, for example). */
  private val notes: FiberRef[Option[Ref[String]]] =
    Unsafe.unsafe(implicit u => FiberRef.unsafe.make(Option.empty[Ref[String]]))

  /** Lets a route name the target of its action in the audit record. */
  def note(target: String): UIO[Unit] = notes.get.flatMap(ZIO.foreachDiscard(_)(_.set(target)))

  def caller: UIO[Principal] = current.get.map(_.getOrElse(Principal.anonymous))

  val requestIdHeader = "X-Request-Id"
  private val forwardedHeader = "X-ZStrawberries-Forwarded"
  private val markHeader = "X-ZStrawberries-Audited"
  private val safeMethods: Set[Method] = Set(Method.GET, Method.HEAD, Method.OPTIONS)

  /** The routes behind the check. Fails at once when a route has no Permissions entry. */
  def protect[R](security: Security)(routes: Routes[R, Response]): Routes[R, Response] =
    val missing = Permissions.uncovered(routes)
    if missing.nonEmpty then
      throw IllegalStateException(s"routes without a permission entry: ${missing.mkString(", ")}")
    // Handler.scoped: the route runs in the request's scope, as it would without the check.
    routes.transform(handle =>
      Handler.scoped[R](Handler.fromFunctionZIO[Request](req => guard(security, req, handle))))

  /** Why a request has no principal. */
  enum Refusal:
    case Missing
    case Invalid(detail: String)
    case NoAccess(detail: String)

  def guard[R](sec: Security, req0: Request, handle: Handler[R, Response, Request, Response])
      : ZIO[R & zio.Scope, Nothing, Response] =
    for
      now   <- Clock.currentTime(MILLISECONDS)
      rid    = requestId(req0)
      st    <- sec.store.state
      who    = resolve(sec, req0, st, now)
      found <- upgrade(Permissions.decide(req0), req0)
      (decision, req1, detail) = found
      answer <- (decision, who) match
        case (_, Left(refusal)) =>
          val res = refused(sec, refusal)
          ZIO.foreachDiscard(decision.filter(_.need.audit))(d =>
            sec.audit.record(entry(sec, req1, rid, now, None, d, res.status.code,
              refusalDetail(refusal), unknownActor(req1)))).as(res)
        case (None, Right(_)) =>
          ZIO.succeed(ProjectRoutes.error(Status.NotFound,
            s"no route ${req1.method} ${req1.path.encode}"))
        case (Some(d), Right(p)) =>
          if !csrfOk(sec, p, req1) then
            val res = ProjectRoutes.error(Status.Forbidden,
              "missing or wrong CSRF token: reload the dashboard and try again")
            sec.audit.record(entry(sec, req1, rid, now, Some(p), d, 403, "csrf token rejected"))
              .when(!safeMethods(req1.method)).as(res)
          else if !allowed(p, d) then
            val res = ProjectRoutes.error(Status.Forbidden, denial(p, d))
            sec.audit.record(entry(sec, req1, rid, now, Some(p), d, 403, "role too low"))
              .when(d.need.audit || st.settings.auditReads).as(res)
          else run(sec, req1, rid, now, p, d, detail, st, handle)
    yield answer.addHeader(requestIdHeader, rid)

  private def run[R](sec: Security, req: Request, rid: String, now: Long, p: Principal,
      d: Decision, detail: String, st: SecurityState,
      handle: Handler[R, Response, Request, Response]): ZIO[R & zio.Scope, Nothing, Response] =
    for
      noteRef <- Ref.make("")
      marked   = req.removeHeader(markHeader).removeHeader(requestIdHeader)
                   .addHeader(requestIdHeader, rid)
      marked2  = sec.forwardMark(rid).fold(marked)(m => marked.addHeader(markHeader, m))
      raw     <- current.locally(Some(p))(notes.locally(Some(noteRef))(handle(marked2).merge))
      res     <- if d.need.scope == Reach.Anywhere && p.orgRole.isEmpty then filtered(raw, p, d)
                 else ZIO.succeed(raw)
      note    <- noteRef.get
      skip     = forwardedByNode(sec, req, rid)
      wanted   = d.need.audit ||
                   (st.settings.auditReads && d.need.scope != Reach.Public &&
                     d.need.scope != Reach.Signed)
      target   = if note.nonEmpty then note else d.target
      _       <- sec.audit.record(entry(sec, req, rid, now, Some(p), d.copy(target = target),
                   res.status.code, detail)).when(wanted && !skip)
    yield res

  /** POST /mcp is read-only unless it calls a write tool, which needs operator. The body is
    * read here and given to the route again. */
  private def upgrade(decision: Option[Decision], req: Request)
      : UIO[(Option[Decision], Request, String)] =
    decision match
      case Some(d) if d.need.action == Permissions.mcpAction =>
        req.body.asString.orElseSucceed("").map { text =>
          val again = req.copy(body = Body.fromString(text))
          val call  = text.fromJson[Json.Obj].toOption.filter(o =>
            o.get("method").contains(Json.Str("tools/call")))
          val tool  = call.flatMap(_.get("params")).collect { case o: Json.Obj => o }
            .flatMap(_.get("name")).collect { case Json.Str(n) => n }
          tool match
            case Some(n) if zstrawberries.ai.ToolSpecs.write.exists(_.name == n) =>
              (Some(d.copy(need = d.need.copy(role = Role.Operator, audit = true), target = n)),
                again, s"tool $n")
            case Some(n) => (Some(d.copy(target = n)), again, s"tool $n")
            case None    => (Some(d), again, "")
        }
      // The assistant's confirmed change: name the tool it runs.
      case Some(d) if d.need.action == "assistant.confirm" =>
        req.body.asString.orElseSucceed("").map { text =>
          val tool = text.fromJson[Json.Obj].toOption.flatMap(_.get("tool"))
            .collect { case Json.Str(t) => t }.getOrElse("")
          (Some(d.copy(target = tool)), req.copy(body = Body.fromString(text)), "")
        }
      case other => ZIO.succeed((other, req, ""))

  def allowed(p: Principal, d: Decision): Boolean =
    d.need.scope match
      case Reach.Public | Reach.Signed | Reach.SignedIn => true
      case Reach.Anywhere                => d.need.roles.exists(p.anywhere)
      case Reach.Org                     => d.need.roles.exists(p.may(_, None))
      case Reach.Project                 => d.need.roles.exists(p.may(_, d.project))

  private def denial(p: Principal, d: Decision): String =
    val where = d.need.scope match
      case Reach.Project => s"in project ${d.project.getOrElse("")}"
      case Reach.Org     => "in the organization"
      case _             => "anywhere"
    val has = d.project.flatMap(p.roleIn).orElse(p.orgRole).fold("no role")(r => s"role ${r.label}")
    s"${d.need.action} needs role ${d.need.role.label} $where; ${p.name} has $has there"

  // Only SSO sessions ride on a cookie the browser sends by itself, so only they need it.
  private def csrfOk(sec: Security, p: Principal, req: Request): Boolean =
    safeMethods(req.method) || p.session.forall { s =>
      (sec.sessions, req.rawHeader(Sessions.csrfHeader)) match
        case (Some(sessions), Some(sent)) => Crypto.same(sent.trim, sessions.csrfFor(s.id))
        case _                            => false
    }

  /** The caller of a request, or why there is none. */
  def resolve(sec: Security, req: Request, st: SecurityState, now: Long)
      : Either[Refusal, Principal] =
    val open  = sec.config.open
    val token = bearer(req).orElse(Sessions.cookie(req, keyCookie).map(decode))
    token match
      case Some(t) =>
        byToken(sec, st, t, now) match
          case Some(p)       => Right(p)
          case None if open  => Right(Principal.anonymous)
          case None          => Left(Refusal.Invalid(ApiKeys.idOf(t).fold("invalid key")(id =>
                                  s"invalid, revoked or expired key zsk_$id")))
      case None =>
        Sessions.cookie(req, Sessions.sessionCookie).filter(_ => sec.sessions.isDefined) match
          case Some(value) => bySession(sec, st, value, now)
          case None        => if open then Right(Principal.anonymous) else Left(Refusal.Missing)

  private def byToken(sec: Security, st: SecurityState, token: String, now: Long)
      : Option[Principal] =
    if token.startsWith(ApiKeys.tokenPrefix) then
      ApiKeys.check(st, token, now).map(ApiKeys.principal)
    else
      val env = sec.config.envKeys.foldLeft(Option.empty[String])((found, k) =>
        if Crypto.same(k, token) then Some(k) else found)
      env.map(Principal.envKey).orElse(
        sec.internalKey.filter(Crypto.same(_, token)).map(_ => Security.serverPrincipal))

  private def bySession(sec: Security, st: SecurityState, value: String, now: Long)
      : Either[Refusal, Principal] =
    sec.sessions.flatMap(_.open(value, now)) match
      case None => Left(Refusal.Invalid("session expired or not valid"))
      case Some(s) =>
        val user = st.users.get(s.email)
        if st.revoked.contains(s.id) then Left(Refusal.Invalid("signed out"))
        else if user.exists(_.disabled) then Left(Refusal.NoAccess(s"${s.email} is disabled"))
        else if user.exists(_.sessionsValidAfter > s.issuedAt) then
          Left(Refusal.Invalid("session revoked by an admin"))
        else
          val grants = sec.grantsOf(s.email, s.groups, st)
          if grants.isEmpty then Left(Refusal.NoAccess(s"${s.email} has no role"))
          else Right(Principal(s.email, s.name, "user", grants, Some(s.email), Some(s),
            Some(s.expiresAt)))

  private val keyCookie = "zs_api_key"

  private def bearer(req: Request): Option[String] =
    req.rawHeader("Authorization").collect {
      case v if v.regionMatches(true, 0, "Bearer ", 0, 7) => v.drop(7).trim
    }.filter(_.nonEmpty)

  private def decode(v: String) =
    java.net.URLDecoder.decode(v, java.nio.charset.StandardCharsets.UTF_8)

  private def refused(sec: Security, r: Refusal): Response =
    r match
      case Refusal.NoAccess(why) =>
        ProjectRoutes.error(Status.Forbidden, s"no access: $why; ask an admin for a role")
      case _ =>
        val what = if sec.config.sso.isDefined then "missing or invalid API key or session"
                   else "missing or invalid API key"
        ProjectRoutes.error(Status.Unauthorized, what).addHeader("WWW-Authenticate", "Bearer")

  private def refusalDetail(r: Refusal): String = r match
    case Refusal.Missing         => "no credentials"
    case Refusal.Invalid(d)      => d
    case Refusal.NoAccess(d)     => d

  private def unknownActor(req: Request): (String, String) =
    bearer(req).flatMap(ApiKeys.idOf).fold(("unknown", "anonymous"))(id => (id, "key"))

  /** A request a node forwarded and already audited (its HMAC proves a node made it). */
  private def forwardedByNode(sec: Security, req: Request, rid: String): Boolean =
    val marked = (req.rawHeader(markHeader), sec.forwardMark(rid)) match
      case (Some(sent), Some(expected)) => Crypto.same(sent, expected)
      case _                            => false
    req.rawHeader(forwardedHeader).isDefined && marked

  def requestId(req: Request): String =
    req.rawHeader(requestIdHeader).map(_.trim)
      .filter(id => id.nonEmpty && id.length <= 64 &&
        id.forall(c => c.isLetterOrDigit || c == '-' || c == '_' || c == '.'))
      .getOrElse(java.util.UUID.randomUUID.toString)

  def clientIp(sec: Security, req: Request): String =
    val forwarded = req.rawHeader("X-Forwarded-For").filter(_ => sec.config.trustProxy)
      .flatMap(_.split(',').headOption).map(_.trim).filter(_.nonEmpty)
    forwarded.orElse(req.remoteAddress.map(_.getHostAddress)).getOrElse("")

  def entry(sec: Security, req: Request, rid: String, now: Long, p: Option[Principal],
      d: Decision, status: Int, detail: String,
      unknown: (String, String) = ("unknown", "anonymous")): AuditRecord =
    AuditRecord(
      seq = 0, at = now,
      actor = p.fold(unknown._1)(_.id),
      actorKind = p.fold(unknown._2)(_.kind),
      role = p.fold("")(_.roleLabel(d.project)),
      action = d.need.action,
      method = req.method.toString,
      path = req.path.encode.take(300),
      // No secret from a URL in the audit log (docs/errors.md, "Redaction").
      target = zstrawberries.engine.Redact.text(d.target).take(200),
      project = d.project.getOrElse(""),
      result = resultOf(status),
      status = status,
      ip = clientIp(sec, req),
      requestId = rid,
      node = sec.config.node,
      detail = zstrawberries.engine.Redact.text(detail).take(300))

  def resultOf(status: Int): String =
    if status == 401 || status == 403 then "denied" else if status >= 400 then "error" else "ok"

  // Lists answered to someone without an organization role show only their projects.
  private def filtered(res: Response, p: Principal, d: Decision): UIO[Response] =
    if !res.status.isSuccess then ZIO.succeed(res)
    else res.body.asString.orElseSucceed("").map { text =>
      val out: Option[String] = d.need.action match
        case "org.read" =>
          text.fromJson[OrgInfo].toOption.map(o => o.copy(projects = o.projects.filter(x =>
            p.sees(x.name))).toJson)
        case "projects.list" =>
          text.fromJson[List[ProjectInfo]].toOption.map(_.filter(x => p.sees(x.name)).toJson)
        case "busy.read" =>
          text.fromJson[BusyReport].toOption.map(b => b.copy(
            jobs = b.jobs.filter(j => p.sees(j.project)),
            pausedQueues = b.pausedQueues.filter(q => p.sees(q.project))).toJson)
        case "quiet.read" =>
          text.fromJson[QuietState].toOption.map(q => q.copy(pausedQueues =
            q.pausedQueues.filter(pq => p.sees(pq.takeWhile(_ != '/')))).toJson)
        case _ => Some(text)
      out.fold(res)(body => Response(res.status, res.headers, Body.fromString(body)))
    }
