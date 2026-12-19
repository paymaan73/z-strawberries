// The dashboard's SSO login, outside the access check (there is no caller yet):
//   GET  /auth/login?return=/#/jobs  starts a login: state, nonce and PKCE verifier go into a
//                                    sealed short-lived cookie, the browser to the provider
//   GET  /auth/callback              the provider sends the browser back with a code: check
//                                    state, swap the code (with the verifier) for an ID token,
//                                    check it (nonce included), map the person to roles and
//                                    start a session
//   POST /auth/logout                ends the session on every node (and says where the
//                                    provider's own logout is, if it has one)
package zstrawberries.security

import java.util.concurrent.TimeUnit.MILLISECONDS
import zio.*
import zio.http.*
import zio.json.*
import zio.json.ast.Json
import zstrawberries.model.Role

object OidcRoutes:
  private val loginTtl = 10.minutes

  def routes(sec: Security): Routes[Any, Response] =
    Routes(
      Method.GET / "auth" / "login" -> handler((req: Request) => login(sec, req)),
      Method.GET / "auth" / "callback" -> handler((req: Request) => callback(sec, req)),
      Method.POST / "auth" / "logout" -> handler((req: Request) => logout(sec, req))
    )

  private def login(sec: Security, req: Request): UIO[Response] =
    (sec.oidc, sec.sessions) match
      case (Some(oidc), Some(sessions)) =>
        for
          now   <- Clock.currentTime(MILLISECONDS)
          login  = LoginState(Crypto.randomToken(32), Crypto.randomToken(32),
                     Crypto.randomToken(48), safeReturn(req.queryParam("return")),
                     now + loginTtl.toMillis)
          url   <- oidc.authorizeUrl(login.state, login.nonce, login.verifier).either
        yield url match
          case Right(to) =>
            Response.seeOther(URL.decode(to).getOrElse(URL.root))
              .addCookie(sessions.loginCookieFor(sessions.sealLogin(login), loginTtl))
              .addHeader(Header.CacheControl.NoStore)
          case Left(problem) =>
            page(Status.BadGateway, s"The sign-in provider is not reachable: $problem")
      case _ => ZIO.succeed(page(Status.NotFound, "SSO login is not configured on this server."))

  private def callback(sec: Security, req: Request): UIO[Response] =
    (sec.oidc, sec.sessions) match
      case (Some(oidc), Some(sessions)) =>
        Clock.currentTime(MILLISECONDS).flatMap { now =>
          val flow =
            for
              login <- ZIO.fromOption(Sessions.cookie(req, Sessions.loginCookie)
                         .flatMap(sessions.openLogin(_, now)))
                         .orElseFail(
                           "this sign-in expired or was started in another browser; start again")
              _     <- ZIO.foreachDiscard(req.queryParam("error"))(e => ZIO.fail(
                         s"the provider refused the sign-in: ${clean(e)} " +
                           clean(req.queryParam("error_description").getOrElse(""))))
              state <- ZIO.fromOption(req.queryParam("state")).orElseFail("the answer has no state")
              _     <- ZIO.unless(Crypto.same(state, login.state))(
                         ZIO.fail("the answer's state does not belong to this sign-in"))
              code  <- ZIO.fromOption(req.queryParam("code")).orElseFail("the answer has no code")
              token <- oidc.exchange(code, login.verifier)
              who   <- oidc.identify(token, login.nonce, now)
              st    <- sec.store.state
              _     <- ZIO.when(st.users.get(who.email).exists(_.disabled))(
                         ZIO.fail(s"${who.email} is disabled on this server"))
              groups = RoleMapping.relevantGroups(
                sec.config.sso.toList.flatMap(_.roles), who.groups)
              _     <- ZIO.when(sec.grantsOf(who.email, groups, st).isEmpty)(ZIO.fail(
                         s"${who.email} has no role on this server; ask an admin for one"))
            yield (login, sessions.newSession(who.email, who.name, groups, now))
          flow.foldZIO(
            problem =>
              audit(sec, req, now, "auth.login", Principal("unknown", "unknown", "user", Nil),
                401, problem).as(page(Status.Unauthorized, s"Sign-in failed: $problem")
                  .addCookie(sessions.loginCookieFor("", Duration.Zero))),
            (login, session) =>
              val p = Principal(session.email, session.name, "user", Nil, Some(session.email))
              audit(sec, req, now, "auth.login", p, 303, s"session until ${session.expiresAt}")
                .as((sessions.start(session) :+ sessions.loginCookieFor("", Duration.Zero))
                  .foldLeft(Response.seeOther(URL.decode(login.returnTo).getOrElse(URL.root)))(
                    _.addCookie(_)).addHeader(Header.CacheControl.NoStore)))
        }
      case _ => ZIO.succeed(page(Status.NotFound, "SSO login is not configured on this server."))

  // Public, so an expired session can still clear its cookies; a live session needs its
  // CSRF token, so another site can not sign people out.
  private def logout(sec: Security, req: Request): UIO[Response] =
    for
      now  <- Clock.currentTime(MILLISECONDS)
      live  = sec.sessions.flatMap(s =>
                Sessions.cookie(req, Sessions.sessionCookie).flatMap(s.open(_, now)).map(s -> _))
      csrf  = live.forall((s, session) =>
                req.rawHeader(Sessions.csrfHeader)
                  .exists(t => Crypto.same(t.trim, s.csrfFor(session.id))))
      out  <- if !csrf then ZIO.succeed(zstrawberries.api.ProjectRoutes.error(Status.Forbidden,
                "missing or wrong CSRF token"))
              else
                for
                  _   <- ZIO.foreachDiscard(live)((_, session) =>
                           sec.store.change(SecurityChange.SessionRevoked(session.id,
                             session.expiresAt, now)).ignore *>
                             audit(sec, req, now, "auth.logout", Principal(session.email,
                               session.name, "user", Nil, Some(session.email)), 200, ""))
                  end <- sec.oidc.fold(ZIO.none)(_.logoutUrl)
                yield
                  val body = Json.Obj("message" -> Json.Str("signed out"),
                    "logoutUrl" -> end.fold(Json.Null)(Json.Str(_)))
                  sec.sessions.fold(List.empty[Cookie.Response])(_.end)
                    .foldLeft(Response.json(body.toJson))(_.addCookie(_))
    yield out

  private def audit(sec: Security, req: Request, now: Long, action: String, p: Principal,
      status: Int, detail: String): UIO[Unit] =
    val d = Decision(Need(Role.Viewer, Reach.Public, action, audit = true), None, p.id)
    sec.audit.record(Access.entry(sec, req, Access.requestId(req), now, Some(p), d, status, detail))

  /** Only a path on this server: no other host, so the login is no open redirect. */
  def safeReturn(to: Option[String]): String =
    to.map(_.trim).filter(t => t.startsWith("/") && !t.startsWith("//") && !t.startsWith("/\\") &&
      !t.exists(c => c.isControl || c == '\\')).getOrElse("/")

  private def clean(s: String): String =
    s.filter(c => c.isLetterOrDigit || " .,:;_-()'".contains(c)).take(200)

  private def page(status: Status, message: String): Response =
    val text = message.flatMap {
      case '<' => "&lt;"
      case '>' => "&gt;"
      case '&' => "&amp;"
      case '"' => "&quot;"
      case c   => c.toString
    }
    Response(status, Headers(Header.ContentType(MediaType.text.html),
      Header.CacheControl.NoStore),
      Body.fromString(s"""<!DOCTYPE html><html lang="en"><head><meta charset="utf-8">
        |<title>Sign in - z-strawberries</title><link rel="stylesheet" href="/dashboard.css">
        |</head><body><main class="page"><section class="card signin"><h2>Sign in</h2>
        |<p>$text</p><p><a class="button" href="/">Back to the dashboard</a></p></section>
        |</main></body></html>""".stripMargin))
