// SSO login with OpenID Connect against a fake local provider: the whole authorization code
// flow with PKCE, roles from the mapping, the session cookie and its CSRF token, sign-out,
// expiry, disabled users, and every way a login must fail (state, nonce, PKCE, audience,
// expiry, signature, unverified email, no role).
package zstrawberries

import zio.*
import zio.http.*
import zio.json.*
import zio.test.*
import zstrawberries.SecurityTestKit.*
import zstrawberries.model.*
import zstrawberries.model.Role.*
import zstrawberries.security.*

object OidcSpec extends ZIOSpecDefault:
  val callback = "http://localhost:8080/auth/callback"

  def sso(p: FakeOidc, roles: String = "@example.com=viewer; group:ops=operator"): SsoConfig =
    SsoConfig(p.issuer, p.clientId, Some(p.clientSecret), callback, "openid email profile",
      "Fake", "groups", "email", RoleMapping.parse(roles).toOption.get)

  def ssoApp(p: FakeOidc, publicUrl: String = "http://localhost:8080")
      : ZIO[Scope & Client, Throwable, App] =
    app(config(sso = Some(sso(p)), publicUrl = publicUrl))

  /** name -> (value, the whole Set-Cookie line in lower case) of every cookie an answer sets. */
  def cookies(res: Response): Map[String, (String, String)] =
    res.headers.toList.filter(_.headerName.equalsIgnoreCase("set-cookie")).map { h =>
      val line = h.renderedValue
      val pair = line.takeWhile(_ != ';')
      pair.takeWhile(_ != '=') -> (pair.dropWhile(_ != '=').drop(1), line.toLowerCase)
    }.toMap

  def location(res: Response): String = res.rawHeader("Location").getOrElse("")

  def query(url: String, name: String): String =
    url.dropWhile(_ != '?').drop(1).split('&').map(_.split("=", 2)).collectFirst {
      case Array(`name`, v) => java.net.URLDecoder.decode(v, "UTF-8")
    }.getOrElse("")

  /** Starts a login: the provider's URL and the sealed login cookie. */
  def start(a: App, back: String = "/#/jobs"): ZIO[Client & Scope, Nothing, (String, String)] =
    val to = java.net.URLEncoder.encode(back, "UTF-8")
    a.routes.runZIO(Request.get(SecurityTestKit.url(s"/auth/login?return=$to")))
      .map(r => (location(r), cookies(r)("zs_login")._1))

  /** The provider's answer to an authorize URL: the redirect back with code and state. */
  def authorize(p: FakeOidc, url: String): ZIO[Scope, Nothing, String] =
    val path = url.drop(p.issuer.length)
    p.routes.runZIO(Request.get(URL.decode(path).toOption.get)).map(location)

  def finish(a: App, back: String, loginCookie: String): ZIO[Client & Scope, Nothing, Response] =
    val path = back.drop("http://localhost:8080".length)
    a.routes.runZIO(Request.get(URL.decode(path).toOption.get)
      .addHeader("Cookie", s"zs_login=$loginCookie"))

  /** A whole login; the callback's answer. */
  def login(a: App, p: FakeOidc): ZIO[Client & Scope, Nothing, Response] =
    for
      st1 <- start(a)
      (url, cookie) = st1
      back          <- authorize(p, url)
      res           <- finish(a, back, cookie)
    yield res

  def session(res: Response): (String, String) =
    val c = cookies(res)
    (c("zs_session")._1, c("zs_csrf")._1)

  def withSession(req: Request, s: (String, String), csrf: Boolean = false): Request =
    val r = req.addHeader("Cookie", s"zs_session=${s._1}; zs_csrf=${s._2}")
    if csrf then r.addHeader("X-CSRF-Token", s._2) else r

  def json(path: String, body: String) =
    Request.post(path, Body.fromString(body))
      .addHeader(Header.ContentType(MediaType.application.json))

  def spec = suite("SSO login (OpenID Connect)")(
    test("the whole flow: PKCE and nonce sent, ID token checked, roles mapped, session started") {
      for
        p     <- FakeOidc.start
        _     <- p.behave.set(Misbehave(groups = List("ops", "unrelated")))
        a     <- ssoApp(p)
        st2 <- start(a)
        (url, loginCookie) = st2
        back  <- authorize(p, url)
        res   <- finish(a, back, loginCookie)
        c      = cookies(res)
        s      = session(res)
        me    <- body(a.routes, withSession(Request.get("/auth/me"), s))
                   .flatMap(r => as[Whoami](r._2))
        jobs  <- code(a.routes, withSession(Request.get("/jobs"), s))
        _     <- a.sec.audit.flush
        audit <- a.sec.audit.query(AuditFilter(action = Some("auth.login")))
      yield assertTrue(
        url.startsWith(s"${p.issuer}/authorize?"), query(url, "code_challenge_method") == "S256",
        query(url, "code_challenge").length == 43, query(url, "nonce").nonEmpty,
        query(url, "state").nonEmpty, query(url, "redirect_uri") == callback,
        res.status.code == 303, location(res) == "/#/jobs",
        c("zs_session")._2.contains("httponly"), c("zs_session")._2.contains("samesite=lax"),
        !c("zs_session")._2.contains("secure"), !c("zs_csrf")._2.contains("httponly"),
        c("zs_login")._1.isEmpty,
        me.email.contains("ana@example.com"), me.kind == "user", me.orgRole.contains(Operator),
        jobs == 200, audit.records.map(r => (r.actor, r.result)) == List(("ana@example.com", "ok")))
    },
    test("changes made with a session need its CSRF token") {
      for
        p      <- FakeOidc.start
        _      <- p.behave.set(Misbehave(groups = List("ops")))
        a      <- ssoApp(p)
        s      <- login(a, p).map(session)
        none   <- code(a.routes, withSession(json("/jobs", enqueueBody()), s))
        wrong  <- code(a.routes,
                    withSession(json("/jobs", enqueueBody()), s).addHeader("X-CSRF-Token", "x"))
        right  <- code(a.routes, withSession(json("/jobs", enqueueBody()), s, csrf = true))
        read   <- code(a.routes, withSession(Request.get("/jobs"), s))
        // A bearer key in the same request is not a cookie: no CSRF token needed.
        keyed  <- code(a.routes, post("/jobs", envKey, enqueueBody()))
      yield assertTrue(none == 403, wrong == 403, right == 200, read == 200, keyed == 200)
    },
    test("a viewer by domain may read but not change; a project grant from an admin adds a role") {
      for
        p      <- FakeOidc.start
        a      <- ssoApp(p)
        s      <- login(a, p).map(session)
        denied <- code(a.routes, withSession(json("/jobs", enqueueBody()), s, csrf = true))
        _      <- code(a.routes, put("/auth/users/ana@example.com", envKey,
                    UserChange(List(Grant(Operator, Some("shop")))).toJson))
        shop   <- code(a.routes,
                    withSession(json("/projects/shop/jobs", enqueueBody()), s, csrf = true))
        other  <- code(a.routes, withSession(json("/jobs", enqueueBody()), s, csrf = true))
      yield assertTrue(denied == 403, shop == 200, other == 403)
    },
    test("a wrong state, a missing login cookie or a provider error ends the login") {
      for
        p      <- FakeOidc.start
        a      <- ssoApp(p)
        st3 <- start(a)
        (url, cookie) = st3
        back   <- authorize(p, url)
        forged  = back.replaceAll("state=[^&]*", "state=forged")
        r1     <- finish(a, forged, cookie)
        r2     <- a.routes.runZIO(
                    Request.get(URL.decode(back.drop("http://localhost:8080".length)).toOption.get))
        r3     <- finish(a, "http://localhost:8080/auth/callback?error=access_denied&state=x",
                    cookie)
        r4     <- finish(a, back, cookie.dropRight(4) + "AAAA")
      yield assertTrue(List(r1, r2, r3, r4).forall(r =>
        r.status.code == 401 && !cookies(r).contains("zs_session")))
    },
    test("PKCE: a code from another login is refused by the provider (code injection)") {
      for
        p       <- FakeOidc.start
        a       <- ssoApp(p)
        st4 <- start(a)
        (urlA, cookieA) = st4
        st5 <- start(a)
        (urlB, _) = st5
        backB   <- authorize(p, urlB)
        stateA   = query(urlA, "state")
        injected = backB.replaceAll("state=[^&]*", s"state=$stateA")
        res     <- finish(a, injected, cookieA)
        text    <- res.body.asString
      yield assertTrue(res.status.code == 401, text.contains("400"),
        !cookies(res).contains("zs_session"))
    },
    test("tokens with another nonce, audience, signer, a past expiry or alg none are refused") {
      for
        p     <- FakeOidc.start
        a     <- ssoApp(p)
        codes <- ZIO.foreach(List(
                   Misbehave(nonce = Some("other")), Misbehave(audience = Some("someone-else")),
                   Misbehave(otherSigner = true), Misbehave(expiresIn = -600),
                   Misbehave(algNone = true),
                   Misbehave(emailVerified = Some(false)))) { b =>
                   p.behave.set(b) *>
                     login(a, p).map(r => (r.status.code, cookies(r).contains("zs_session")))
                 }
      yield assertTrue(codes.forall(_ == (401, false)))
    },
    test("someone the mapping gives no role, or a disabled user, can not sign in") {
      for
        p       <- FakeOidc.start
        a       <- ssoApp(p)
        _       <- p.behave.set(Misbehave(email = "eve@elsewhere.org"))
        stranger <- login(a, p)
        _       <- p.behave.set(Misbehave())
        _       <- code(a.routes, put("/auth/users/ana@example.com", envKey,
                     UserChange(Nil, disabled = true).toJson))
        disabled <- login(a, p)
        text    <- stranger.body.asString
      yield assertTrue(stranger.status.code == 401, text.contains("no role"),
        disabled.status.code == 401)
    },
    test("signing out needs the CSRF token, clears the cookies and ends the session") {
      for
        p      <- FakeOidc.start
        a      <- ssoApp(p)
        s      <- login(a, p).map(session)
        forced <- code(a.routes, withSession(Request.post("/auth/logout", Body.empty), s))
        out    <- a.routes.runZIO(
                    withSession(Request.post("/auth/logout", Body.empty), s, csrf = true))
        text   <- out.body.asString
        again  <- code(a.routes, withSession(Request.get("/jobs"), s))
        _      <- a.sec.audit.flush
        audit  <- a.sec.audit.query(AuditFilter(action = Some("auth.logout")))
      yield assertTrue(forced == 403, out.status.code == 200, cookies(out)("zs_session")._1.isEmpty,
        text.contains(s"${p.issuer}/logout"), again == 401, audit.records.size == 1)
    },
    test("a session expires; a changed cookie is not accepted; an admin can end all sessions") {
      for
        p       <- FakeOidc.start
        a       <- ssoApp(p)
        sessions = a.sec.sessions.get
        now      = java.lang.System.currentTimeMillis
        old      = sessions.seal(Session("s1", "ana@example.com", "Ana", Nil, now - 10000, now - 1))
        expired <- code(a.routes, Request.get("/jobs").addHeader("Cookie", s"zs_session=$old"))
        s       <- login(a, p).map(session)
        changed <- code(a.routes,
                     Request.get("/jobs").addHeader("Cookie", s"zs_session=${s._1.reverse}"))
        before  <- code(a.routes, withSession(Request.get("/jobs"), s))
        _       <- code(a.routes, post("/auth/users/ana@example.com/revoke-sessions", envKey))
        after   <- code(a.routes, withSession(Request.get("/jobs"), s))
      yield assertTrue(expired == 401, changed == 401, before == 200, after == 401)
    },
    test("cookies are Secure behind https; the login only returns to paths on this server") {
      for
        p   <- FakeOidc.start
        a   <- ssoApp(p, publicUrl = "https://jobs.example.com")
        res <- login(a, p)
      yield assertTrue(cookies(res)("zs_session")._2.contains("secure"),
        OidcRoutes.safeReturn(Some("//evil.example")) == "/",
        OidcRoutes.safeReturn(Some("https://evil.example")) == "/",
        OidcRoutes.safeReturn(Some("/\\evil.example")) == "/",
        OidcRoutes.safeReturn(Some("/#/jobs?status=Failed")) == "/#/jobs?status=Failed")
    },
    test("with SSO off nothing changes: no login, keys work, the sign-in page knows") {
      for
        a      <- app()
        login  <- code(a.routes, Request.get("/auth/login"))
        cfg    <- body(a.routes, Request.get("/auth/config")).flatMap(r => as[AuthConfig](r._2))
        jobs   <- code(a.routes, get("/jobs", envKey))
      yield assertTrue(login == 404, !cfg.sso, !cfg.open, jobs == 200)
    },
    test("the configuration: mapping syntax, https issuers, a short session secret is refused") {
      val env = Map(
        "ZSTRAWBERRIES_SSO_ISSUER" -> "https://login.example.com",
        "ZSTRAWBERRIES_SSO_CLIENT_ID" -> "zs",
        "ZSTRAWBERRIES_SSO_ROLES" -> "@acme.com=viewer; group:ops=operator:shop; bo@acme.com=admin")
      val good  = SecurityConfig.from(env.get, Set.empty, 8080, "single")
      val plain = env + ("ZSTRAWBERRIES_SSO_ISSUER" -> "http://login.example.com")
      val http  = SecurityConfig.from(plain.get,
        Set.empty, 8080, "single")
      val short = SecurityConfig.from((env + ("ZSTRAWBERRIES_SESSION_SECRET" -> "short")).get,
        Set.empty, 8080, "x")
      val bad   = RoleMapping.parse("@acme.com=boss")
      val roles = good.toOption.get.sso.get.roles
      assertTrue(good.isRight, http.isLeft, short.isLeft, bad.isLeft,
        RoleMapping.grants(roles, "Bo@Acme.com", Nil).toSet == Set(Grant(Viewer), Grant(Admin)),
        RoleMapping.grants(roles, "x@other.org", List("ops")) ==
          List(Grant(Operator, Some("shop"))),
        good.toOption.get.sso.get.redirectUrl == "http://localhost:8080/auth/callback")
    }
  ).provideSome[Scope](Client.default) @@ TestKit.aspects @@ TestAspect.sequential
