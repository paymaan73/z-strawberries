// Access control put together: the configuration, the replicated state, the audit log and,
// with SSO, the session sealing and the OpenID Connect client. Main builds one and puts the
// protected routes behind Access.protect; the public routes (`public`) stay outside.
package zstrawberries.security

import zio.*
import zio.http.*
import zstrawberries.model.*

final class Security(
    val config: SecurityConfig,
    val store: SecurityStore,
    val audit: AuditLog,
    val sessions: Option[Sessions],
    val oidc: Option[Oidc],
    val internalKey: Option[String] // for this server's calls to itself when it has no env key
):
  private val markKey = serverKey.map(k =>
    Crypto.derive(k.getBytes(java.nio.charset.StandardCharsets.UTF_8), "z-strawberries forward"))

  /** The key this server uses for its own calls (console, other cluster nodes). */
  def serverKey: Option[String] = config.envKeys.toList.sorted.headOption.orElse(internalKey)

  /** Proof that a node forwarded a request it has already audited. */
  def forwardMark(requestId: String): Option[String] =
    markKey.map(k => Crypto.base64Url(Crypto.hmac(k, s"forward:$requestId")))

  /** An SSO user's grants: from ZSTRAWBERRIES_SSO_ROLES and from an admin (users page). */
  def grantsOf(email: String, groups: List[String], st: SecurityState): List[Grant] =
    (RoleMapping.grants(config.sso.toList.flatMap(_.roles), email, groups) ++
      st.users.get(email.toLowerCase).toList.flatMap(_.grants)).distinct

  def authConfig: AuthConfig =
    AuthConfig(config.open, config.sso.isDefined, config.sso.fold("")(_.name))

  def whoami(p: Principal): Whoami =
    Whoami(authenticated = p.kind != "anonymous" || config.open, open = config.open,
      name = p.name, kind = p.kind, email = p.email, grants = p.grants, orgRole = p.orgRole,
      expiresAt = p.expiresAt, sso = config.sso.isDefined)

  /** The routes that need no caller: SSO login and the sign-in page's settings. */
  def public: Routes[Any, Response] = OidcRoutes.routes(this) ++ SecurityRoutes.config(this)

  /** Routes outside the access check that verify a signature themselves (the Slack app).
    * Each must have a Signed entry in Permissions, or the server refuses to start. */
  def signed[R](routes: Routes[R, Response]): Routes[R, Response] =
    val missing = Permissions.unsigned(routes)
    if missing.nonEmpty then throw IllegalStateException(
      s"public routes without a Signed permission entry: ${missing.mkString(", ")}")
    routes

  /** The protected access control and audit routes. */
  def routes(projects: UIO[Set[String]]): Routes[Any, Response] =
    SecurityRoutes.routes(this, projects)

  def protect[R](routes: Routes[R, Response]): Routes[R, Response] = Access.protect(this)(routes)

object Security:
  val serverPrincipal: Principal = Principal("server", "server", "server", List(Grant(Role.Admin)))

  /** `cluster`: the nodes must share the session secret and call each other with an env key. */
  def make(config: SecurityConfig, store: SecurityStore, client: Client, dataDir: String,
      cluster: Boolean, cipher: zstrawberries.store.LineCipher = zstrawberries.store.LineCipher.off)
      : ZIO[Scope, Throwable, Security] =
    for
      _        <- ZIO.when(cluster && config.sso.isDefined && config.envKeys.isEmpty)(ZIO.fail(
                    IllegalArgumentException("cluster mode with SSO: set ZSTRAWBERRIES_API_KEYS " +
                      "too (the nodes call each other with it)")))
      ssoNoSecret = cluster && config.sso.isDefined && config.sessionSecret.isEmpty
      _        <- ZIO.when(ssoNoSecret)(ZIO.fail(
                    IllegalArgumentException("cluster mode with SSO: set " +
                      "ZSTRAWBERRIES_SESSION_SECRET to the same value on every node")))
      audit    <- AuditLog.make(store)
      sessions <- ZIO.foreach(config.sso)(_ =>
                    Sessions.secret(config.sessionSecret, dataDir, cipher)
                      .map(Sessions(_, config.sessionHours, config.secureCookies)))
      oidc     <- ZIO.foreach(config.sso)(Oidc.make(_, client))
      internal  = Option.when(!config.open && config.envKeys.isEmpty)(Crypto.randomToken(32))
      sec       = Security(config, store, audit, sessions, oidc, internal)
      _        <- ZIO.logInfo(describe(sec))
    yield sec

  private def describe(sec: Security): String =
    val c = sec.config
    if c.open then "access control: off (no API keys, no SSO): everyone is admin"
    else s"access control: on; ${c.envKeys.size} server key(s) (admin), named keys from the " +
      s"replicated store, SSO ${c.sso.fold("off")(s => s"on (${s.name}, ${s.issuer})")}"
