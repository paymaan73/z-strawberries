// Access control settings from environment variables. Without API keys and without SSO the
// server is open, as it always was. See docs/security.md and docs/operations.md.
package zstrawberries.security

import zstrawberries.model.{Grant, Role}

/** OpenID Connect login for the dashboard. */
final case class SsoConfig(
    issuer: String,
    clientId: String,
    clientSecret: Option[String], // never logged
    redirectUrl: String,
    scopes: String,
    name: String,                 // shown on the sign-in button: Google, Okta...
    groupsClaim: String,
    emailClaim: String,
    roles: List[RoleMapping.Entry]
)

final case class SecurityConfig(
    envKeys: Set[String],
    sso: Option[SsoConfig],
    publicUrl: String,                // as browsers see the server; https makes cookies Secure
    sessionSecret: Option[Array[Byte]], // ZSTRAWBERRIES_SESSION_SECRET; never logged
    sessionHours: Int,
    trustProxy: Boolean,              // take the client address from X-Forwarded-For
    node: String
):
  /** No keys and no SSO: everyone may do everything, as before access control existed. */
  def open: Boolean = envKeys.isEmpty && sso.isEmpty

  def secureCookies: Boolean = publicUrl.startsWith("https://")

object SecurityConfig:
  def from(env: String => Option[String], envKeys: Set[String], port: Int, node: String)
      : Either[String, SecurityConfig] =
    def get(name: String): Option[String] = env(name).map(_.trim).filter(_.nonEmpty)
    def secret(name: String): Option[String] =
      get(name).orElse(get(s"${name}_FILE").map(readFile))
    def flag(name: String) =
      get(name).map(_.toLowerCase).exists(Set("on", "true", "yes", "1"))
    val publicUrl = get("ZSTRAWBERRIES_PUBLIC_URL").getOrElse(s"http://localhost:$port")
      .stripSuffix("/")
    val sessionSecret = secret("ZSTRAWBERRIES_SESSION_SECRET")
    for
      _     <- sessionSecret.filter(_.length < 32).map(_ =>
                 "ZSTRAWBERRIES_SESSION_SECRET must be at least 32 characters").toLeft(())
      roles <- RoleMapping.parse(get("ZSTRAWBERRIES_SSO_ROLES").getOrElse(""))
      sso   <- get("ZSTRAWBERRIES_SSO_ISSUER") match
                 case None => Right(None)
                 case Some(issuer) =>
                   for
                     client <- get("ZSTRAWBERRIES_SSO_CLIENT_ID")
                                 .toRight("ZSTRAWBERRIES_SSO_CLIENT_ID is needed for SSO")
                     _      <- Oidc.checkIssuer(issuer)
                   yield Some(SsoConfig(
                     issuer = issuer.stripSuffix("/"),
                     clientId = client,
                     clientSecret = secret("ZSTRAWBERRIES_SSO_CLIENT_SECRET"),
                     redirectUrl = get("ZSTRAWBERRIES_SSO_REDIRECT_URL")
                       .getOrElse(s"$publicUrl/auth/callback"),
                     scopes = get("ZSTRAWBERRIES_SSO_SCOPES").getOrElse("openid email profile"),
                     name = get("ZSTRAWBERRIES_SSO_NAME").getOrElse("SSO"),
                     groupsClaim = get("ZSTRAWBERRIES_SSO_GROUPS_CLAIM").getOrElse("groups"),
                     emailClaim = get("ZSTRAWBERRIES_SSO_EMAIL_CLAIM").getOrElse("email"),
                     roles = roles))
    yield SecurityConfig(
      envKeys = envKeys,
      sso = sso,
      publicUrl = publicUrl,
      sessionSecret = sessionSecret.map(_.getBytes(java.nio.charset.StandardCharsets.UTF_8)),
      sessionHours = get("ZSTRAWBERRIES_SESSION_HOURS").flatMap(_.toIntOption)
        .map(_.max(1).min(24 * 30)).getOrElse(8),
      trustProxy = flag("ZSTRAWBERRIES_TRUST_PROXY"),
      node = node)

  private def readFile(path: String): String =
    val source = scala.io.Source.fromFile(path)
    try source.mkString.trim finally source.close()

/** Which SSO users get which role: by email, by email domain or by a group in the ID token.
  * ZSTRAWBERRIES_SSO_ROLES="@acme.com=viewer; group:ops=operator; ana@acme.com=admin;
  * group:shop-team=operator:shop" (the optional :PROJECT limits the grant to one project). */
object RoleMapping:
  enum Match:
    case Email(address: String)
    case Domain(domain: String)
    case Group(name: String)

  final case class Entry(matches: Match, grant: Grant)

  def parse(text: String): Either[String, List[Entry]] =
    val parts = text.split("[;\n]").toList.map(_.trim).filter(_.nonEmpty)
    parts.foldLeft[Either[String, List[Entry]]](Right(Nil)) { (acc, part) =>
      acc.flatMap(done => entry(part).map(done :+ _))
    }

  private def entry(part: String): Either[String, Entry] =
    val at = part.lastIndexOf('=')
    if at <= 0 then Left(s"ZSTRAWBERRIES_SSO_ROLES: '$part' is not WHO=ROLE[:PROJECT]")
    else
      val who  = part.take(at).trim
      val (roleText, project) = part.drop(at + 1).trim.span(_ != ':')
      for
        role <- Role.parse(roleText).toRight(
                  s"ZSTRAWBERRIES_SSO_ROLES: unknown role '$roleText' (viewer, operator, admin)")
        m    <- matcher(who)
      yield Entry(m, Grant(role, Option(project.drop(1).trim).filter(_.nonEmpty)))

  private def matcher(who: String): Either[String, Match] =
    if who.startsWith("group:") && who.length > 6 then Right(Match.Group(who.drop(6)))
    else if who.startsWith("@") && who.length > 1 then Right(Match.Domain(who.drop(1).toLowerCase))
    else if who.contains('@') then Right(Match.Email(who.toLowerCase))
    else Left(s"ZSTRAWBERRIES_SSO_ROLES: '$who' is not an email, @domain or group:NAME")

  /** The grants a signed-in person gets from the mapping. */
  def grants(entries: List[Entry], email: String, groups: List[String]): List[Grant] =
    val lower  = email.toLowerCase
    val domain = lower.dropWhile(_ != '@').drop(1)
    entries.filter(e => e.matches match
      case Match.Email(a)  => a == lower
      case Match.Domain(d) => d == domain
      case Match.Group(g)  => groups.contains(g)
    ).map(_.grant).distinct

  /** The groups worth keeping in a session cookie: only those the mapping names. */
  def relevantGroups(entries: List[Entry], groups: List[String]): List[String] =
    val named = entries.collect { case Entry(Match.Group(g), _) => g }.toSet
    groups.filter(named)
