// Who makes a request: a named API key, one of the server's own keys (ZSTRAWBERRIES_API_KEYS,
// always admin), an SSO user, or anyone at all when no access control is configured. Its
// grants say what it may do, in the whole organization or in single projects.
package zstrawberries.security

import zstrawberries.model.{Grant, Role}
import zstrawberries.model.Role.{covers, rank}

final case class Principal(
    id: String,           // stable: key id, user email, env-key-<fingerprint>, anonymous
    name: String,         // for people: the key's name, the user's name or email
    kind: String,         // key, env-key, user, anonymous
    grants: List[Grant],
    email: Option[String] = None,
    session: Option[Session] = None, // set for SSO users: CSRF checks and logout need it
    expiresAt: Option[Long] = None
):
  /** The role in the whole organization, if any. */
  def orgRole: Option[Role] = best(grants.filter(_.project.isEmpty))

  /** The role in one project: its own grant or the organization's, whichever is higher. */
  def roleIn(project: String): Option[Role] =
    best(grants.filter(g => g.project.isEmpty || g.project.contains(project)))

  /** May it see this project at all? */
  def sees(project: String): Boolean = roleIn(project).isDefined

  /** Any grant that applies here covers the role (Worker is not covered by Viewer, so one
    * grant of each is not the same as the higher one). */
  def may(role: Role, project: Option[String]): Boolean =
    grants.filter(g => g.project.isEmpty || project.exists(g.project.contains))
      .exists(_.role.covers(role))

  /** Does it hold this role somewhere (the organization or any project)? */
  def anywhere(role: Role): Boolean = grants.exists(_.role.covers(role))

  /** The audit's word for its role here. */
  def roleLabel(project: Option[String]): String =
    project.fold(orgRole)(roleIn).orElse(best(grants)).fold("")(_.toString.toLowerCase)

  private def best(gs: List[Grant]): Option[Role] = gs.map(_.role).maxByOption(_.rank)

object Principal:
  private val admin = List(Grant(Role.Admin))

  /** Everyone, on a server without access control: admin, as it always was. */
  val anonymous: Principal = Principal("anonymous", "anonymous", "anonymous", admin)

  /** A key of ZSTRAWBERRIES_API_KEYS. Named by a short fingerprint, never by the key. */
  def envKey(key: String): Principal =
    val id = s"env-key-${Crypto.sha256Hex(key).take(8)}"
    Principal(id, id, "env-key", admin)
