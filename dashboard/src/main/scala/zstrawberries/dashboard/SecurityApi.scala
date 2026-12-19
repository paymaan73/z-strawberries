// The access control and audit calls of the dashboard (docs/security.md), and who the person
// using the dashboard is: `me` is asked once per page load and decides which links show.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import scala.scalajs.js.URIUtils.encodeURIComponent
import zio.json.*
import zstrawberries.model.*
import zstrawberries.model.Role.covers

object SecurityApi:
  def config: EventStream[Reply[AuthConfig]] = Http.get("/auth/config")

  /** Who signed in; None until the server answered (or when it could not). */
  val me: Signal[Option[Whoami]] =
    Http.get[Whoami]("/auth/me").map(_.toOption).startWith(None)

  /** True for admins of the organization: the Admin and Audit pages are theirs. */
  val isAdmin: Signal[Boolean] = me.map(_.exists(_.orgRole.exists(_.covers(Role.Admin))))

  def keys: EventStream[Reply[List[ApiKeyInfo]]] = Http.get("/auth/keys")
  def createKey(req: NewApiKey): EventStream[Reply[CreatedApiKey]] =
    Http.post("/auth/keys", req.toJson)
  def rotateKey(id: String, graceSeconds: Int): EventStream[Reply[CreatedApiKey]] =
    Http.post(s"/auth/keys/${encodeURIComponent(id)}/rotate",
      RotateApiKey(Some(graceSeconds)).toJson)
  def revokeKey(id: String): EventStream[Reply[ApiKeyInfo]] =
    Http.delete(s"/auth/keys/${encodeURIComponent(id)}")

  def users: EventStream[Reply[List[UserInfo]]] = Http.get("/auth/users")
  def putUser(email: String, change: UserChange): EventStream[Reply[UserInfo]] =
    Http.put(s"/auth/users/${encodeURIComponent(email)}", change.toJson)
  def removeUser(email: String): EventStream[Reply[Ack]] =
    Http.delete(s"/auth/users/${encodeURIComponent(email)}")
  def revokeSessions(email: String): EventStream[Reply[UserInfo]] =
    Http.post(s"/auth/users/${encodeURIComponent(email)}/revoke-sessions", "")

  def settings: EventStream[Reply[SecuritySettings]] = Http.get("/auth/settings")
  def putSettings(s: SecuritySettings): EventStream[Reply[SecuritySettings]] =
    Http.put("/auth/settings", s.toJson)

  /** The audit filters as a query string ("" or "?actor=..&action=.."). */
  def query(filters: List[(String, String)]): String =
    val kept = filters.filter(_._2.trim.nonEmpty).map((k, v) => s"$k=${encodeURIComponent(v.trim)}")
    if kept.isEmpty then "" else kept.mkString("?", "&", "")

  def audit(query: String): EventStream[Reply[AuditPage]] = Http.get(s"/audit$query")
  def verify: EventStream[Reply[AuditVerification]] = Http.get("/audit/verify")

  /** "admin", "operator in shop", "viewer, admin in shop". */
  def grantsText(grants: List[Grant]): String =
    if grants.isEmpty then "no role"
    else grants.map(g => g.role.toString.toLowerCase + g.project.fold("")(p => s" in $p"))
      .mkString(", ")
