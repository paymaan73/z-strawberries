// The access control and audit API described as data, like api/Endpoints (OpenAPI is
// generated from both). Every call here needs an admin of the organization, except
// GET /auth/me (anyone signed in) and GET /auth/config (public).
package zstrawberries.security

import zio.http.*
import zio.http.codec.*
import zio.http.endpoint.*
import zstrawberries.model.*
import zstrawberries.model.ApiError.*

object SecurityEndpoints:
  private val notFound   = HttpCodec.error[NotFound](Status.NotFound)
  private val badRequest = HttpCodec.error[BadRequest](Status.BadRequest)
  private val conflict   = HttpCodec.error[Conflict](Status.Conflict)

  // Unreadable requests answer 400 {"message": ...}, as in api/Endpoints.
  private val unreadable: HttpCodec[HttpCodecType.ResponseType, HttpCodecError] =
    HttpCodec.error[BadRequest](Status.BadRequest)
      .transform[HttpCodecError](b => HttpCodecError.CustomError("BadRequest", b.message))(e =>
        BadRequest(zstrawberries.api.RequestErrors.explain(e)))

  private def endpoint[A](route: RoutePattern[A]) =
    zio.http.endpoint.Endpoint(route).outCodecError(unreadable)

  val whoami =
    endpoint(Method.GET / "auth" / "me").out[Whoami] ??
      Doc.p("Who the caller is: its name, kind (key, env-key, user, anonymous), grants and " +
        "role in the organization. `open` is true when no access control is configured.")

  val authConfig =
    endpoint(Method.GET / "auth" / "config").out[AuthConfig] ??
      Doc.p("Public: whether the server is open, and whether SSO login is on (sign-in page).")

  val listKeys =
    endpoint(Method.GET / "auth" / "keys").out[List[ApiKeyInfo]] ??
      Doc.p("Every named API key, revoked ones included, newest first. Secrets are never shown.")

  val createKey =
    endpoint(Method.POST / "auth" / "keys")
      .in[NewApiKey]
      .out[CreatedApiKey]
      .outErrors[ApiError](badRequest, notFound, conflict)
      ?? Doc.p("Create a named API key with grants (role viewer, operator or admin, for the " +
        "organization or one project) and an optional expiry. The token is in the answer and " +
        "is shown only this once; the server keeps only its SHA-256.")

  val getKey =
    endpoint(Method.GET / "auth" / "keys" / string("id"))
      .out[ApiKeyInfo]
      .outErrors[ApiError](notFound, badRequest)
      ?? Doc.p("One API key.")

  val rotateKey =
    endpoint(Method.POST / "auth" / "keys" / string("id") / "rotate")
      .in[RotateApiKey]
      .out[CreatedApiKey]
      .outErrors[ApiError](notFound, conflict, badRequest)
      ?? Doc.p("A new token for the same key (same name and grants). The old token stops " +
        "working at once, or after graceSeconds (at most 7 days) so clients can switch.")

  val revokeKey =
    endpoint(Method.DELETE / "auth" / "keys" / string("id"))
      .out[ApiKeyInfo]
      .outErrors[ApiError](notFound, conflict)
      ?? Doc.p("Revoke a key: it stops working at once, on every node. It stays listed.")

  val listUsers =
    endpoint(Method.GET / "auth" / "users").out[List[UserInfo]] ??
      Doc.p("SSO users with grants given here (on top of ZSTRAWBERRIES_SSO_ROLES) or disabled.")

  val putUser =
    endpoint(Method.PUT / "auth" / "users" / string("email"))
      .in[UserChange]
      .out[UserInfo]
      .outErrors[ApiError](badRequest, notFound, conflict)
      ?? Doc.p("Give an SSO user grants, or disable them (their sessions stop working at once).")

  val removeUser =
    endpoint(Method.DELETE / "auth" / "users" / string("email"))
      .out[Ack]
      .outErrors[ApiError](notFound, conflict)
      ?? Doc.p("Remove the grants given here; ZSTRAWBERRIES_SSO_ROLES still applies.")

  val revokeSessions =
    endpoint(Method.POST / "auth" / "users" / string("email") / "revoke-sessions")
      .out[UserInfo]
      .outErrors[ApiError](badRequest, conflict)
      ?? Doc.p("End every session of this user now; they must sign in again.")

  val getSettings =
    endpoint(Method.GET / "auth" / "settings").out[SecuritySettings] ??
      Doc.p("Audit settings: whether reads are audited too, and how long records are kept.")

  val putSettings =
    endpoint(Method.PUT / "auth" / "settings")
      .in[SecuritySettings]
      .out[SecuritySettings]
      .outErrors[ApiError](badRequest, conflict)
      ?? Doc.p("Change the audit settings (replicated to every node).")

  val audit =
    endpoint(Method.GET / "audit")
      .query(HttpCodec.query[String]("actor").optional)
      .query(HttpCodec.query[String]("action").optional)
      .query(HttpCodec.query[String]("project").optional)
      .query(HttpCodec.query[String]("result").optional)
      .query(HttpCodec.query[Long]("from").optional)
      .query(HttpCodec.query[Long]("to").optional)
      .query(HttpCodec.query[String]("q").optional)
      .query(HttpCodec.query[Long]("before").optional)
      .query(HttpCodec.query[Int]("limit").optional)
      .out[AuditPage]
      ?? Doc.p("Audit records, newest first. Filters: actor, action (an action, or its start " +
        "ending in '.', like jobs.), project, result (ok, denied, error), from and to (epoch " +
        "millis), q (text in the target, path, detail or request id), before (a sequence " +
        "number, for the next page), limit (default 100, at most 1000). GET /audit/export " +
        "takes the same filters and answers JSON lines, oldest first.")

  val verify =
    endpoint(Method.GET / "audit" / "verify").out[AuditVerification] ??
      Doc.p("Check the audit log's hash chain. `head` is the newest hash: keep it elsewhere " +
        "to detect a rewrite of the whole log later.")

  val all = List(whoami, authConfig, listKeys, createKey, getKey, rotateKey, revokeKey,
    listUsers, putUser, removeUser, revokeSessions, getSettings, putSettings, audit, verify)
