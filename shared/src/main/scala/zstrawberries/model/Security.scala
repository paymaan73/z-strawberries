// Access control and audit shapes of the HTTP API (shared with the dashboard and clients):
// roles and grants, API keys as named principals, SSO users, security settings, the audit
// log and what a caller may do. See docs/security.md.
package zstrawberries.model

import zio.json.*
import zio.schema.*

/** What a principal may do. Viewer, Operator and Admin each include the ones before it.
  * Worker stands apart: it may only lease and run the jobs of external queues (pull workers,
  * docs/workers.md); operators and admins may do that too, viewers may not. */
enum Role derives JsonCodec, Schema:
  case Viewer   // read everything it can see
  case Operator // viewer + retry, stop, pause, quiet, drain, enqueue
  case Admin    // operator + manage projects, queues, keys, users and settings
  case Worker   // lease, heartbeat, complete and fail jobs; list the pull workers

object Role:
  def parse(text: String): Option[Role] =
    values.find(_.toString.equalsIgnoreCase(text.trim))

  extension (role: Role)
    /** True when this role may do what `other` may do. */
    def covers(other: Role): Boolean =
      (role, other) match
        case (Worker, _) => other == Worker
        case (_, Worker) => role == Operator || role == Admin
        case _           => role.ordinal >= other.ordinal
    /** The order in which one role is "higher" than another, for showing one role of many:
      * Worker is the lowest, since it may read nothing. */
    def rank: Int = if role == Worker then -1 else role.ordinal
    def label: String = role.toString.toLowerCase

/** A role in the whole organization (project None) or in one project. */
final case class Grant(role: Role, project: Option[String] = None) derives JsonCodec, Schema

/** An API key as the API shows it. The secret is never shown again after creation. */
final case class ApiKeyInfo(
    id: String,
    name: String,
    prefix: String,              // the start of the token, to recognize it ("zsk_1a2b3c4d5e6f")
    grants: List[Grant],
    createdAt: Long,
    createdBy: String,
    rotatedAt: Option[Long] = None,
    expiresAt: Option[Long] = None,
    revokedAt: Option[Long] = None,
    revokedBy: Option[String] = None,
    previousValidUntil: Option[Long] = None // after a rotation with a grace period
) derives JsonCodec, Schema

final case class NewApiKey(
    name: String,
    grants: List[Grant],
    expiresInDays: Option[Int] = None
) derives JsonCodec, Schema

/** A rotation: a new secret for the same key. graceSeconds keeps the old one valid a while. */
final case class RotateApiKey(graceSeconds: Option[Int] = None) derives JsonCodec, Schema

/** The answer to a creation or rotation: the only time the token is shown. */
final case class CreatedApiKey(key: ApiKeyInfo, token: String) derives JsonCodec, Schema

/** A person who signs in with SSO, with grants given by an admin (on top of the mapping). */
final case class UserInfo(
    email: String,
    grants: List[Grant] = Nil,
    disabled: Boolean = false,
    updatedAt: Long = 0,
    updatedBy: String = "",
    sessionsValidAfter: Long = 0 // sessions started before this are no longer accepted
) derives JsonCodec, Schema

final case class UserChange(grants: List[Grant] = Nil, disabled: Boolean = false)
    derives JsonCodec, Schema

/** Settings an admin changes at run time; replicated to every node of a cluster. */
final case class SecuritySettings(
    auditReads: Boolean = false,    // also audit reads (GET), not only changes
    auditRetentionDays: Int = 90,   // older audit records are dropped
    auditMaxRecords: Int = 100000   // at most this many are kept
) derives JsonCodec, Schema

/** One audited action. `prevHash` and `hash` chain every record to the one before it. */
final case class AuditRecord(
    seq: Long,
    at: Long,
    actor: String,       // key name, user email, env-key-<fingerprint>, anonymous
    actorKind: String,   // key, env-key, user, anonymous, server
    role: String,        // the role the actor had for this action ("" when unknown)
    action: String,      // e.g. jobs.retry, keys.create, auth.login
    method: String,
    path: String,
    target: String,      // what was acted on: a job id, a key id, a queue
    project: String,     // "" for organization-wide actions
    result: String,      // ok, denied, error
    status: Int,
    ip: String,
    requestId: String,
    node: String,
    detail: String = "",
    prevHash: String = "",
    hash: String = ""
) derives JsonCodec, Schema

final case class AuditPage(
    records: List[AuditRecord],
    total: Int,          // records matching the filters
    kept: Int,           // records kept in the log
    oldestSeq: Long,
    newestSeq: Long
) derives JsonCodec, Schema

/** The result of checking the hash chain. Keep `head` elsewhere to detect a rewrite. */
final case class AuditVerification(
    ok: Boolean,
    checked: Long,
    firstSeq: Long,
    lastSeq: Long,
    anchor: String,      // the hash before the first kept record (older ones were dropped)
    head: String,        // the hash of the newest record
    problem: Option[String] = None
) derives JsonCodec, Schema

/** Who the caller is and what it may do. */
final case class Whoami(
    authenticated: Boolean,
    open: Boolean,          // no access control is configured: everyone is admin
    name: String,
    kind: String,           // key, env-key, user, anonymous
    email: Option[String] = None,
    grants: List[Grant] = Nil,
    orgRole: Option[Role] = None,
    expiresAt: Option[Long] = None,
    sso: Boolean = false    // SSO login is configured on this server
) derives JsonCodec, Schema

/** What the sign-in page needs to know; public. */
final case class AuthConfig(
    open: Boolean,
    sso: Boolean,
    ssoName: String = "",
    keys: Boolean = true
) derives JsonCodec, Schema
