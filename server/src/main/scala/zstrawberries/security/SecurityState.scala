// The replicated access control state: API keys (hashed), SSO users with their grants, the
// settings, revoked sessions and the audit log. It only changes through SecurityChange, and
// `applyChange` is a pure function of the state and the change (times come from the change),
// so every cluster node that applies the same changes in the same order has the same state,
// audit hashes included. A single server keeps the changes in <data dir>/security.
package zstrawberries.security

import zio.json.*
import zstrawberries.model.*

/** An API key as stored: its public info and the SHA-256 of its token, never the token. */
final case class StoredKey(
    info: ApiKeyInfo,
    hash: String,
    previousHash: Option[String] = None // the token before a rotation, while its grace lasts
) derives JsonCodec

enum SecurityChange derives JsonCodec:
  case KeyPut(key: StoredKey)                       // created, rotated or changed
  case KeyRevoked(id: String, at: Long, by: String)
  case UserPut(user: UserInfo)
  case UserRemoved(email: String)
  case SettingsPut(settings: SecuritySettings)
  case SessionRevoked(id: String, until: Long, at: Long) // a signed-out SSO session
  case AuditAppended(entries: List[AuditRecord])     // linked into the chain when applied

final case class SecurityState(
    keys: Map[String, StoredKey] = Map.empty,
    users: Map[String, UserInfo] = Map.empty,
    settings: SecuritySettings = SecuritySettings(),
    revoked: Map[String, Long] = Map.empty, // session id -> until when it would have been valid
    audit: Vector[AuditRecord] = Vector.empty,
    anchor: String = AuditChain.genesis,    // the hash before the first kept record
    nextSeq: Long = 1,
    problem: Option[String] = None          // a break in the chain found while loading
) derives JsonCodec:
  def head: String = audit.lastOption.map(_.hash).getOrElse(anchor)

  def verify: AuditVerification = AuditChain.verify(audit, anchor)

object SecurityState:
  val empty: SecurityState = SecurityState()

  private val day = 24L * 60 * 60 * 1000

  def applyChange(s: SecurityState, change: SecurityChange): SecurityState = change match
    case SecurityChange.KeyPut(k)     => s.copy(keys = s.keys + (k.info.id -> k))
    case SecurityChange.KeyRevoked(id, at, by) =>
      s.copy(keys = s.keys.updatedWith(id)(_.map(k =>
        k.copy(info = k.info.copy(revokedAt = Some(at), revokedBy = Some(by))))))
    case SecurityChange.UserPut(u)    => s.copy(users = s.users + (u.email -> u))
    case SecurityChange.UserRemoved(e) => s.copy(users = s.users - e)
    case SecurityChange.SettingsPut(v) => s.copy(settings = clean(v))
    case SecurityChange.SessionRevoked(id, until, at) =>
      s.copy(revoked = s.revoked.filter(_._2 > at) + (id -> until))
    case SecurityChange.AuditAppended(entries) => entries.foldLeft(s)(append)

  /** Links one entry after the newest record, then drops what retention no longer keeps. */
  def append(s: SecurityState, entry: AuditRecord): SecurityState =
    val linked = AuditChain.link(entry, s.nextSeq, s.head)
    prune(s.copy(audit = s.audit :+ linked, nextSeq = s.nextSeq + 1), entry.at)

  /** Adds a record read back from disk, checking that it follows the chain. A record that
    * does not is kept (it is evidence), and the first break is remembered. */
  def restore(s: SecurityState, r: AuditRecord): SecurityState =
    val broken = s.problem.orElse(AuditChain.problemWith(r, s.head, s.nextSeq))
    prune(s.copy(audit = s.audit :+ r, nextSeq = r.seq + 1, problem = broken), r.at)

  private def prune(s: SecurityState, now: Long): SecurityState =
    val oldest  = now - s.settings.auditRetentionDays.toLong * day
    val tooOld  = s.audit.indexWhere(_.at >= oldest) match
      case -1 => s.audit.size
      case n  => n
    val drop    = tooOld max (s.audit.size - s.settings.auditMaxRecords)
    if drop <= 0 then s
    else s.copy(audit = s.audit.drop(drop), anchor = s.audit(drop - 1).hash)

  private def clean(v: SecuritySettings): SecuritySettings =
    v.copy(auditRetentionDays = v.auditRetentionDays.max(1).min(36500),
      auditMaxRecords = v.auditMaxRecords.max(100).min(10000000))
