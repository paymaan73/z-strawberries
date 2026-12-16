// The access control and audit API: who am I, API keys, SSO users, settings, the audit log.
// Access has already checked the role (Permissions); these routes know the caller through
// Access.caller and name what they created for the audit record (Access.note).
package zstrawberries.security

import java.util.concurrent.TimeUnit.MILLISECONDS
import zio.*
import zio.http.*
import zio.json.*
import zstrawberries.model.*
import zstrawberries.model.ApiError.*

object SecurityRoutes:
  private val now = Clock.currentTime(MILLISECONDS)

  /** `projects` lists the projects that exist (grants may only name those). */
  def routes(sec: Security, projects: UIO[Set[String]]): Routes[Any, Response] =
    import SecurityEndpoints.*
    Routes(
      whoami.implement(_ => Access.caller.map(sec.whoami)),
      listKeys.implement(_ =>
        sec.store.state.map(_.keys.values.map(_.info).toList.sortBy(k => -k.createdAt))),
      createKey.implement(req =>
        for
          names  <- projects
          _      <- ZIO.fromEither(ApiKeys.validate(req, names))
          p      <- Access.caller
          t      <- now
          (k, token) = ApiKeys.create(req, p.id, t)
          _      <- sec.store.change(SecurityChange.KeyPut(k))
          _      <- Access.note(k.info.id)
        yield CreatedApiKey(k.info, token)),
      getKey.implement(id => key(sec, id).map(_.info)),
      rotateKey.implement((id, req) =>
        for
          k      <- key(sec, id)
          _      <- ZIO.when(k.info.revokedAt.isDefined)(ZIO.fail(Conflict(s"key $id is revoked")))
          grace   = req.graceSeconds.getOrElse(0)
          _      <- ZIO.when(grace < 0 || grace > 7 * 86400)(
                      ZIO.fail(BadRequest("graceSeconds is 0 to 604800 (7 days)")))
          t      <- now
          (next, token) = ApiKeys.rotate(k, grace, t)
          _      <- sec.store.change(SecurityChange.KeyPut(next))
        yield CreatedApiKey(next.info, token)),
      revokeKey.implement(id =>
        for
          _ <- key(sec, id)
          p <- Access.caller
          t <- now
          _ <- sec.store.change(SecurityChange.KeyRevoked(id, t, p.id))
          k <- key(sec, id)
        yield k.info),
      listUsers.implement(_ => sec.store.state.map(_.users.values.toList.sortBy(_.email))),
      putUser.implement((email, change) =>
        for
          e     <- ZIO.fromEither(cleanEmail(email))
          names <- projects
          _     <- ZIO.fromEither(ApiKeys.grantsValid(change.grants, names))
          p     <- Access.caller
          t     <- now
          old   <- sec.store.state.map(_.users.get(e))
          user   = UserInfo(e, change.grants.distinct, change.disabled, t, p.id,
                     old.fold(0L)(_.sessionsValidAfter))
          _     <- sec.store.change(SecurityChange.UserPut(user))
        yield user),
      removeUser.implement(email =>
        for
          e <- ZIO.fromEither(cleanEmail(email))
          _ <- sec.store.state.map(_.users.get(e)).someOrFail(NotFound(s"no user $e"))
          _ <- sec.store.change(SecurityChange.UserRemoved(e))
        yield Ack(s"user $e removed")),
      revokeSessions.implement(email =>
        for
          e    <- ZIO.fromEither(cleanEmail(email))
          p    <- Access.caller
          t    <- now
          old  <- sec.store.state.map(_.users.get(e))
          user  = old.getOrElse(UserInfo(e)).copy(sessionsValidAfter = t, updatedAt = t,
                    updatedBy = p.id)
          _    <- sec.store.change(SecurityChange.UserPut(user))
        yield user),
      getSettings.implement(_ => sec.store.state.map(_.settings)),
      putSettings.implement(s =>
        sec.store.change(SecurityChange.SettingsPut(s)) *> sec.store.state.map(_.settings)),
      audit.implement { (actor, action, project, result, from, to, q, before, limit) =>
        sec.audit.query(AuditFilter(actor, action, project, result, from, to, q, before,
          limit.getOrElse(100)))
      },
      verify.implement(_ => sec.store.state.map(st =>
        val v = st.verify
        st.problem.fold(v)(p => v.copy(ok = false, problem = Some(p))))),
      Method.GET / "audit" / "export" -> handler { (req: Request) =>
        val f = filterOf(req)
        sec.audit.all(f).map { records =>
          Response(Status.Ok, Headers(Header.Custom("Content-Type", "application/x-ndjson"),
            Header.Custom("Content-Disposition", "attachment; filename=\"audit.jsonl\"")),
            Body.fromString(records.map(_.toJson).mkString("", "\n", "\n")))
        }
      }
    )

  /** GET /auth/config: public, for the sign-in page. */
  def config(sec: Security): Routes[Any, Response] =
    Routes(SecurityEndpoints.authConfig.implement(_ => ZIO.succeed(sec.authConfig)))

  private def key(sec: Security, id: String): IO[ApiError, StoredKey] =
    sec.store.state.map(_.keys.get(id)).someOrFail(NotFound(s"no API key '$id'"))

  private def cleanEmail(email: String): Either[ApiError, String] =
    val e = email.trim.toLowerCase
    Either.cond(e.length <= 254 && e.indexOf('@') > 0 && e.indexOf('@') < e.length - 1, e,
      BadRequest(s"'$email' is not an email address"))

  private def filterOf(req: Request): AuditFilter =
    def q(name: String) = req.queryParam(name).map(_.trim).filter(_.nonEmpty)
    AuditFilter(q("actor"), q("action"), q("project"), q("result"),
      q("from").flatMap(_.toLongOption), q("to").flatMap(_.toLongOption), q("q"),
      q("before").flatMap(_.toLongOption), Int.MaxValue)
