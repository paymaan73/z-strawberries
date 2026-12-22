// The command line tool's access control and audit commands: whoami, keys, users, audit
// and access settings (docs/security.md). They call the same API as the dashboard's Admin and
// Audit pages, so they need an admin key (whoami works with any).
package zstrawberries.cli

import java.time.{Instant, LocalDateTime, ZoneId}
import java.time.format.DateTimeFormatter
import zio.*
import zio.json.*
import zstrawberries.model.*
import zstrawberries.security.AuditChain

object SecurityCli:
  val usage: String =
    """Access control and audit (docs/security.md; needs an admin key, whoami works with any)
      |  whoami                                      who the API key is and what it may do
      |  keys                                        named API keys (no secrets)
      |  key create NAME --grants ROLE[:PROJECT],... [--expires-days N]
      |                                              a new key; its token is shown only once
      |                                              (roles: viewer, operator, admin, worker;
      |                                              worker only leases and runs the jobs of
      |                                              external queues, docs/workers.md)
      |  key rotate ID [--grace SEC]                 a new token for the key; the old one works
      |                                              for --grace seconds more (default 0)
      |  key revoke ID --yes                         the key stops working at once
      |  key ID                                      one key
      |  users                                       SSO users with grants or disabled
      |  user grant EMAIL --grants ROLE[:PROJECT],...
      |                                              give an SSO user roles (on top of the
      |                                              ZSTRAWBERRIES_SSO_ROLES mapping)
      |  user disable EMAIL | user enable EMAIL      refuse or allow their sign-in and sessions
      |  user revoke-sessions EMAIL                  end their sessions now
      |  user remove EMAIL                           forget the grants given here
      |  audit [--actor A] [--action X] [--project P] [--result ok|denied|error]
      |          [--since "YYYY-MM-DD HH:MM"] [--until "YYYY-MM-DD HH:MM"] [--search TEXT]
      |          [--limit N]                         audit records, newest first (--action
      |                                              jobs. matches every job action)
      |  audit export [--out FILE] [same filters]    every matching record as JSON lines
      |  audit verify [--file FILE]                  check the server's hash chain, or that of
      |                                              an exported file
      |  access settings [--audit-reads on|off] [--retention-days N] [--max-records N]
      |                                              show or change the audit settings"""
      .stripMargin

  def run(api: CliApi, words: List[String], o: Map[String, String], json: Boolean,
      flags: Set[String]): IO[CliError, String] =
    def raw(text: IO[CliError, String])(pretty: String => IO[CliError, String]) =
      if json then text else text.flatMap(pretty)
    words match
      case "whoami" :: Nil =>
        raw(api.get("/auth/me"))(t => api.as[Whoami](t).map(whoami))
      case "keys" :: Nil =>
        raw(api.get("/auth/keys"))(t => api.as[List[ApiKeyInfo]](t).map(keys))
      case "key" :: "create" :: name :: Nil =>
        for
          grants <- grantsOf(o)
          days   <- ZIO.foreach(o.get("expires-days"))(d =>
                      ZIO.fromOption(d.toIntOption)
                        .orElseFail(CliError("--expires-days is a number", 2)))
          text   <- api.post("/auth/keys", NewApiKey(name, grants, days).toJson)
          out    <- if json then ZIO.succeed(text) else api.as[CreatedApiKey](text).map(created)
        yield out
      case "key" :: "rotate" :: id :: Nil =>
        for
          grace <- ZIO.foreach(o.get("grace"))(g =>
                     ZIO.fromOption(g.toIntOption).orElseFail(CliError("--grace is seconds", 2)))
          text  <- api.post(s"/auth/keys/${enc(id)}/rotate", RotateApiKey(grace).toJson)
          out   <- if json then ZIO.succeed(text) else api.as[CreatedApiKey](text).map(created)
        yield out
      case "key" :: "revoke" :: id :: Nil =>
        if !flags.contains("yes") then
          ZIO.fail(CliError(s"add --yes to revoke key $id (clients using it stop working)", 2))
        else raw(api.delete(s"/auth/keys/${enc(id)}"))(t =>
          api.as[ApiKeyInfo](t).map(k => s"key ${k.id} (${k.name}) revoked"))
      case "key" :: id :: Nil =>
        raw(api.get(s"/auth/keys/${enc(id)}"))(t => api.as[ApiKeyInfo](t).map(k => keys(List(k))))
      case "users" :: Nil =>
        raw(api.get("/auth/users"))(t => api.as[List[UserInfo]](t).map(users))
      case "user" :: "grant" :: email :: Nil =>
        for
          grants <- grantsOf(o)
          old    <- user(api, email)
          text   <- api.put(s"/auth/users/${enc(email)}",
                      UserChange(grants, old.exists(_.disabled)).toJson)
          out    <- if json then ZIO.succeed(text)
                    else api.as[UserInfo](text).map(u => users(List(u)))
        yield out
      case "user" :: (verb @ ("disable" | "enable")) :: email :: Nil =>
        for
          old  <- user(api, email)
          text <- api.put(s"/auth/users/${enc(email)}",
                    UserChange(old.toList.flatMap(_.grants), verb == "disable").toJson)
          out  <- if json then ZIO.succeed(text)
                  else api.as[UserInfo](text).map(u => users(List(u)))
        yield out
      case "user" :: "revoke-sessions" :: email :: Nil =>
        raw(api.post(s"/auth/users/${enc(email)}/revoke-sessions"))(_ =>
          ZIO.succeed(s"every session of $email has ended"))
      case "user" :: "remove" :: email :: Nil =>
        raw(api.delete(s"/auth/users/${enc(email)}"))(t =>
          api.as[Ack](t).map(_.message))
      case "audit" :: "verify" :: Nil =>
        o.get("file") match
          case Some(file) =>
            ZIO.attemptBlocking {
              val source = scala.io.Source.fromFile(file)
              try AuditChain.verifyExport(source.getLines()) finally source.close()
            }.mapError(e => CliError(s"cannot read $file: ${e.getMessage}"))
              .flatMap(v => verdict(v, json))
          case None =>
            api.get("/audit/verify").flatMap(api.as[AuditVerification]).flatMap(verdict(_, json))
      case "audit" :: "export" :: Nil =>
        for
          q    <- query(o, all = true)
          text <- api.get(s"/audit/export$q")
          out  <- o.get("out") match
                    case None => ZIO.succeed(text.stripSuffix("\n"))
                    case Some(file) =>
                      ZIO.attemptBlocking(
                        java.nio.file.Files.writeString(java.nio.file.Path.of(file), text))
                        .mapError(e => CliError(s"cannot write $file: ${e.getMessage}"))
                        .as(s"${text.linesIterator.count(_.nonEmpty)} record(s) written to $file")
        yield out
      case "audit" :: Nil =>
        for
          q    <- query(o, all = false)
          text <- api.get(s"/audit$q")
          out  <- if json then ZIO.succeed(text) else api.as[AuditPage](text).map(audit)
        yield out
      case "access" :: "settings" :: Nil =>
        for
          now  <- api.get("/auth/settings").flatMap(api.as[SecuritySettings])
          next <- ZIO.fromEither(changed(now, o))
          text <- if next == now then ZIO.succeed(now.toJson)
                  else api.put("/auth/settings", next.toJson)
          s    <- api.as[SecuritySettings](text)
        yield if json then text
              else s"audit reads: ${if s.auditReads then "on" else "off"}\n" +
                s"retention: ${s.auditRetentionDays} day(s), at most ${s.auditMaxRecords} records"
      case other =>
        ZIO.fail(CliError(s"${other.mkString(" ")}: missing or extra arguments; usage:\n$usage", 2))

  /** --grants admin or --grants viewer,operator:shop. */
  def grantsOf(o: Map[String, String]): IO[CliError, List[Grant]] =
    ZIO.fromEither(o.get("grants").toRight(CliError("--grants ROLE[:PROJECT],... is needed", 2))
      .flatMap(parseGrants))

  def parseGrants(text: String): Either[CliError, List[Grant]] =
    val parts = text.split(',').toList.map(_.trim).filter(_.nonEmpty)
    val read  = parts.map { part =>
      val (role, project) = part.span(_ != ':')
      Role.parse(role).toRight(CliError(s"unknown role '$role' (viewer, operator, admin, worker)", 2))
        .map(r => Grant(r, Option(project.drop(1).trim).filter(_.nonEmpty)))
    }
    read.collectFirst { case Left(e) => e }.toLeft(read.collect { case Right(g) => g })
      .filterOrElse(_.nonEmpty, CliError("--grants is empty", 2))

  private def user(api: CliApi, email: String): IO[CliError, Option[UserInfo]] =
    api.get("/auth/users").flatMap(api.as[List[UserInfo]])
      .map(_.find(_.email.equalsIgnoreCase(email.trim)))

  private def changed(s: SecuritySettings, o: Map[String, String])
      : Either[CliError, SecuritySettings] =
    def int(name: String) =
      o.get(name).map(v => v.toIntOption.toRight(CliError(s"--$name is a number", 2)))
    for
      reads <- o.get("audit-reads").map(_.toLowerCase) match
                 case None                => Right(s.auditReads)
                 case Some("on" | "true") => Right(true)
                 case Some("off" | "false") => Right(false)
                 case Some(v)             =>
                   Left(CliError(s"--audit-reads is on or off, not $v", 2))
      days  <- int("retention-days").getOrElse(Right(s.auditRetentionDays))
      max   <- int("max-records").getOrElse(Right(s.auditMaxRecords))
    yield SecuritySettings(reads, days, max)

  private def query(o: Map[String, String], all: Boolean): IO[CliError, String] =
    for
      since <- ZIO.foreach(o.get("since"))(millis)
      until <- ZIO.foreach(o.get("until"))(millis)
      limit  = if all then None else o.get("limit")
      pairs  = List("actor" -> o.get("actor"), "action" -> o.get("action"),
                 "project" -> o.get("project"), "result" -> o.get("result"),
                 "from" -> since.map(_.toString), "to" -> until.map(_.toString),
                 "q" -> o.get("search"), "before" -> o.get("before"), "limit" -> limit)
                 .collect { case (k, Some(v)) => s"$k=${enc(v)}" }
    yield if pairs.isEmpty then "" else pairs.mkString("?", "&", "")

  private def millis(text: String): IO[CliError, Long] =
    ZIO.attempt(LocalDateTime.parse(text.trim.replace(' ', 'T')).atZone(ZoneId.systemDefault)
      .toInstant.toEpochMilli)
      .orElse(ZIO.attempt(java.time.LocalDate.parse(text.trim).atStartOfDay(ZoneId.systemDefault)
        .toInstant.toEpochMilli))
      .orElseFail(CliError(s"'$text' is not a time like \"2026-12-16 09:30\"", 2))

  private val stamp = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")
  private def at(ms: Long): String =
    stamp.format(Instant.ofEpochMilli(ms).atZone(ZoneId.systemDefault))

  private def grantText(gs: List[Grant]): String =
    gs.map(g => g.role.toString.toLowerCase + g.project.fold("")(p => s":$p")).mkString(",")

  def whoami(w: Whoami): String =
    if w.open then "This server has no access control: everyone is admin."
    else
      val role = w.orgRole.fold("no organization role")(r =>
        s"organization role ${r.toString.toLowerCase}")
      s"${w.name} (${w.kind}), $role\ngrants: ${grantText(w.grants)}" +
        w.expiresAt.fold("")(e => s"\nexpires: ${at(e)}")

  private def keys(list: List[ApiKeyInfo]): String =
    Table.render(List("ID", "NAME", "GRANTS", "CREATED", "STATE"), list.map { k =>
      val state = k.revokedAt.map(t => s"revoked ${at(t)}")
        .orElse(k.expiresAt.map(t => s"expires ${at(t)}")).getOrElse("active")
      List(k.id, k.name, grantText(k.grants), s"${at(k.createdAt)} by ${k.createdBy}", state)
    })

  private def created(c: CreatedApiKey): String =
    s"key ${c.key.id} (${c.key.name}), grants ${grantText(c.key.grants)}\n" +
      s"token (shown only now; keep it in a secret store):\n${c.token}" +
      c.key.previousValidUntil.fold("")(t => s"\nthe old token works until ${at(t)}")

  private def users(list: List[UserInfo]): String =
    Table.render(List("EMAIL", "GRANTS", "STATE", "CHANGED"), list.map(u =>
      List(u.email, grantText(u.grants), if u.disabled then "disabled" else "active",
        if u.updatedAt == 0 then "" else s"${at(u.updatedAt)} by ${u.updatedBy}")))

  private def audit(page: AuditPage): String =
    val rows = page.records.map(r =>
      List(r.seq.toString, at(r.at), r.actor, r.action,
        Option(r.project).filter(_.nonEmpty).getOrElse("-"),
        Option(r.target).filter(_.nonEmpty).getOrElse("-"), s"${r.result} ${r.status}", r.ip))
    val head = List("SEQ", "TIME", "ACTOR", "ACTION", "PROJECT", "TARGET", "RESULT", "IP")
    Table.render(head, rows) +
      s"\n${page.records.size} of ${page.total} matching (${page.kept} kept)" +
      (if page.records.size < page.total then
        s"; older: --before ${page.records.lastOption.fold(0L)(_.seq)}" else "")

  private def verdict(v: AuditVerification, json: Boolean): IO[CliError, String] =
    if json then ZIO.succeed(v.toJson)
    else if v.ok then ZIO.succeed(s"audit chain ok: ${v.checked} record(s), ${v.firstSeq} to " +
      s"${v.lastSeq}\nhead: ${v.head}")
    else ZIO.fail(CliError(s"audit chain BROKEN: ${v.problem.getOrElse("unknown problem")}", 1))

  private def enc(text: String): String =
    java.net.URLEncoder.encode(text, "UTF-8").replace("+", "%20")
