// `z-strawberries alerts ...`: alert rules, channels and incidents of a project
// (docs/alerts.md). Rules and channels are saved from JSON files, the same shape the API
// takes; secrets come back masked.
package zstrawberries.cli

import zio.*
import zio.json.*
import zstrawberries.model.*

object AlertsCli:
  val usage: String =
    """|  alerts                                      open incidents, rules and channels
       |  alerts incidents [--all] [--limit N]       incidents, newest first (open only unless
       |                                              --all)
       |  alerts ack ID                               acknowledge an incident: no more messages
       |  alerts rules                                the project's alert rules
       |  alerts rule save FILE                       add a rule from a JSON file, or change
       |                                              it when the file has its "id"
       |  alerts rule delete ID                       remove a rule
       |  alerts channels                             channels (Slack, webhook, email, Teams),
       |                                              secrets masked
       |  alerts channel save FILE                    add or change a channel from a JSON file
       |  alerts channel delete NAME                  remove a channel no rule uses
       |  alerts test NAME                            send a test message to a channel"""
      .stripMargin

  def run(api: CliApi, words: List[String], o: Map[String, String], json: Boolean,
      flags: Set[String], read: String => IO[CliError, String]): IO[CliError, String] =
    def raw(text: IO[CliError, String])(pretty: String => IO[CliError, String]) =
      if json then text else text.flatMap(pretty)
    words match
      case Nil =>
        raw(api.get("/alerts"))(t => api.as[AlertOverview](t).map(overview))
      case "incidents" :: Nil =>
        val open = if flags.contains("all") || o.contains("all") then "false" else "true"
        val limit = o.get("limit").fold("")(n => s"&limit=${enc(n)}")
        raw(api.get(s"/alerts/incidents?open=$open$limit"))(t =>
          api.as[List[Incident]](t).map(incidents))
      case "ack" :: id :: Nil =>
        val by = sys.env.get("USER").filter(_.nonEmpty).map(u => s"$u (command line)")
        raw(api.post(s"/alerts/incidents/${enc(id)}/ack", AckRequest(by).toJson))(t =>
          api.as[Incident](t).map(i => s"incident ${i.id} acknowledged: no more messages for it"))
      case "rules" :: Nil =>
        raw(api.get("/alerts"))(t => api.as[AlertOverview](t).map(o => rules(o.rules)))
      case "rule" :: "save" :: file :: Nil =>
        for
          text <- read(file)
          rule <- ZIO.fromEither(text.fromJson[AlertRule])
                    .mapError(e => CliError(s"$file is not an alert rule: $e", 2))
          call  = if rule.id.isEmpty then api.post("/alerts/rules", rule.toJson)
                  else api.put(s"/alerts/rules/${enc(rule.id)}", rule.toJson)
          out  <- raw(call)(t => api.as[AlertRule](t).map(r =>
                    s"alert rule ${r.id} (${r.name}) saved"))
        yield out
      case "rule" :: "delete" :: id :: Nil =>
        raw(api.delete(s"/alerts/rules/${enc(id)}"))(t => api.as[Ack](t).map(_.message))
      case "channels" :: Nil =>
        raw(api.get("/alerts"))(t => api.as[AlertOverview](t).map(o => channels(o.channels)))
      case "channel" :: "save" :: file :: Nil =>
        for
          text <- read(file)
          ch   <- ZIO.fromEither(text.fromJson[AlertChannel])
                    .mapError(e => CliError(s"$file is not a channel: $e", 2))
          out  <- raw(api.put(s"/alerts/channels/${enc(ch.name)}", ch.toJson))(t =>
                    api.as[AlertChannel](t).map(c => s"channel ${c.name} saved; try it with " +
                      s"z-strawberries alerts test ${c.name}"))
        yield out
      case "channel" :: "delete" :: name :: Nil =>
        raw(api.delete(s"/alerts/channels/${enc(name)}"))(t => api.as[Ack](t).map(_.message))
      case "test" :: name :: Nil =>
        api.post(s"/alerts/channels/${enc(name)}/test").flatMap(t =>
          if json then ZIO.succeed(t)
          else api.as[AlertTestResult](t).flatMap(r =>
            if r.ok then ZIO.succeed(r.message) else ZIO.fail(CliError(r.message))))
      case _ =>
        ZIO.fail(CliError(s"alerts: missing or extra arguments; usage:\n$usage", 2))

  def overview(o: AlertOverview): String =
    val open = o.incidents.filter(_.resolvedAt.isEmpty)
    List(
      s"Open incidents (${open.size})", incidents(open), "",
      s"Rules (${o.rules.size})", rules(o.rules), "",
      s"Channels (${o.channels.size})", channels(o.channels),
      if o.emailReady then "" else "\nEmail channels need ZSTRAWBERRIES_SMTP_HOST on the server."
    ).mkString("\n").stripTrailing

  def incidents(list: List[Incident]): String =
    Table.render(List("ID", "SEVERITY", "OPENED", "COUNT", "STATE", "TITLE"), list.map(i =>
      List(i.id, i.severity.toString, Table.date(i.openedAt), i.count.toString, state(i), i.title)))

  def state(i: Incident): String =
    if i.resolvedAt.isDefined then "resolved"
    else if i.ackedAt.isDefined then s"acked${i.ackedBy.fold("")(b => s" by $b")}"
    else if i.announcedAt.isDefined then "open"
    else "open (not sent)"

  def rules(list: List[AlertRule]): String =
    Table.render(List("ID", "KIND", "SEVERITY", "ON", "CHANNELS", "NAME"), list.map(r =>
      List(r.id, r.kind.toString, r.severity.toString, if r.enabled then "yes" else "no",
        if r.channels.isEmpty then "(all)" else r.channels.mkString(","), r.name)))

  def channels(list: List[AlertChannel]): String =
    Table.render(List("NAME", "KIND", "ON", "FROM", "TARGET"), list.map(c =>
      List(c.name, c.kind.toString, if c.enabled then "yes" else "no", c.minSeverity.toString,
        c.url.orElse(c.channel).getOrElse(c.to.mkString(",")))))

  private def enc(s: String) = java.net.URLEncoder.encode(s, "UTF-8").replace("+", "%20")
