// `z-strawberries errors ...` and `z-strawberries webhook-secret ...`: the error groups of a
// project (docs/errors.md) and its webhook signing secrets (docs/rails.md).
package zstrawberries.cli

import zio.*
import zio.json.*
import zstrawberries.model.*

object ErrorsCli:
  val usage: String =
    """|  errors [--status open|resolved|ignored|all] [--limit N]
       |                                              error groups, newest first (default:
       |                                              open ones)
       |  error ID                                    one group: counts, message, backtrace,
       |                                              recent jobs
       |  error resolve|ignore|reopen ID              set a group's status
       |  error retry ID                              run the group's failed jobs again
       |  webhook-secrets                             the project's webhook signing secrets
       |                                              (last 4 characters)
       |  webhook-secret add [--secret S]             add one (random when not given; shown
       |                                              once); two at most, for a rotation
       |  webhook-secret remove ID                    remove one (the old one after a rotation)"""
      .stripMargin

  def run(api: CliApi, words: List[String], o: Map[String, String], json: Boolean)
      : IO[CliError, String] =
    def raw(text: IO[CliError, String])(pretty: String => IO[CliError, String]) =
      if json then text else text.flatMap(pretty)
    def status(id: String, verb: String) =
      raw(api.post(s"/errors/${enc(id)}/$verb", ErrorStatusRequest().toJson))(t =>
        api.as[ErrorGroup](t).map(g => s"error group ${g.id}: ${g.status}"))
    words match
      case "errors" :: Nil =>
        val st    = o.getOrElse("status", ErrorStatus.open)
        val limit = o.get("limit").fold("")(n => s"&limit=${enc(n)}")
        raw(api.get(s"/errors?status=${enc(st)}$limit"))(t =>
          api.as[List[ErrorGroup]](t).map(list(_, st)))
      case "error" :: ("resolve" | "ignore" | "reopen") :: id :: Nil => status(id, words(1))
      case "error" :: "retry" :: id :: Nil =>
        raw(api.post(s"/errors/${enc(id)}/retry"))(t => api.as[RetryResult](t).map(r =>
          if r.retried == 0 then r.message
          else s"${r.retried} job(s) back in their queues" +
            (if r.dropped > 0 then s", ${r.dropped} dropped (queue full)" else "")))
      case "error" :: id :: Nil =>
        raw(api.get(s"/errors/${enc(id)}"))(t => api.as[ErrorGroupDetails](t).map(detail))
      case "webhook-secrets" :: Nil =>
        raw(api.get("/webhooks/secrets"))(t => api.as[WebhookSecrets](t).map(secrets))
      case "webhook-secret" :: "add" :: Nil =>
        val body = NewWebhookSecret(o.get("secret")).toJson
        raw(api.post("/webhooks/secrets", body))(t => api.as[CreatedWebhookSecret](t).map(c =>
          s"webhook secret ${c.info.id} added; copy it now, it is not shown again:\n${c.secret}"))
      case "webhook-secret" :: "remove" :: id :: Nil =>
        raw(api.delete(s"/webhooks/secrets/${enc(id)}"))(t =>
          api.as[WebhookSecrets](t).map(w => s"webhook secret $id removed\n${secrets(w)}"))
      case _ =>
        ZIO.fail(CliError(s"errors: missing or extra arguments; usage:\n$usage", 2))

  def list(groups: List[ErrorGroup], status: String): String =
    if groups.isEmpty then s"No error groups (status $status)."
    else
      Table.render(List("ID", "CLASS", "JOB KIND", "ATTEMPTS", "JOBS", "LAST SEEN", "STATUS",
          "MESSAGE"),
        groups.map(g => List(g.id, g.errorClass.take(40), g.jobKind.take(30), g.count.toString,
          g.jobs.toString, Table.date(g.lastSeen), g.status, g.message.take(60))))

  def detail(d: ErrorGroupDetails): String =
    val g = d.group
    (List(
      s"${g.errorClass} in ${g.jobKind}: ${g.status}" +
        g.regressedAt.fold("")(at => s" (regressed ${Table.date(at)})"),
      s"message: ${g.message}",
      s"grouped as: ${g.normalized}",
      s"${g.count} failed attempt(s) of ${g.jobs} job(s); first ${Table.date(g.firstSeen)}, " +
        s"last ${Table.date(g.lastSeen)} (job ${g.lastJobId})",
      s"last 24 h: ${g.hourly.mkString(" ")}") ++
      d.jobs.headOption.map(_ => "recent jobs: " + d.jobs.map(j => s"${j.id} ${j.status}")
        .mkString(", ")).toList ++
      (if d.backtrace.isEmpty then Nil else "backtrace:" :: d.backtrace.map("  " + _))
    ).mkString("\n")

  def secrets(w: WebhookSecrets): String =
    if w.secrets.isEmpty then
      if w.fromEnvironment then "No webhook secret of the project's own: the server's " +
        "ZSTRAWBERRIES_WEBHOOK_SECRET signs its webhook calls."
      else "No webhook secret: webhook calls are not signed."
    else
      Table.render(List("ID", "SECRET", "ADDED", ""), w.secrets.map(s =>
        List(s.id, s"...${s.last4}", Table.date(s.createdAt), if s.primary then "newest" else "")))

  private def enc(s: String) = java.net.URLEncoder.encode(s, "UTF-8").replace("+", "%20")
