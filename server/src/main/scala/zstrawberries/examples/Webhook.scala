// webhook: lets an app (Rails, Node, Laravel, ...) keep its job logic in its own language.
// z-strawberries POSTs the payload to `url`; if the job is stopped later, it POSTs the same
// payload to `undo_url` (docs/rails.md, "Webhook v2").
//
// Request: the payload without url and undo_url, plus job_id, attempt (a number) and queue,
// as JSON, with Content-Type, User-Agent, X-ZS-Job-Id, X-ZS-Attempt, X-ZS-Project,
// X-ZS-Timestamp and, when the project has a signing secret, X-ZS-Signature (one v1= per
// active secret). A fresh timestamp and signature for every call.
//
// Answer: 2xx is success. Any other status fails the attempt; a JSON failure body
// (error_class, error, backtrace, service, retry) or an X-ZS-Service header says more
// (AppFailure): the error, the backtrace kept with the attempt, retry: false to give up at
// once, and the service whose circuit counts the failure.
package zstrawberries.examples

import zio.*
import zio.json.*
import zio.json.ast.Json
import zstrawberries.api.ApiDocs
import zstrawberries.engine.*

object Webhook:
  /** The payload's fields (as strings, as before) without `without`, plus job_id, attempt
    * and queue: what every call to the app carries. */
  def fields(job: zstrawberries.model.Job, attempt: Int,
      without: Set[String] = Set("url", "undo_url")): List[(String, Json)] =
    job.payload.toList.filterNot((k, _) => without(k)).map((k, v) => k -> (Json.Str(v): Json)) ++
      List(
        "job_id"  -> Json.Str(job.id),
        "attempt" -> Json.Num(attempt),
        "queue"   -> Json.Str(job.queue))

  /** The request body: the payload's fields, job_id, attempt and queue. */
  def body(job: zstrawberries.model.Job, attempt: Int): String =
    Json.Obj(fields(job, attempt)*).toJson

  /** One call to the app: the headers signed with the project's secrets at the time of the
    * call (a fresh timestamp each time, also for an undo). A failure answer becomes an
    * AppError (AppFailure). */
  def call(ctx: JobContext, url: String, body: String, attempt: Int): Task[HttpReply] =
    for
      secrets <- ctx.webhookSecrets
      now     <- Clock.currentTime(java.util.concurrent.TimeUnit.SECONDS)
      headers  = WebhookSigning.headers(ApiDocs.version, ctx.job.id, attempt,
                   ctx.tools.project, now, body, secrets)
      reply   <- ctx.tools.http.send(url, body, headers).mapError(AppError.fromCall)
    yield reply

  val handler = JobHandler("webhook", ctx =>
    for
      url     <- ctx.param("url")
      attempt <- ctx.attempt
      body     = Webhook.body(ctx.job, attempt.max(1))
      _       <- ctx.http(s"POST $url")(call(ctx, url, body, attempt.max(1))) { _ =>
                   ctx.job.payload.get("undo_url") match
                     case Some(undoUrl) => call(ctx, undoUrl, body, attempt.max(1)).unit
                     case None          => ZIO.unit
                 }
    yield ()
  )
