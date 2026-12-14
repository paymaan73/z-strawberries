// webhook: lets a Rails app keep its job logic in Ruby. z-strawberries POSTs the payload to
// `url`; if the job is stopped later, it POSTs the same payload to `undo_url`.
package zstrawberries.examples

import zio.*
import zio.json.*
import zstrawberries.engine.*

object Webhook:
  val handler = JobHandler("webhook", ctx =>
    val body = (ctx.job.payload - "url" - "undo_url" + ("job_id" -> ctx.job.id)).toJson
    val http = ctx.tools.http
    for
      url <- ctx.param("url")
      _   <- ctx.http(s"POST $url")(http.post(url, body)) { _ =>
               ctx.job.payload.get("undo_url") match
                 case Some(undoUrl) => http.post(undoUrl, body).unit
                 case None          => ZIO.unit
             }
    yield ()
  )
