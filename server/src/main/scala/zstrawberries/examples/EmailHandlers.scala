// send_email: "sends" an email through the fake SMTP API. The email queue is partitioned
// by app_id: emails of one app go out in order, different apps in parallel.
package zstrawberries.examples

import zio.*
import zstrawberries.engine.*

object EmailHandlers:
  val sendEmail = JobHandler("send_email", ctx =>
    for
      to   <- ctx.param("to").orElse(ctx.param("email")) // hub events carry "email"
      app   = ctx.paramOr("app_id", "-")
      body  = s"""{"to":"$to","app":"$app"}"""
      smtp  = s"${ctx.tools.baseUrl}/fake/smtp"
      _    <- ctx.http(s"SMTP send to $to")(ctx.tools.http.post(smtp, body))(_ =>
                ctx.log(s"an email can not be unsent (to $to)")
              )
    yield ()
  )
