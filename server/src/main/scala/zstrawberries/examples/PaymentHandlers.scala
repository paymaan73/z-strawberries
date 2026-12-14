// charge_card: charges a card; its undo is a refund. Payload fail=true fails AFTER the
// charge, to show retries and what a revert would undo.
package zstrawberries.examples

import zio.*
import zstrawberries.engine.*

object PaymentHandlers:
  val chargeCard = JobHandler("charge_card", ctx =>
    val base = ctx.tools.baseUrl
    for
      amount <- ctx.param("amount")
      charge <- ctx.http(s"charge $amount")(
                  ctx.tools.http.post(s"$base/fake/payments/charge", amount)
                )(chargeId => ctx.tools.http.post(s"$base/fake/payments/refund", chargeId).unit)
      _      <- ctx.log(s"charged $amount as $charge")
      _      <- ZIO.sleep(Duration.fromMillis(ctx.paramOr("hold_ms", "0").toLong))
      _      <- ZIO.when(ctx.paramOr("fail", "false") == "true")(
                  ZIO.fail(RuntimeException("card declined after charge"))
                )
    yield ()
  )
