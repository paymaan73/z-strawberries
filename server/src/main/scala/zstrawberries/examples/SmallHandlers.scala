// Small handlers for the demos: hub subscribers, race quotes, a recurring job, a no-op.
package zstrawberries.examples

import zio.*
import zstrawberries.engine.*

object SmallHandlers:
  /** Analytics subscriber of user_signed_up: only writes to the timeline. */
  val trackSignup = JobHandler("track_signup", ctx =>
    ctx.log(s"analytics: signup of ${ctx.paramOr("email", "?")} counted")
  )

  /** A price quote that takes `delay_ms`; two of them race, the faster one wins. */
  val fetchQuote = JobHandler("fetch_quote", ctx =>
    for
      provider <- ctx.param("provider")
      _        <- ZIO.sleep(Duration.fromMillis(ctx.paramOr("delay_ms", "1000").toLong))
      url       = s"${ctx.tools.baseUrl}/fake/quotes/$provider"
      quote    <- ctx.http(s"quote from $provider")(ctx.tools.http.post(url, "{}"))(_ =>
                    ctx.log(s"quote from $provider thrown away")
                  )
      _        <- ctx.log(s"got $quote")
    yield ()
  )

  /** For recurring demos (everySeconds / cron). */
  val heartbeat = JobHandler("heartbeat", ctx => ctx.log("still alive"))

  /** Does nothing: used by the load test to measure z-strawberries itself. */
  val noop = JobHandler("noop", _ => ZIO.unit)
