// bill_customer: a job in three steps that shows retry rules, resuming and idempotency.
//
//   1. find the customer     fails with user_not_found when the customer does not exist
//   2. charge the card       fails with card_declined when the payload says declined=true
//   3. send the receipt      fails with network_error in the first `flaky` attempts
//
// The billing queue's rules (DemoSetup): user_not_found runs create_customer and tries
// again; card_declined gives up at once and emails the customer; network_error is retried
// up to 5 times. Each finished step is saved, so a retry never charges the card twice: it
// starts at the step that failed. The charge also sends an idempotency key, so even a
// crash between the charge and the save would not charge twice.
package zstrawberries.examples

import zio.*
import zstrawberries.engine.*

object Billing:
  val billCustomer = JobHandler("bill_customer", ctx =>
    val base = ctx.tools.baseUrl
    val db   = ctx.tools.appDb
    for
      customer <- ctx.param("customer")
      amount   <- ctx.param("amount")
      _        <- ctx.step("find customer") {
                    db.strings("SELECT name FROM demo_customers WHERE name = ?", customer).flatMap { found =>
                      if found.isEmpty then ctx.fail("user_not_found", s"customer $customer does not exist")
                      else ZIO.succeed(customer)
                    }
                  }
      charge   <- ctx.step("charge") {
                    if ctx.paramOr("declined", "false") == "true" then
                      ctx.fail("card_declined", s"the card of $customer was declined")
                    else
                      ctx.http(s"charge $amount")(
                        ctx.tools.http.post(s"$base/fake/payments/charge",
                          s"$amount key=${ctx.idempotencyKey("charge")}")
                      )(id => ctx.tools.http.post(s"$base/fake/payments/refund", id).unit)
                  }
      _        <- ctx.log(s"charged $amount as $charge")
      attempt  <- ctx.attempt
      _        <- ctx.step("receipt") {
                    if attempt <= ctx.paramOr("flaky", "0").toInt then
                      ctx.fail("network_error", "the receipt service did not answer")
                    else
                      ctx.http("send receipt")(
                        ctx.tools.http.post(s"$base/fake/rails/receipt", s"$customer $charge")
                      )(_ => ZIO.unit)
                  }
    yield ()
  )

  /** The fix for user_not_found: creates the customer (once, even if run twice). */
  val createCustomer = JobHandler("create_customer", ctx =>
    val db = ctx.tools.appDb
    for
      customer <- ctx.param("customer")
      _        <- ctx.sql(s"create customer $customer")(
                    db.execute("MERGE INTO demo_customers (name) KEY (name) VALUES (?)", customer)
                  )(_ => db.execute("DELETE FROM demo_customers WHERE name = ?", customer).unit)
      _        <- ctx.log(s"customer $customer created (asked by job ${ctx.paramOr("failed_job_id", "?")})")
    yield ()
  )
