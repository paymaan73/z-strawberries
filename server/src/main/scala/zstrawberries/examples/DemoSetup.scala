// The queues, handlers and hub topics of the demo server.
package zstrawberries.examples

import zstrawberries.engine.*
import zstrawberries.model.*
import zstrawberries.model.FullStrategy.*

object DemoSetup:
  val queues: List[QueueConfig] = List(
    QueueConfig.simple("default", partitions = 4),
    // Bounded: at most 10000 waiting emails; when full, enqueue waits (back pressure).
    // Partitioned by app_id: one app's emails in order, other apps in parallel.
    QueueConfig("emails", Some(10000), BackPressure, 8, 3, 200, 30, Some("app_id")),
    QueueConfig("payments", None, BackPressure, partitions = 2, 3, 500, 30),
    QueueConfig("imports", None, BackPressure, partitions = 2, 1, 100, 600),
    QueueConfig("reports", None, BackPressure, partitions = 2, 1, 100, 600),
    QueueConfig("webhooks", None, BackPressure, partitions = 4, 5, 1000, 30),
    QueueConfig("analytics", None, BackPressure, partitions = 1, 1, 100, 30),
    // Retry rules by error code (see Billing): fix and retry, give up at once, retry.
    QueueConfig("billing", None, BackPressure, partitions = 2, 3, 500, 60, None, List(
      RetryRule("user_not_found", OnError.FixThenRetry, maxAttempts = Some(3),
        followUp = Some(FollowUp("default", "create_customer"))),
      RetryRule("card_declined", OnError.Fail,
        followUp = Some(FollowUp("emails", "send_email", Map("template" -> "payment_failed")))),
      RetryRule("network_error", OnError.Retry, maxAttempts = Some(5), backoffMillis = Some(500),
        backoff = Backoff.Fixed)
    )),
    // Tiny bounded queues to show the two other full-queue strategies.
    QueueConfig("tiny_dropping", Some(2), Dropping, partitions = 1, 1, 100, 60),
    QueueConfig("tiny_sliding", Some(2), Sliding, partitions = 1, 1, 100, 60),
    // For the load test: no-op jobs, many lanes.
    QueueConfig.simple("bench", partitions = 8)
  )

  val handlers: List[JobHandler] = List(
    EmailHandlers.sendEmail,
    PaymentHandlers.chargeCard,
    Billing.billCustomer,
    Billing.createCustomer,
    ImportUsers.handler,
    SlowReport.handler,
    Webhook.handler,
    StreamImport.handler,
    SmallHandlers.trackSignup,
    SmallHandlers.fetchQuote,
    SmallHandlers.heartbeat,
    SmallHandlers.noop
  )

  // One event, three subscribers, three different jobs.
  def topics(baseUrl: String): List[Topic] = List(
    Topic(
      "user_signed_up",
      List(
        Subscriber("welcome_email", "emails", "send_email"),
        Subscriber("crm_sync", "webhooks", "webhook", Map("url" -> s"$baseUrl/fake/rails/crm")),
        Subscriber("analytics", "analytics", "track_signup")
      )
    )
  )

  def setup(baseUrl: String): Setup = Setup(queues, handlers, topics(baseUrl))
