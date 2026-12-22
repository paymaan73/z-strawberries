// The error group API (docs/errors.md) and the webhook signing secrets (docs/rails.md) of a
// project, described as data (OpenAPI is generated from it with the rest of Endpoints).
// Every call goes to one project, like the job calls.
package zstrawberries.api

import zio.http.*
import zio.http.codec.*
import zio.http.endpoint.*
import zstrawberries.model.*
import zstrawberries.model.ApiError.*

object ErrorEndpoints:
  private val notFound   = HttpCodec.error[NotFound](Status.NotFound)
  private val badRequest = HttpCodec.error[BadRequest](Status.BadRequest)
  private val conflict   = HttpCodec.error[Conflict](Status.Conflict)

  private val unreadable: HttpCodec[HttpCodecType.ResponseType, HttpCodecError] =
    HttpCodec.error[BadRequest](Status.BadRequest)
      .transform[HttpCodecError](b => HttpCodecError.CustomError("BadRequest", b.message))(e =>
        BadRequest(RequestErrors.explain(e)))

  private def endpoint[A](route: RoutePattern[A]) = Endpoint(route).outCodecError(unreadable)

  private val gated =
    "409 while a cluster is being upgraded (until every node runs 0.15.0 or newer)."

  val list =
    endpoint(Method.GET / "errors")
      .query(HttpCodec.query[String]("status").optional)
      .query(HttpCodec.query[Int]("limit").optional)
      .out[List[ErrorGroup]]
      .outErrors[ApiError](badRequest, conflict)
      ?? Doc.p("The project's error groups, newest lastSeen first. A group is every failed " +
        "attempt with the same job kind (payload job_class, else the handler), error class " +
        "and normalized message; with its counts, distinct jobs, first and last seen, a " +
        "sample message, its recent jobs, its status and failed attempts per hour for 24 h. " +
        "status: open, resolved, ignored or all (default all); limit: 1 to 1000 (default 100).")

  val get =
    endpoint(Method.GET / "errors" / string("errorId"))
      .out[ErrorGroupDetails]
      .outErrors[ApiError](notFound, badRequest)
      ?? Doc.p("One error group with its recent jobs that are still remembered and its newest " +
        "failure with the backtrace.")

  private def status(verb: String, text: String) =
    endpoint(Method.POST / "errors" / string("errorId") / verb)
      .in[ErrorStatusRequest]
      .out[ErrorGroup]
      .outErrors[ApiError](notFound, conflict)
      ?? Doc.p(text + " " + gated)

  val resolve = status("resolve", "Mark the group resolved. When it fails again it is open " +
    "again (regressed), and a NewError alert rule fires.")
  val ignore  = status("ignore", "Ignore the group: it keeps counting, but stays ignored and " +
    "raises no NewError or ErrorSpike alert.")
  val reopen  = status("reopen", "Open the group again.")

  val retry =
    endpoint(Method.POST / "errors" / string("errorId") / "retry")
      .out[RetryResult]
      .outErrors[ApiError](notFound, badRequest)
      ?? Doc.p("Run every job of the group that ended Failed (with its last failure in this " +
        "group) again, as POST /jobs/retry does.")

  val secrets =
    endpoint(Method.GET / "webhooks" / "secrets")
      .out[WebhookSecrets]
      ?? Doc.p("The project's webhook signing secrets, newest (primary) first, each by its id " +
        "and last 4 characters only. fromEnvironment: none is set and the server's " +
        "ZSTRAWBERRIES_WEBHOOK_SECRET signs instead.")

  val addSecret =
    endpoint(Method.POST / "webhooks" / "secrets")
      .in[NewWebhookSecret]
      .out[CreatedWebhookSecret]
      .outErrors[ApiError](badRequest, conflict)
      ?? Doc.p("Add a signing secret (given, at least 16 characters, or random when none is " +
        "given). The answer is the only time the secret is shown in full. A project holds " +
        "two at most: every webhook call carries a v1= signature with each, so an app can " +
        "move to the new secret before the old one is removed. 409 with two already. " + gated)

  val removeSecret =
    endpoint(Method.DELETE / "webhooks" / "secrets" / string("secretId"))
      .out[WebhookSecrets]
      .outErrors[ApiError](notFound, conflict)
      ?? Doc.p("Remove a signing secret (the old one, after a rotation). " + gated)

  val all = List(list, get, resolve, ignore, reopen, retry, secrets, addSecret, removeSecret)
