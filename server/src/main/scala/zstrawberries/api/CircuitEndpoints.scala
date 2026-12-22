// The circuit breaker API of a project, described as data (OpenAPI is generated from it with
// the rest of Endpoints). Every call goes to one project, like the job calls.
package zstrawberries.api

import zio.http.*
import zio.http.codec.*
import zio.http.endpoint.*
import zstrawberries.model.*
import zstrawberries.model.ApiError.*

object CircuitEndpoints:
  private val notFound   = HttpCodec.error[NotFound](Status.NotFound)
  private val badRequest = HttpCodec.error[BadRequest](Status.BadRequest)
  private val conflict   = HttpCodec.error[Conflict](Status.Conflict)

  private val unreadable: HttpCodec[HttpCodecType.ResponseType, HttpCodecError] =
    HttpCodec.error[BadRequest](Status.BadRequest)
      .transform[HttpCodecError](b => HttpCodecError.CustomError("BadRequest", b.message))(e =>
        BadRequest(RequestErrors.explain(e)))

  private def endpoint[A](route: RoutePattern[A]) = Endpoint(route).outCodecError(unreadable)

  private val gated =
    "409 while a cluster is being upgraded (until every node runs 0.13.0 or newer)."

  val list =
    endpoint(Method.GET / "circuits")
      .out[CircuitOverview]
      ?? Doc.p("Every host the project's jobs call, with its circuit (Closed, Open, HalfOpen), " +
        "the calls and failures in its window, the jobs it holds and its settings; and the " +
        "project's default settings.")

  val get =
    endpoint(Method.GET / "circuits" / string("host"))
      .out[CircuitInfo]
      .outErrors[ApiError](notFound, badRequest)
      ?? Doc.p("One host's circuit. 404 when no job called the host yet.")

  val saveDefaults =
    endpoint(Method.PUT / "circuits" / "settings")
      .in[CircuitSettings]
      .out[CircuitSettings]
      .outErrors[ApiError](badRequest, conflict)
      ?? Doc.p("The project's default settings: when a circuit opens (failureRatePercent of at " +
        "least minCalls calls in windowSeconds, or consecutiveFailures), how long it stays open " +
        "(openSeconds, doubled on every open in a row up to maxOpenSeconds), how many trial " +
        "calls close it, and which failures count (failOn). " + gated)

  val saveHost =
    endpoint(Method.PUT / "circuits" / string("host") / "settings")
      .in[CircuitSettings]
      .out[CircuitInfo]
      .outErrors[ApiError](badRequest, conflict)
      ?? Doc.p("Settings for one host, instead of the project's defaults. " + gated)

  val removeHost =
    endpoint(Method.DELETE / "circuits" / string("host") / "settings")
      .out[CircuitInfo]
      .outErrors[ApiError](notFound, badRequest, conflict)
      ?? Doc.p("Remove a host's own settings: the project's defaults apply again. " + gated)

  val open =
    endpoint(Method.POST / "circuits" / string("host") / "open")
      .out[CircuitInfo]
      .outErrors[ApiError](notFound, badRequest, conflict)
      ?? Doc.p("Force the circuit open: jobs that call the host are held until it is closed " +
        "or reset. Kept in the project's log. " + gated)

  val close =
    endpoint(Method.POST / "circuits" / string("host") / "close")
      .out[CircuitInfo]
      .outErrors[ApiError](notFound, badRequest, conflict)
      ?? Doc.p("Force the circuit closed: held jobs go back to their queues, and failures no " +
        "longer open it until it is reset. Kept in the project's log. " + gated)

  val reset =
    endpoint(Method.POST / "circuits" / string("host") / "reset")
      .out[CircuitInfo]
      .outErrors[ApiError](notFound, badRequest, conflict)
      ?? Doc.p("Back to automatic: closed, with fresh counts; a forced state is removed. Held " +
        "jobs go back to their queues.")

  val all = List(list, get, saveDefaults, saveHost, removeHost, open, close, reset)
