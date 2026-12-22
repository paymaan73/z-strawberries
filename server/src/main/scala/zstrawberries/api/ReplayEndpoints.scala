// The replay API of a project (docs/replay.md), described as data; OpenAPI is generated
// from it with the rest of Endpoints. Replaying and promoting need operator, reading
// results and recorded calls viewer (security/Permissions).
package zstrawberries.api

import zio.http.*
import zio.http.codec.*
import zio.http.endpoint.*
import zstrawberries.model.*
import zstrawberries.model.ApiError.*

object ReplayEndpoints:
  private val notFound   = HttpCodec.error[NotFound](Status.NotFound)
  private val badRequest = HttpCodec.error[BadRequest](Status.BadRequest)
  private val conflict   = HttpCodec.error[Conflict](Status.Conflict)
  private val invalid    = HttpCodec.error[Invalid](Status.UnprocessableEntity)

  private val unreadable: HttpCodec[HttpCodecType.ResponseType, HttpCodecError] =
    HttpCodec.error[BadRequest](Status.BadRequest)
      .transform[HttpCodecError](b => HttpCodecError.CustomError("BadRequest", b.message))(e =>
        BadRequest(RequestErrors.explain(e)))

  private def endpoint[A](route: RoutePattern[A]) = Endpoint(route).outCodecError(unreadable)

  val replay =
    endpoint(Method.POST / "jobs" / string("id") / "replays")
      .in[RehearsalRequest]
      .out[Rehearsal]
      .outErrors[ApiError](notFound, badRequest, conflict)
      ?? Doc.p("Replay an ended job in a sandbox and wait for the result: its handler runs once " +
        "with the job's payload (or payload, or another handler), and its HTTP calls and SQL " +
        "queries are answered from what the job recorded. A call no recording matches fails " +
        "with replay_blocked, unless allowLive (it then really runs). fresh: ignore the steps " +
        "the job saved. Nothing is written to the job, its log or the app database; the result " +
        "is kept in memory for an hour. 409 for a job that has not ended, and for a script " +
        "worker without allowLive.")

  val list =
    endpoint(Method.GET / "jobs" / string("id") / "replays")
      .out[List[RehearsalSummary]]
      .outErrors[ApiError](notFound, badRequest)
      ?? Doc.p("The replays of a job still kept on this node, newest first.")

  val get =
    endpoint(Method.GET / "jobs" / string("id") / "replays" / string("replayId"))
      .out[Rehearsal]
      .outErrors[ApiError](notFound, badRequest)
      ?? Doc.p("One replay: every call with the recorded call that answered it (or blocked or " +
        "live), the recorded calls it did not make, its result and timeline, and the " +
        "original run to compare with.")

  val promote =
    endpoint(Method.POST / "jobs" / string("id") / "replays" / string("replayId") / "promote")
      .out[Job]
      .outErrors[ApiError](notFound, badRequest, conflict, invalid)
      ?? Doc.p("Run the job again for real with the payload (and handler) of a replay that " +
        "succeeded with an edited payload or another handler. Like a retry, from the first " +
        "attempt; a fresh replay also forgets the saved steps. 409 when the replay failed, " +
        "used the job's own payload, was promoted already, or the job can not run again; 422 " +
        "when the payload breaks the handler's enforced schema (docs/schemas.md).")

  val calls =
    endpoint(Method.GET / "jobs" / string("id") / "calls")
      .out[List[RecordedCall]]
      .outErrors[ApiError](notFound, badRequest)
      ?? Doc.p("The outside calls the job made through ctx.tools (HTTP calls, SQL statements), " +
        "with their answers, in order; replays answer from them.")

  val all = List(replay, list, get, promote, calls)
