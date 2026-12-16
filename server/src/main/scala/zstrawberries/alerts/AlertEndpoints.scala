// The alert API of a project, described as data (OpenAPI is generated from it with the
// rest of Endpoints). Every call goes to one project, like the job calls.
package zstrawberries.alerts

import zio.http.*
import zio.http.codec.*
import zio.http.endpoint.*
import zstrawberries.api.RequestErrors
import zstrawberries.model.*
import zstrawberries.model.ApiError.*

object AlertEndpoints:
  private val notFound   = HttpCodec.error[NotFound](Status.NotFound)
  private val badRequest = HttpCodec.error[BadRequest](Status.BadRequest)
  private val conflict   = HttpCodec.error[Conflict](Status.Conflict)

  private val unreadable: HttpCodec[HttpCodecType.ResponseType, HttpCodecError] =
    HttpCodec.error[BadRequest](Status.BadRequest)
      .transform[HttpCodecError](b => HttpCodecError.CustomError("BadRequest", b.message))(e =>
        BadRequest(RequestErrors.explain(e)))

  private def endpoint[A](route: RoutePattern[A]) = Endpoint(route).outCodecError(unreadable)

  val overview =
    endpoint(Method.GET / "alerts")
      .out[AlertOverview]
      ?? Doc.p("The project's alert rules, its channels (secrets masked), its open and recent " +
        "incidents, and whether the server has SMTP and the Slack app set up.")

  val incidents =
    endpoint(Method.GET / "alerts" / "incidents")
      .query(HttpCodec.query[Boolean]("open").optional)
      .query(HttpCodec.query[Int]("limit").optional)
      .out[List[Incident]]
      .outErrors[ApiError](notFound, badRequest)
      ?? Doc.p("Incidents, open ones first, then newest first. open=true: only open ones. " +
        "limit: at most this many (default 100).")

  val incident =
    endpoint(Method.GET / "alerts" / "incidents" / string("incidentId"))
      .out[Incident]
      .outErrors[ApiError](notFound, badRequest)
      ?? Doc.p("One incident with its messages and how sending them went.")

  val ack =
    endpoint(Method.POST / "alerts" / "incidents" / string("incidentId") / "ack")
      .in[AckRequest]
      .out[Incident]
      .outErrors[ApiError](notFound, conflict)
      ?? Doc.p("Acknowledge an open incident: no reminders, and no first message if none went " +
        "out yet. The Resolved message is still sent. 409 when it is resolved already.")

  val createRule =
    endpoint(Method.POST / "alerts" / "rules")
      .in[AlertRule]
      .out[AlertRule]
      .outErrors[ApiError](badRequest, conflict)
      ?? Doc.p("Add a rule (an id is given when empty; an existing id is replaced). 400 for " +
        "an unknown queue or channel or a bad value; 409 while a cluster is being upgraded.")

  val updateRule =
    endpoint(Method.PUT / "alerts" / "rules" / string("ruleId"))
      .in[AlertRule]
      .out[AlertRule]
      .outErrors[ApiError](notFound, badRequest, conflict)
      ?? Doc.p("Replace a rule. The id in the path wins over the body's.")

  val deleteRule =
    endpoint(Method.DELETE / "alerts" / "rules" / string("ruleId"))
      .out[Ack]
      .outErrors[ApiError](notFound, conflict)
      ?? Doc.p("Remove a rule. Its open incidents are resolved (with a Resolved message if one " +
        "was announced).")

  val saveChannel =
    endpoint(Method.PUT / "alerts" / "channels" / string("channelName"))
      .in[AlertChannel]
      .out[AlertChannel]
      .outErrors[ApiError](badRequest, conflict)
      ?? Doc.p("Add or replace a channel. url, token and secret are secrets: the answer masks " +
        "them, and a masked or missing value keeps the stored one (\"\" removes it).")

  val deleteChannel =
    endpoint(Method.DELETE / "alerts" / "channels" / string("channelName"))
      .out[Ack]
      .outErrors[ApiError](notFound, conflict)
      ?? Doc.p("Remove a channel. 409 while a rule names it.")

  val testChannel =
    endpoint(Method.POST / "alerts" / "channels" / string("channelName") / "test")
      .out[AlertTestResult]
      .outErrors[ApiError](notFound, badRequest)
      ?? Doc.p("Send a test message to the channel now (one try) and say how it went.")

  val all = List(overview, incidents, incident, ack, createRule, updateRule, deleteRule,
    saveChannel, deleteChannel, testChannel)
