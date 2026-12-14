// The HTTP API described as data (zio-http Endpoint API). OpenAPI is generated from this.
package zstrawberries.api

import zio.http.*
import zio.http.codec.*
import zio.http.endpoint.*
import zstrawberries.model.*
import zstrawberries.model.ApiError.*

object Endpoints:
  // Each API error has its own HTTP status code.
  private val notFound   = HttpCodec.error[NotFound](Status.NotFound)
  private val badRequest = HttpCodec.error[BadRequest](Status.BadRequest)
  private val conflict   = HttpCodec.error[Conflict](Status.Conflict)
  private val rejected   = HttpCodec.error[Rejected](Status.TooManyRequests)

  val enqueue =
    Endpoint(Method.POST / "jobs")
      .in[EnqueueRequest]
      .out[Job]
      .outErrors[ApiError](notFound, badRequest, rejected)
      ?? Doc.p("Enqueue a job (or schedule it with delaySeconds, runAt, everySeconds, cron).")

  val listJobs =
    Endpoint(Method.GET / "jobs")
      .query(HttpCodec.query[String]("queue").optional)
      .query(HttpCodec.query[String]("status").optional)
      .query(HttpCodec.query[Int]("limit").optional)
      .out[List[Job]]
      ?? Doc.p("Newest jobs first. Filters: queue, status (e.g. Running), limit (default 100).")

  val getJob =
    Endpoint(Method.GET / "jobs" / string("id"))
      .out[JobDetails]
      .outErrors[ApiError](notFound, badRequest)
      ?? Doc.p("One job with its timeline, side effects and children.")

  val deleteJob =
    Endpoint(Method.DELETE / "jobs" / string("id"))
      .out[Ack]
      .outErrors[ApiError](notFound, conflict)
      ?? Doc.p("Delete a job. A RUNNING job can not be deleted: 409 Conflict.")

  val stopJob =
    Endpoint(Method.POST / "jobs" / string("id") / "stop")
      .out[Job]
      .outErrors[ApiError](notFound, conflict)
      ?? Doc.p("Stop a running job and REVERT its side effects (newest first).")

  val interruptJob =
    Endpoint(Method.POST / "jobs" / string("id") / "interrupt")
      .out[Job]
      .outErrors[ApiError](notFound, conflict)
      ?? Doc.p("Interrupt a running job. Its side effects are kept.")

  val listQueues =
    Endpoint(Method.GET / "queues").out[List[QueueInfo]] ?? Doc.p("Queues with their sizes.")

  val listHandlers =
    Endpoint(Method.GET / "handlers").out[List[String]] ?? Doc.p("Names of all job handlers.")

  val listTopics =
    Endpoint(Method.GET / "topics").out[List[TopicInfo]] ?? Doc.p("Hub topics and subscribers.")

  val publish =
    Endpoint(Method.POST / "topics" / string("name") / "publish")
      .in[PublishRequest]
      .out[PublishResponse]
      .outErrors[ApiError](notFound, badRequest)
      ?? Doc.p("Publish an event: every subscriber of the topic enqueues its own job.")

  val race =
    Endpoint(Method.POST / "races")
      .in[RaceRequest]
      .out[RaceResponse]
      .outErrors[ApiError](notFound, badRequest)
      ?? Doc.p("Race two jobs: the first to succeed wins, the loser is cancelled and reverted.")

  val flow =
    Endpoint(Method.POST / "flows")
      .in[FlowRequest]
      .out[FlowResponse]
      .outErrors[ApiError](notFound, badRequest)
      ?? Doc.p("A parent job that runs after all its children succeeded.")

  val all = List(
    enqueue, listJobs, getJob, deleteJob, stopJob, interruptJob,
    listQueues, listHandlers, listTopics, publish, race, flow
  )
