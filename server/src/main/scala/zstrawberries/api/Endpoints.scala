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
  private val invalid    = HttpCodec.error[Invalid](Status.UnprocessableEntity)

  // A request the API can not read (bad JSON, a missing field, a number where text goes, a
  // query value of the wrong type) gets the same JSON error as any other mistake, 400
  // {"message": ...}, instead of zio-http's HTML page. Every endpoint is made with
  // `endpoint`, so they all answer this way.
  private val unreadable: HttpCodec[HttpCodecType.ResponseType, HttpCodecError] =
    HttpCodec.error[BadRequest](Status.BadRequest)
      .transform[HttpCodecError](b => HttpCodecError.CustomError("BadRequest", b.message))(e =>
        BadRequest(RequestErrors.explain(e)))

  private def endpoint[A](route: RoutePattern[A]) = Endpoint(route).outCodecError(unreadable)

  val enqueue =
    endpoint(Method.POST / "jobs")
      .in[EnqueueRequest]
      .out[Job]
      .outErrors[ApiError](notFound, badRequest, conflict, rejected, invalid)
      ?? Doc.p("Enqueue a job (or schedule it with delaySeconds, runAt, everySeconds, cron). " +
        "422 with the problems when the payload breaks its handler's enforced schema " +
        "(docs/schemas.md). " +
        "priority 0 to 9 (default 5): higher starts first in its queue. uniqueKey (or " +
        "unique.fields) with unique.scope Queued, Active or Window: while another job holds " +
        "the key, 409 with its jobId, or (unique.onConflict ReturnExisting) that job. 409 also " +
        "while a cluster is being upgraded to a version that knows unique jobs.")

  val listJobs =
    endpoint(Method.GET / "jobs")
      .query(HttpCodec.query[String]("queue").optional)
      .query(HttpCodec.query[String]("status").optional)
      .query(HttpCodec.query[Int]("limit").optional)
      .query(HttpCodec.query[String]("batch").optional)
      .query(HttpCodec.query[Int]("offset").optional)
      .query(HttpCodec.query[String]("q").optional)
      .query(HttpCodec.query[Int]("priority").optional)
      .out[List[Job]]
      .outErrors[ApiError](notFound, badRequest)
      ?? Doc.p("Newest jobs first. Filters: queue, status (e.g. Running), batch (a batch id), q (text in the " +
        "id, handler, key, payload, error or unique key), priority (0 to 9, exactly). limit " +
        "(default 100) and offset (default 0) page through the list. 400 for an unknown " +
        "status, 404 for an unknown queue.")

  val getJob =
    endpoint(Method.GET / "jobs" / string("id"))
      .out[JobDetails]
      .outErrors[ApiError](notFound, badRequest)
      ?? Doc.p("One job with its timeline, side effects and children.")

  val deleteJob =
    endpoint(Method.DELETE / "jobs" / string("id"))
      .out[Ack]
      .outErrors[ApiError](notFound, conflict)
      ?? Doc.p("Delete a job. A RUNNING job can not be deleted: 409 Conflict.")

  val stopJob =
    endpoint(Method.POST / "jobs" / string("id") / "stop")
      .out[Job]
      .outErrors[ApiError](notFound, conflict)
      ?? Doc.p("Stop a running job and REVERT its side effects (newest first).")

  val interruptJob =
    endpoint(Method.POST / "jobs" / string("id") / "interrupt")
      .out[Job]
      .outErrors[ApiError](notFound, conflict)
      ?? Doc.p("Interrupt a running job. Its side effects are kept.")

  val killJob =
    endpoint(Method.POST / "jobs" / string("id") / "kill")
      .out[Job]
      .outErrors[ApiError](notFound, conflict)
      ?? Doc.p("Force kill a running job that does not respond to stop or interrupt: it is " +
        "closed at once as Failed (errorCode killed) and not run again; its fiber is left " +
        "behind and may still finish a side effect it started. 409 if the job is not running.")

  val rescheduleJob =
    endpoint(Method.POST / "jobs" / string("id") / "reschedule")
      .in[RescheduleRequest]
      .out[Job]
      .outErrors[ApiError](notFound, badRequest, conflict)
      ?? Doc.p("Give a scheduled job a new time: once (delaySeconds, runAt, or runAtLocal in a " +
        "timeZone) or recurring (everySeconds, or cron in a timeZone). The new timing replaces " +
        "the old one. delaySeconds 0 runs it now. 409 when the job is no longer scheduled.")

  val runNow =
    endpoint(Method.POST / "jobs" / string("id") / "run-now")
      .out[Job]
      .outErrors[ApiError](notFound, conflict)
      ?? Doc.p("Run a scheduled job now. A job that runs once runs now instead of later; a " +
        "recurring job gets one extra run now (returned) and keeps its schedule.")

  val retryJob =
    endpoint(Method.POST / "jobs" / string("id") / "retry")
      .out[Job]
      .outErrors[ApiError](notFound, conflict)
      ?? Doc.p("Run an ended job again (Failed, Stopped, Interrupted, Cancelled or Dropped) from its " +
        "first attempt. The steps it saved are kept, so it goes on where it stopped. 409 for a job " +
        "that has not ended, succeeded, or is recurring.")

  val retryJobs =
    endpoint(Method.POST / "jobs" / "retry")
      .in[RetryJobs]
      .out[RetryResult]
      .outErrors[ApiError](badRequest, notFound)
      ?? Doc.p("Run many ended jobs again: every job that matches all the filters given (queue, " +
        "handler, errorCode, batch, ids; statuses is Failed unless given). With dryRun only the " +
        "count is returned. Recurring jobs are skipped.")

  val topUsage =
    endpoint(Method.GET / "usage")
      .query(HttpCodec.query[Int]("limit").optional)
      .query(HttpCodec.query[Boolean]("running").optional)
      .query(HttpCodec.query[String]("queue").optional)
      .out[TopUsage]
      .outErrors[ApiError](notFound, badRequest)
      ?? Doc.p("The jobs that used the most CPU, the most memory and allocated the most, biggest " +
        "first (limit 1 to 1000, default 10). Running jobs show what they used so far; running=true " +
        "shows only them. `memory` ranks script workers by the highest resident memory of their " +
        "process (and the programs it started); `allocated` ranks Scala handlers by the bytes they " +
        "allocated in the server's JVM (freed again by the garbage collector), so like is compared " +
        "with like. 404 for an unknown queue.")

  val listBatches =
    endpoint(Method.GET / "batches")
      .out[List[BatchInfo]]
      ?? Doc.p("Every batch (the jobs of one bulk enqueue) with its progress, newest first.")

  val getBatch =
    endpoint(Method.GET / "batches" / string("id"))
      .out[BatchInfo]
      .outErrors[ApiError](notFound, badRequest)
      ?? Doc.p("One batch with its progress: its jobs by status, and its callback job once it is done.")

  val retryBatch =
    endpoint(Method.POST / "batches" / string("id") / "retry")
      .out[RetryResult]
      .outErrors[ApiError](notFound, badRequest)
      ?? Doc.p("Run the jobs of a batch that ended without success again. Its callback was " +
        "enqueued once already; it is not enqueued a second time.")

  val listQueues =
    endpoint(Method.GET / "queues").out[List[QueueInfo]] ?? Doc.p("Queues with their sizes.")

  val pauseQueue =
    endpoint(Method.POST / "queues" / string("queueName") / "pause")
      .out[QueueInfo]
      .outErrors[ApiError](notFound, conflict)
      ?? Doc.p("Pause one queue: none of its jobs (and no new attempt of a running one) starts; " +
        "running jobs go on until they end; new jobs are still accepted and wait. Kept in the " +
        "project's log, so it survives restarts and, in a cluster, a new leader. 409 while a " +
        "cluster is being upgraded (until every node runs 0.10.0 or newer).")

  val resumeQueue =
    endpoint(Method.POST / "queues" / string("queueName") / "resume")
      .out[QueueInfo]
      .outErrors[ApiError](notFound, conflict)
      ?? Doc.p("Resume a paused queue: its jobs start again.")

  val busy =
    endpoint(Method.GET / "busy")
      .query(HttpCodec.query[String]("project").optional)
      .query(HttpCodec.query[Boolean]("local").optional)
      .out[BusyReport]
      ?? Doc.p("Every running job of every project, longest running first: project, queue, " +
        "handler, the node that runs it, start, attempt, progress, its newest timeline line, and " +
        "the CPU and memory it used so far. In a cluster the node that answers asks every other " +
        "node; `partial` is true and `nodes` says which did not answer. Also the paused queues. " +
        "project: only that project.")

  val system =
    endpoint(Method.GET / "system").out[SystemInfo] ??
      Doc.p("This server's version, uptime and resource usage (CPU, memory, threads, disk), " +
        "with a reading every 5 s for the last 10 minutes. In a cluster, the node that answers.")

  val quietState =
    endpoint(Method.GET / "quiet").out[QuietState] ??
      Doc.p("Whether this server is quiet, and how many jobs it still runs. In a cluster, the node that answers.")

  val quiet =
    endpoint(Method.POST / "quiet").out[QuietState] ??
      Doc.p("Quiet this server before a restart: no new job, and no new attempt of a running job, starts " +
        "in any project; running jobs go on until they end. New jobs are still accepted and wait. " +
        "Wait until running is 0, then restart. In a cluster, the node that answers.")

  val resume =
    endpoint(Method.POST / "resume").out[QuietState] ??
      Doc.p("End quiet mode: jobs start again.")

  val backup =
    endpoint(Method.GET / "backup")
      .query(HttpCodec.query[String]("queue").optional)
      .out[Backup]
      .outErrors[ApiError](notFound, badRequest)
      ?? Doc.p("Everything the server knows, as one JSON document: every job (any status, with " +
        "its payload, attempts, retry rules, saved steps and idempotency key), its timeline and " +
        "side effects, and the hub topics. With queue: only that queue's jobs (no topics). Keep " +
        "the answer as a file; POST /restore brings the state back.")

  val restore =
    endpoint(Method.POST / "restore")
      .query(HttpCodec.query[String]("queue").optional)
      .in[Backup]
      .out[RestoreResult]
      .outErrors[ApiError](notFound, badRequest)
      ?? Doc.p("Makes the server, or one queue, exactly as it was in a backup from GET /backup. " +
        "The jobs there now are removed (waiting ones leave their lanes, running ones are " +
        "interrupted), the backup's jobs, timelines and side effects are stored, and unfinished " +
        "jobs go on: enqueued and running ones are enqueued again (running ones go on after their " +
        "saved steps), scheduled ones wait for their time. A whole-server backup also replaces the " +
        "topics. With queue: only that queue's part of the backup. 400 when the backup has jobs " +
        "of queues or handlers this server does not have; then nothing changes.")

  val console =
    endpoint(Method.POST / "console")
      .in[ConsoleRequest]
      .out[ConsoleResponse]
      ?? Doc.p("Run one command of the command line tool on this server, like the dashboard's " +
        "Console page: for example `jobs --status Failed` or `enqueue emails send_email to=a@b.c`. " +
        "The answer is the text the tool prints and its exit code. Only the tool's commands run; " +
        "`watch` is not available here (use GET /events).")

  val listHandlers =
    endpoint(Method.GET / "handlers").out[List[String]] ?? Doc.p("Names of all job handlers.")

  val listTopics =
    endpoint(Method.GET / "topics").out[List[TopicInfo]] ?? Doc.p("Hub topics and subscribers.")

  val getTopic =
    endpoint(Method.GET / "topics" / string("name"))
      .out[TopicDetails]
      .outErrors[ApiError](notFound, badRequest)
      ?? Doc.p("One topic with its subscribers and the newest jobs its events created.")

  val createTopic =
    endpoint(Method.POST / "topics")
      .in[TopicRequest]
      .out[TopicInfo]
      .outErrors[ApiError](notFound, badRequest, conflict)
      ?? Doc.p("Create a topic, with or without subscribers. Every queue and handler must exist; 409 if the name is taken.")

  val updateTopic =
    endpoint(Method.PUT / "topics" / string("name"))
      .in[TopicUpdate]
      .out[TopicInfo]
      .outErrors[ApiError](notFound, badRequest)
      ?? Doc.p("Change a topic's description.")

  val deleteTopic =
    endpoint(Method.DELETE / "topics" / string("name"))
      .out[Ack]
      .outErrors[ApiError](notFound, badRequest)
      ?? Doc.p("Delete a topic and its subscribers. Jobs its events already created are kept.")

  val addSubscriber =
    endpoint(Method.POST / "topics" / string("name") / "subscribers")
      .in[SubscriberInfo]
      .out[TopicInfo]
      .outErrors[ApiError](notFound, badRequest, conflict)
      ?? Doc.p("Add a subscriber: from now on every event of the topic also becomes a job in its queue.")

  val updateSubscriber =
    endpoint(Method.PUT / "topics" / string("name") / "subscribers" / string("subscriber"))
      .in[SubscriberInfo]
      .out[TopicInfo]
      .outErrors[ApiError](notFound, badRequest)
      ?? Doc.p("Change a subscriber's queue, handler or extra values. The name in the path wins over the body's.")

  val removeSubscriber =
    endpoint(Method.DELETE / "topics" / string("name") / "subscribers" / string("subscriber"))
      .out[TopicInfo]
      .outErrors[ApiError](notFound, badRequest)
      ?? Doc.p("Remove a subscriber. Jobs it already created are kept.")

  val publish =
    endpoint(Method.POST / "topics" / string("name") / "publish")
      .in[PublishRequest]
      .out[PublishResponse]
      .outErrors[ApiError](notFound, badRequest)
      ?? Doc.p("Publish an event: every subscriber of the topic enqueues its own job.")

  val race =
    endpoint(Method.POST / "races")
      .in[RaceRequest]
      .out[RaceResponse]
      .outErrors[ApiError](notFound, badRequest, invalid)
      ?? Doc.p("Race two jobs: the first to succeed wins, the loser is cancelled and reverted.")

  val flow =
    endpoint(Method.POST / "flows")
      .in[FlowRequest]
      .out[FlowResponse]
      .outErrors[ApiError](notFound, badRequest, invalid)
      ?? Doc.p("A parent job that runs after all its children succeeded.")

  // The organization and its projects. These calls are not sent to a project: they manage them.
  val getOrg =
    endpoint(Method.GET / "org")
      .out[OrgInfo]
      ?? Doc.p("This server's organization (set when it was built or started, ZSTRAWBERRIES_ORG) with " +
        "every project, its queues and job counts, and in a cluster the node that leads it now.")

  val listProjects =
    endpoint(Method.GET / "projects")
      .out[List[ProjectInfo]]
      ?? Doc.p("Every project of the organization. `default` is the built-in project, whose queues " +
        "come from the server's code.")

  val createProject =
    endpoint(Method.POST / "projects")
      .in[NewProject]
      .out[ProjectInfo]
      .outErrors[ApiError](badRequest, conflict)
      ?? Doc.p("Create a project with its queues. It starts at once with its own workers, memory, " +
        "jobs, topics and log (in a cluster: its own Raft group and leader). Its jobs may use every " +
        "handler of the server (GET /handlers). The name is 1 to 40 lowercase letters, digits and '-'.")

  val getProject =
    endpoint(Method.GET / "projects" / string("project"))
      .out[ProjectInfo]
      .outErrors[ApiError](notFound, badRequest)
      ?? Doc.p("One project with its queues and job counts.")

  val updateProject =
    endpoint(Method.PUT / "projects" / string("project"))
      .in[ProjectChange]
      .out[ProjectInfo]
      .outErrors[ApiError](notFound, badRequest, conflict)
      ?? Doc.p("Change a project's title and/or replace its list of queues. The queues change " +
        "in the running project, without a restart: running jobs go on with the settings they " +
        "started with, waiting jobs keep their place. A queue that still has unfinished jobs " +
        "can not be removed (409).")

  val deleteProject =
    endpoint(Method.DELETE / "projects" / string("project"))
      .query(HttpCodec.query[String]("confirm"))
      .out[Ack]
      .outErrors[ApiError](notFound, badRequest, conflict)
      ?? Doc.p("Stop a project and delete its jobs, topics and log. `confirm` must be the project's " +
        "name again, so a typo removes nothing.")

  val enqueueMany =
    endpoint(Method.POST / "jobs" / "bulk")
      .in[BulkEnqueue]
      .out[BulkResult]
      .outErrors[ApiError](notFound, badRequest, conflict, rejected, invalid)
      ?? Doc.p("Enqueue one job per payload (for example the rows of a CSV file), now, at a time, or spread over a period. Everything is checked first: a bad request enqueues nothing.")

  val listScripts =
    endpoint(Method.GET / "scripts")
      .out[ScriptsInfo]
      ?? Doc.p("The project's script workers, whether this server runs scripts (ZSTRAWBERRIES_SCRIPTS) and which languages it has.")

  val getScript =
    endpoint(Method.GET / "scripts" / string("script"))
      .out[ScriptWorker]
      .outErrors[ApiError](notFound, badRequest)
      ?? Doc.p("One script worker with its code.")

  val createScript =
    endpoint(Method.POST / "scripts")
      .in[NewScriptWorker]
      .out[ScriptWorker]
      .outErrors[ApiError](badRequest, conflict)
      ?? Doc.p("Create a script worker. Jobs can name it as their handler at once. 409 if the name is taken or is a handler in the server's code; also 409 if the server does not run scripts.")

  val updateScript =
    endpoint(Method.PUT / "scripts" / string("script"))
      .in[ScriptWorkerChange]
      .out[ScriptWorker]
      .outErrors[ApiError](notFound, badRequest, conflict)
      ?? Doc.p("Change a script worker's code, language, description or timeout. Jobs that start after the change run the new code.")

  val deleteScript =
    endpoint(Method.DELETE / "scripts" / string("script"))
      .out[Ack]
      .outErrors[ApiError](notFound, conflict)
      ?? Doc.p("Remove a script worker. Refused (409) while unfinished jobs would run it.")

  val testScript =
    endpoint(Method.POST / "scripts" / string("script") / "test")
      .in[ScriptTest]
      .out[ScriptTestResult]
      .outErrors[ApiError](notFound, badRequest, conflict)
      ?? Doc.p("Run a script once with a payload and see its output, outside any job: nothing is stored. Give code and language to test code that is not saved yet.")

  val migrationLayouts =
    endpoint(Method.GET / "migrate" / "layouts")
      .out[List[RedisLayout]]
      ?? Doc.p("Layouts that come with the server (Sidekiq, Bull/BullMQ, Resque): where each keeps its jobs in Redis. Start from one to write the layout of any other job system.")

  val scanMigration =
    endpoint(Method.POST / "migrate" / "scan")
      .in[MigrationConnect]
      .out[MigrationScan]
      .outErrors[ApiError](notFound, badRequest)
      ?? Doc.p("Read the jobs in a Redis with a layout and say what copying them would do: what each source holds, queues and handlers with their match here, counts by state, a few sample jobs. Redis is only read.")

  val migrate =
    endpoint(Method.POST / "migrate")
      .in[MigrationRequest]
      .out[MigrationResult]
      .outErrors[ApiError](notFound, badRequest, rejected)
      ?? Doc.p("Copy the chosen jobs of a Redis, read with a layout, into this project. Each job keeps its payload and run time and gets the idempotency key <layout>:<queue>:<id>, so copying again adds only new jobs. With dryRun only counts. Redis is only read.")

  val offsiteStatus =
    endpoint(Method.GET / "backups")
      .out[OffsiteStatus]
      ?? Doc.p("Off-site backups to S3 (docs/backups.md): the bucket, schedule and " +
        "retention (never the credentials), the last success or error, and this node's " +
        "backups, newest first.")

  val offsiteNow =
    endpoint(Method.POST / "backups")
      .out[OffsiteBackup]
      .outErrors[OffsiteFailure](HttpCodec.error[OffsiteFailure.Refused](Status.Conflict),
        HttpCodec.error[OffsiteFailure.Failed](Status.BadGateway))
      ?? Doc.p("Back up now: the data directory (snapshots and log segments, encrypted if " +
        "encryption at rest is on) is uploaded with a manifest of SHA-256 checksums. " +
        "Answers when the upload is done. 409 when backups are not configured or one is " +
        "running, 502 when the bucket could not be written.")

  val migration = List(migrationLayouts, scanMigration, migrate)

  val batches = List(topUsage, listBatches, getBatch, retryBatch, retryJob, retryJobs)

  val scripts = List(listScripts, getScript, createScript, updateScript, deleteScript, testScript)

  val projects = List(getOrg, listProjects, createProject, getProject, updateProject, deleteProject)

  val all = projects ++ scripts ++ migration ++ batches ++ List(
    system, quietState, quiet, resume, console, backup, restore, offsiteStatus, offsiteNow,
    enqueue, enqueueMany, listJobs, getJob, deleteJob, stopJob, interruptJob, killJob,
    rescheduleJob, runNow,
    listQueues, pauseQueue, resumeQueue, busy, listHandlers,
    listTopics, getTopic, createTopic, updateTopic, deleteTopic,
    addSubscriber, updateSubscriber, removeSubscriber, publish, race, flow
  )
