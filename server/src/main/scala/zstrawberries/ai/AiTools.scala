// Runs the AI tools (see ToolSpecs) against the job system and answers compact JSON. The
// MCP server and the built-in assistant share this one implementation.
package zstrawberries.ai

import zio.*
import zio.http.*
import zio.json.*
import zio.json.ast.Json
import zstrawberries.model.*
import zstrawberries.ai.Compact.*

/** What a tool answered: JSON for the model, a short line for people, and whether it failed. */
final case class ToolOutcome(result: Json, summary: String, isError: Boolean = false):
  def text: String = Compact.render(result)

object ToolOutcome:
  def failed(message: String): ToolOutcome =
    ToolOutcome(Json.Obj("error" -> Json.Str(message)), message, isError = true)

final class AiTools(system: JobSystem, val write: Boolean):
  def specs: List[ToolSpec] = ToolSpecs.offered(write)

  /** Runs a tool. Unknown tools, and write tools while write mode is off, are errors. */
  def call(
      name: String,
      args: Json.Obj,
      defaultProject: String): ZIO[Client, Nothing, ToolOutcome] =
    val a = Args(args, defaultProject)
    val run: ZIO[Client, String, ToolOutcome] = name match
      case "list_projects"  => listProjects
      case "queue_overview" => queueOverview(a.project)
      case "search_jobs"    => searchJobs(a)
      case "get_job"        => a.required("job_id").flatMap(getJob(a.project, _))
      case "recent_failures" =>
        recentFailures(a.project, a.int("since_minutes", 60), a.str("queue"))
      case "scheduled_jobs"  => scheduled(a.project, a.int("limit", 30).min(100))
      case "server_health"   => health
      case "metrics_summary" => metrics(a.project, a.int("since_minutes", 60))
      case "list_batches"    => batches(a.project, a.int("limit", 10).min(50))
      case "busy_jobs"       => busy(a.str("project"), a.int("limit", 30).min(100))
      case "alert_incidents" => alertIncidents(a.project, a.bool("open_only", true))
      case w if !write && ToolSpecs.write.exists(_.name == w) =>
        ZIO.fail(s"$w is a write tool; it is off (ZSTRAWBERRIES_AI_WRITE=on turns write tools on)")
      case "retry_job"         => a.required("job_id").flatMap(retryJob(a.project, _))
      case "retry_failed_jobs" => retryMany(a)
      case "stop_job" => a.required("job_id").flatMap(stopJob(a.project, _, a.bool("revert", true)))
      case "cancel_scheduled_job" => a.required("job_id").flatMap(cancelScheduled(a.project, _))
      case "set_quiet"            => setQuiet(a.bool("quiet", true))
      case "pause_queue"          => a.required("queue").flatMap(pauseQueue(a.project, _, true))
      case "resume_queue"         => a.required("queue").flatMap(pauseQueue(a.project, _, false))
      case other                  => ZIO.fail(s"no tool named '$other'")
    run.catchAll(e => ZIO.succeed(ToolOutcome.failed(e)))

  /** A line that says what a call will do, before it runs (shown for confirmation). */
  def describe(name: String, args: Json.Obj, defaultProject: String): String =
    val a = Args(args, defaultProject)
    val in = s" in project ${a.project}"
    val id = a.str("job_id").fold("")(i => s" ${i.take(8)}")
    name match
      case "retry_job" => s"Run job$id again$in"
      case "retry_failed_jobs" =>
        val filters =
          List("queue", "handler", "error_code", "batch").flatMap(k => a.str(k).map(v => s"$k $v"))
        val what = if filters.isEmpty then "all failed jobs"
        else s"failed jobs with ${filters.mkString(", ")}"
        s"${if a.bool("dry_run", false) then "Count" else "Run again"} $what$in"
      case "stop_job" =>
        if a.bool("revert", true) then s"Stop job$id and undo its side effects$in"
        else s"Interrupt job$id (keep its side effects)$in"
      case "cancel_scheduled_job" => s"Cancel scheduled job$id$in"
      case "set_quiet" => if a.bool("quiet", true) then "Quiet this server (no new job starts)"
        else "Resume this server (jobs start again)"
      case "pause_queue" => s"Pause queue ${queueOf(a)}$in (none of its jobs starts)"
      case "resume_queue" => s"Resume queue ${queueOf(a)}$in (its jobs start again)"
      case other => s"$other$in"

  // ---- read tools ----

  private def listProjects: ZIO[Client, String, ToolOutcome] =
    system.org.map { org =>
      val rows = org.projects.map(p =>
        obj(
          "name" -> str(p.name),
          "title" -> str(p.title),
          "queues" -> strs(p.queues.map(_.name)),
          "jobs" -> num(p.jobs.toLong),
          "unfinished" -> num(p.unfinished.toLong),
          "running" -> num(p.running.toLong),
          "leader" -> opt(p.leader)
        ))
      ToolOutcome(
        obj(
          "organization" -> str(org.title),
          "cluster" -> bool(org.cluster),
          "projects" -> arr(rows)),
        s"${org.projects.size} project(s)")
    }

  private def queueOverview(project: String): ZIO[Client, String, ToolOutcome] =
    for
      queues <- system.get[List[QueueInfo]](project, "/queues")
      ended <- finished(project, None)
      quiet <- system.node(Method.GET, "/quiet").flatMap(r => system.decode[QuietState](r).option)
      now <- Clock.currentTime(java.util.concurrent.TimeUnit.MILLISECONDS)
    yield
      def within(minutes: Int, status: JobStatus, q: String) =
        ended.count(j =>
          j.queue == q && j.status == status && j.updatedAt >= now - minutes * 60000L).toLong
      val rows = queues.map { q =>
        val name = q.config.name
        obj(
          "name" -> str(name),
          "waiting" -> num(q.waiting.toLong),
          "running" -> num(q.running.toLong),
          "heldByRateLimit" -> (if q.heldByRate > 0 then num(q.heldByRate.toLong) else Json.Null),
          "paused" -> bool(q.paused),
          "oldestWaitSeconds" -> q.saturation.fold(Json.Null)(s => num(s.oldestWaitSeconds)),
          "scalingHint" -> opt(q.saturation.flatMap(_.hint)),
          "counts" -> counts(q.counts),
          "lanes" -> num(q.config.partitions.toLong),
          "maxAttempts" -> num(q.config.maxAttempts.toLong),
          "timeoutSeconds" -> num(q.config.timeoutSeconds),
          "rateLimit" -> opt(q.config.rateLimit.map(_.describe)),
          "succeededLast5m" -> num(within(5, JobStatus.Succeeded, name)),
          "failedLast5m" -> num(within(5, JobStatus.Failed, name)),
          "succeededLast60m" -> num(within(60, JobStatus.Succeeded, name)),
          "failedLast60m" -> num(within(60, JobStatus.Failed, name))
        )
      }
      val running = queues.map(_.running).sum
      ToolOutcome(
        obj(
          "project" -> str(project),
          "serverQuiet" -> quiet.fold(Json.Null)(s => bool(s.quiet)),
          "queues" -> arr(rows),
          "note" -> str("rates count the newest 5000 succeeded and 5000 failed jobs")
        ),
        s"${queues.size} queue(s) in $project, $running running"
      )

  private def searchJobs(a: Args): ZIO[Client, String, ToolOutcome] =
    val limit = a.int("limit", 20).min(100)
    val handler = a.str("handler")
    val since = a.intOpt("since_minutes")
    // Handler and time are filtered here, so then we ask the server for more jobs.
    val wide = handler.isDefined || since.isDefined
    val query = List("queue" -> a.str("queue"), "status" -> a.str("status"), "q" -> a.str("text"))
      .collect { case (k, Some(v)) => s"$k=${enc(v)}" } :+ s"limit=${
        if wide then 5000 else limit + 1
      }"
    for
      now <- Clock.currentTime(java.util.concurrent.TimeUnit.MILLISECONDS)
      jobs <- system.get[List[Job]](a.project, "/jobs?" + query.mkString("&"))
      hits = jobs.filter(j =>
        handler.forall(_ == j.handler) && since.forall(m => j.updatedAt >= now - m * 60000L))
    yield ToolOutcome(
      obj(
        "project" -> str(a.project),
        "found" -> num(hits.size.min(limit).toLong),
        "more" -> (if hits.size > limit then bool(true) else Json.Null),
        "jobs" -> arr(hits.take(limit).map(job(_))),
        "note" -> str(untrusted)
      ),
      s"${hits.size.min(limit)}${if hits.size > limit then "+" else ""} job(s) in ${a.project}" +
        List(a.str("status"), a.str("queue"), handler).flatten.mkString(" (", ", ", ")").replace(
          " ()",
          "")
    )

  private def getJob(project: String, id: String): ZIO[Client, String, ToolOutcome] =
    resolve(project, id).flatMap {
      case Left(candidates) =>
        ZIO.succeed(ToolOutcome(
          obj(
            "message" -> str(s"'$id' matches ${candidates.size} jobs; give more characters"),
            "jobs" -> arr(candidates.take(10).map(job(_)))),
          s"'$id' is ambiguous",
          isError = true
        ))
      case Right(full) =>
        system.get[JobDetails](project, s"/jobs/$full").map { d =>
          val j = d.job
          val timeline = d.timeline.takeRight(50).map(e =>
            obj(
              "at" -> time(e.at),
              "kind" -> str(e.kind.toString),
              "message" -> str(cut(e.message, 300))))
          val effects = d.sideEffects.map(s =>
            obj(
              "seq" -> num(s.seq.toLong),
              "kind" -> str(s.kind),
              "name" -> str(cut(s.name, 120)),
              "ok" -> bool(s.ok),
              "ms" -> num(s.durationMs),
              "undo" -> str(s.undo.toString),
              "error" -> opt(s.error.map(cut(_, 200)))
            ))
          val result = job(j, 2000).add(
            "payload" -> payload(j.payload, 30, 300),
            "progress" -> (if j.progress > 0 then num(j.progress.toLong) else Json.Null),
            "timeZone" -> opt(j.timeZone),
            "priority" -> str(Priority.describe(j.priority)),
            "uniqueKey" -> opt(j.unique.map(u => cut(u.key, 300))),
            "uniqueHeld" -> opt(j.unique.map(_.describe)),
            "maxRuntimeSeconds" -> j.maxRuntimeSeconds.fold(Json.Null)(num(_)),
            "stuckAfterSeconds" -> j.stuckAfterSeconds.fold(Json.Null)(num(_)),
            "savedSteps" -> strs(j.checkpoints.keys.toList.sorted.take(30)),
            "usage" -> j.usage.fold(Json.Null)(u =>
              obj(
                "cpuMillis" -> num(u.cpuMillis),
                "allocatedBytes" -> num(u.allocatedBytes),
                "peakRssBytes" -> num(u.peakRssBytes))),
            "timeline" -> arr(timeline),
            "timelineCut" -> (if d.timeline.size > 50 then
                                str(s"only the last 50 of ${d.timeline.size} events")
                              else Json.Null),
            "sideEffects" -> arr(effects),
            "children" -> arr(d.children.take(30).map(c =>
              obj(
                "id" -> str(c.id),
                "handler" -> str(c.handler),
                "status" -> str(c.status.toString)))),
            "note" -> str(untrusted)
          )
          ToolOutcome(result, s"job ${j.id.take(8)}: ${j.status} (${j.handler} in ${j.queue})")
        }
    }

  private def recentFailures(
      project: String,
      minutes: Int,
      queue: Option[String]): ZIO[Client, String, ToolOutcome] =
    for
      now <- Clock.currentTime(java.util.concurrent.TimeUnit.MILLISECONDS)
      from = now - minutes.max(1) * 60000L
      failed <- system.get[List[Job]](
        project,
        "/jobs?status=Failed&limit=5000" + queue.fold("")(q => s"&queue=${enc(q)}"))
      recent = failed.filter(_.updatedAt >= from)
      open <- system.get[List[Job]](
        project,
        "/jobs?limit=5000" + queue.fold("")(q => s"&queue=${enc(q)}"))
      retrying = open.filter(j => !j.status.isFinished && j.errorCode.isDefined)
    yield
      val groups = recent.groupBy(j =>
        (j.queue, j.handler, j.errorCode.getOrElse(""), shape(j.error.getOrElse(""))))
        .toList.sortBy((_, js) => -js.size).take(25)
        .map { case ((q, h, code, _), js) =>
          val sorted = js.sortBy(_.updatedAt)
          obj(
            "queue" -> str(q),
            "handler" -> str(h),
            "errorCode" -> (if code.isEmpty then Json.Null else str(code)),
            "error" -> opt(sorted.last.error.map(cut(_, 300))),
            "count" -> num(js.size.toLong),
            "first" -> time(sorted.head.updatedAt),
            "last" -> time(sorted.last.updatedAt),
            "sampleJobIds" -> strs(sorted.reverse.take(3).map(_.id))
          )
        }
      val retryRows = retrying.groupBy(j => (j.queue, j.handler, j.errorCode.getOrElse(""))).toList
        .sortBy((_, js) => -js.size).take(10).map { case ((q, h, c), js) =>
          obj(
            "queue" -> str(q),
            "handler" -> str(h),
            "errorCode" -> str(c),
            "count" -> num(js.size.toLong),
            "sampleJobIds" -> strs(js.take(3).map(_.id)))
        }
      ToolOutcome(
        obj(
          "project" -> str(project),
          "sinceMinutes" -> num(minutes.toLong),
          "failed" -> num(recent.size.toLong),
          "groups" -> arr(groups),
          "retryingNow" -> arr(retryRows),
          "note" -> str(untrusted)
        ),
        s"${recent.size} failed job(s) in $project in the last $minutes min, ${groups.size} " +
        "group(s)"
      )

  private def scheduled(project: String, limit: Int): ZIO[Client, String, ToolOutcome] =
    system.get[List[Job]](project, "/jobs?status=Scheduled&limit=5000").map { jobs =>
      val soonest = jobs.sortBy(_.runAt.getOrElse(Long.MaxValue))
      val rows = soonest.take(limit).map(j =>
        obj(
          "id" -> str(j.id),
          "queue" -> str(j.queue),
          "handler" -> str(j.handler),
          "nextRun" -> time(j.runAt),
          "cron" -> opt(j.cron),
          "everySeconds" -> j.everySeconds.fold(Json.Null)(num),
          "timeZone" -> opt(j.timeZone)
        ))
      ToolOutcome(
        obj(
          "project" -> str(project),
          "total" -> num(jobs.size.toLong),
          "recurring" -> num(jobs.count(_.isRecurring).toLong),
          "jobs" -> arr(rows)),
        s"${jobs.size} scheduled job(s) in $project (${jobs.count(_.isRecurring)} recurring)"
      )
    }

  private def health: ZIO[Client, String, ToolOutcome] =
    for
      info <- system.node(Method.GET, "/system").flatMap(system.decode[SystemInfo])
      quiet <- system.node(Method.GET, "/quiet").flatMap(system.decode[QuietState])
      cluster <- system.node(Method.GET, "/cluster").map(r =>
        if r.ok then r.body.fromJson[Json].toOption else None)
      org <- system.org
    yield
      val mb = 1024L * 1024L
      val server = obj(
        "version" -> str(info.version),
        "mode" -> str(info.mode),
        "host" -> str(info.host),
        "startedAt" -> time(info.startedAt),
        "uptimeMinutes" -> num((info.now - info.startedAt) / 60000L),
        "cpuProcess" -> num(info.current.cpu),
        "cpuSystem" -> num(info.current.systemCpu),
        "heapUsedMb" -> num(info.heapUsed / mb),
        "heapMaxMb" -> num(info.heapMax / mb),
        "threads" -> num(info.threads.toLong),
        "loadAverage" -> num(info.loadAverage),
        "diskFreeMb" -> num(info.diskFree / mb),
        "dataMb" -> num(info.dataBytes / mb)
      )
      val projects = org.projects.map(p =>
        obj(
          "name" -> str(p.name),
          "unfinished" -> num(p.unfinished.toLong),
          "running" -> num(p.running.toLong),
          "leader" -> opt(p.leader)))
      ToolOutcome(
        obj(
          "server" -> server,
          "quiet" -> bool(quiet.quiet),
          "runningJobs" -> num(quiet.running.toLong),
          "cluster" -> cluster.getOrElse(str("single server (no cluster)")),
          "projects" -> arr(projects)
        ),
        s"${info.mode}: ${if quiet.quiet then "quiet" else "working"}, ${quiet.running} running"
      )

  private def metrics(project: String, minutes: Int): ZIO[Client, String, ToolOutcome] =
    for
      now <- Clock.currentTime(java.util.concurrent.TimeUnit.MILLISECONDS)
      from = now - minutes.max(1) * 60000L
      ended <- finished(project, None).map(_.filter(_.updatedAt >= from))
      top <- system.get[TopUsage](project, "/usage?limit=5").option
    yield
      val rows =
        ended.groupBy(j => (j.queue, j.handler)).toList.sortBy((_, js) => -js.size).take(30).map {
          case ((q, h), js) =>
            val ok = js.count(_.status == JobStatus.Succeeded)
            val bad = js.count(_.status == JobStatus.Failed)
            val secs = js.map(j => (j.updatedAt - j.createdAt).max(0L) / 1000.0).sorted
            val p95 = secs((secs.size * 95 / 100).min(secs.size - 1))
            obj(
              "queue" -> str(q),
              "handler" -> str(h),
              "succeeded" -> num(ok.toLong),
              "failed" -> num(bad.toLong),
              "otherEnded" -> num((js.size - ok - bad).toLong),
              "failureRate" -> num(if js.isEmpty then 0.0 else bad.toDouble / js.size),
              "avgSecondsEnqueueToEnd" -> num(secs.sum / secs.size),
              "p95SecondsEnqueueToEnd" -> num(p95),
              "cpuMillis" -> num(js.flatMap(_.usage).map(_.cpuMillis).sum)
            )
        }
      val cpu = top.toList.flatMap(_.cpu).map(r =>
        obj(
          "id" -> str(r.id),
          "handler" -> str(r.handler),
          "cpuMillis" -> num(r.cpuMillis),
          "running" -> bool(r.running)))
      ToolOutcome(
        obj(
          "project" -> str(project),
          "sinceMinutes" -> num(minutes.toLong),
          "ended" -> num(ended.size.toLong),
          "perMinute" -> num(ended.size.toDouble / minutes.max(1)),
          "byHandler" -> arr(rows),
          "topCpu" -> arr(cpu),
          "note" -> str(
            "from the newest 5000 succeeded and 5000 failed jobs; enqueue-to-end includes waiting")
        ),
        s"${ended.size} job(s) ended in $project in the last $minutes min"
      )

  // The project's alert incidents (docs/alerts.md), newest first.
  private def alertIncidents(project: String, openOnly: Boolean): ZIO[Client, String, ToolOutcome] =
    system.get[List[Incident]](project, s"/alerts/incidents?open=$openOnly&limit=20").map { is =>
      val rows = is.map(i => obj(
        "id" -> str(i.id), "rule" -> str(i.ruleName), "severity" -> str(i.severity.toString),
        "title" -> str(i.title), "detail" -> str(cut(i.detail, 300)),
        "count" -> num(i.count.toLong),
        "opened" -> time(i.openedAt), "lastSeen" -> time(i.lastSeenAt),
        "resolved" -> time(i.resolvedAt), "acknowledgedBy" -> opt(i.ackedBy),
        "jobs" -> strs(i.jobs), "labels" -> obj(i.labels.toList.map((k, v) => k -> str(v))*)))
      ToolOutcome(obj("project" -> str(project), "incidents" -> arr(rows)),
        s"${is.size} ${if openOnly then "open " else ""}incident(s) in $project")
    }

  private def busy(project: Option[String], limit: Int): ZIO[Client, String, ToolOutcome] =
    val only = project.fold("")(p => s"?project=${enc(p)}")
    system.node(Method.GET, s"/busy$only").flatMap(system.decode[BusyReport]).map { r =>
      val rows = r.jobs.take(limit).map(j =>
        obj(
          "id" -> str(j.id),
          "project" -> str(j.project),
          "queue" -> str(j.queue),
          "handler" -> str(j.handler),
          "node" -> str(j.node),
          "started" -> time(j.startedAt),
          "runningSeconds" -> num(j.runningMillis / 1000),
          "attempt" -> str(s"${j.attempt} of ${j.maxAttempts}"),
          "progress" -> num(j.progress.toLong),
          "lastActivity" -> opt(j.activity.map(cut(_, 160))),
          "lastActivityAt" -> time(j.activityAt),
          "cpuMillis" -> num(j.cpuMillis),
          "memoryMb" -> num(j.memoryBytes / (1024L * 1024L)),
          "priority" -> num(j.priority.toLong),
          "idleSeconds" -> num(j.idleSeconds),
          "stuck" -> bool(j.stuck),
          "stuckAfterSeconds" -> j.stuckAfterSeconds.fold(Json.Null)(num(_)),
          "maxRuntimeSeconds" -> j.maxRuntimeSeconds.fold(Json.Null)(num(_))
        ))
      val missing = r.nodes.filterNot(_.answered).map(n => obj(
        "node" -> str(n.node), "reason" -> opt(n.message)))
      ToolOutcome(
        obj(
          "running" -> num(r.jobs.size.toLong),
          "stuck" -> num(r.jobs.count(_.stuck).toLong),
          "jobs" -> arr(rows),
          "pausedQueues" -> strs(r.pausedQueues.map(p => s"${p.project}/${p.queue}")),
          "partial" -> bool(r.partial),
          "nodesNotAnswering" -> arr(missing),
          "note" -> str(untrusted)
        ),
        s"${r.jobs.size} running" +
          (if r.jobs.exists(_.stuck) then s", ${r.jobs.count(_.stuck)} stuck" else "") +
          (if r.partial then " (some nodes did not answer)" else ""))
    }

  private def batches(project: String, limit: Int): ZIO[Client, String, ToolOutcome] =
    system.get[List[BatchInfo]](project, "/batches").map { list =>
      val rows = list.take(limit).map(b =>
        obj(
          "id" -> str(b.id),
          "name" -> str(cut(b.name, 120)),
          "queue" -> str(b.queue),
          "handler" -> str(b.handler),
          "total" -> num(b.total.toLong),
          "finished" -> num(b.finished.toLong),
          "succeeded" -> num(b.succeeded.toLong),
          "failed" -> num(b.failed.toLong),
          "done" -> bool(b.done),
          "created" -> time(b.createdAt),
          "ended" -> time(b.endedAt)
        ))
      ToolOutcome(
        obj("project" -> str(project), "total" -> num(list.size.toLong), "batches" -> arr(rows)),
        s"${list.size} batch(es) in $project")
    }

  // ---- write tools ----

  private def retryJob(project: String, id: String): ZIO[Client, String, ToolOutcome] =
    one(project, id).flatMap { full =>
      system.project(project, Method.POST, s"/jobs/$full/retry").flatMap(system.decode[Job]).map(
        j =>
          ToolOutcome(job(j), s"job ${j.id.take(8)} runs again: ${j.status}"))
    }

  private def retryMany(a: Args): ZIO[Client, String, ToolOutcome] =
    val req = RetryJobs(
      queue = a.str("queue"),
      handler = a.str("handler"),
      errorCode = a.str("error_code"),
      batch = a.str("batch"),
      dryRun = a.bool("dry_run", false))
    system.project(a.project, Method.POST, "/jobs/retry", Some(req.toJson)).flatMap(
      system.decode[RetryResult])
      .map(r =>
        ToolOutcome(
          obj(
            "retried" -> num(r.retried.toLong),
            "dropped" -> num(r.dropped.toLong),
            "skipped" -> num(r.skipped.toLong),
            "dryRun" -> bool(r.dryRun),
            "message" -> str(r.message),
            "ids" -> strs(r.ids.take(20))
          ),
          r.message
        ))

  private def stopJob(
      project: String,
      id: String,
      revert: Boolean): ZIO[Client, String, ToolOutcome] =
    one(project, id).flatMap { full =>
      val action = if revert then "stop" else "interrupt"
      system.project(project, Method.POST, s"/jobs/$full/$action").flatMap(system.decode[Job]).map(
        j =>
          ToolOutcome(job(j), s"job ${j.id.take(8)}: ${j.status}"))
    }

  private def cancelScheduled(project: String, id: String): ZIO[Client, String, ToolOutcome] =
    for
      full <- one(project, id)
      d <- system.get[JobDetails](project, s"/jobs/$full")
      _ <- ZIO.when(d.job.status != JobStatus.Scheduled)(
        ZIO.fail(
          s"job ${full.take(8)} is ${d.job.status}, not Scheduled; only scheduled jobs are " +
          "cancelled"))
      ack <- system.project(project, Method.DELETE, s"/jobs/$full").flatMap(system.decode[Ack])
    yield ToolOutcome(
      obj("message" -> str(ack.message)),
      s"scheduled job ${full.take(8)} cancelled")

  private def queueOf(a: Args): String = a.str("queue").getOrElse("?")

  private def pauseQueue(project: String, queue: String, on: Boolean)
      : ZIO[Client, String, ToolOutcome] =
    val verb = if on then "pause" else "resume"
    system.project(project, Method.POST, s"/queues/${enc(queue)}/$verb")
      .flatMap(system.decode[QueueInfo])
      .map(q => ToolOutcome(
        obj("project" -> str(project), "queue" -> str(q.config.name), "paused" -> bool(q.paused),
          "waiting" -> num(q.waiting.toLong), "running" -> num(q.running.toLong)),
        s"queue ${q.config.name} in $project ${if q.paused then "paused" else "resumed"}"))

  private def setQuiet(quiet: Boolean): ZIO[Client, String, ToolOutcome] =
    system.node(Method.POST, if quiet then "/quiet" else "/resume").flatMap(
      system.decode[QuietState]).map(s =>
      ToolOutcome(
        obj("quiet" -> bool(s.quiet), "running" -> num(s.running.toLong)),
        if s.quiet then s"server quiet, ${s.running} job(s) still running" else "server resumed"))

  // ---- helpers ----

  // The newest finished jobs that count for rates: succeeded and failed ones.
  private def finished(project: String, queue: Option[String]): ZIO[Client, String, List[Job]] =
    val q = queue.fold("")(n => s"&queue=${enc(n)}")
    system.get[List[Job]](project, s"/jobs?status=Succeeded&limit=5000$q")
      .zipWith(system.get[List[Job]](project, s"/jobs?status=Failed&limit=5000$q"))(_ ++ _)

  /** The full id of a job given by its first characters: Right(id), or Left(the matches). */
  private def resolve(project: String, id: String): ZIO[Client, String, Either[List[Job], String]] =
    val clean = id.trim
    if clean.isEmpty then ZIO.fail("job_id is empty")
    else
      system.project(project, Method.GET, s"/jobs/${enc(clean)}").flatMap { r =>
        if r.ok then ZIO.succeed(Right(clean))
        else if r.status != 404 then ZIO.fail(s"${r.status}: ${r.message}")
        else
          system.get[List[Job]](project, s"/jobs?q=${enc(clean)}&limit=5000").map(_.filter(
            _.id.startsWith(clean)))
            .flatMap {
              case Nil        => ZIO.fail(s"no job with id $clean in project $project")
              case one :: Nil => ZIO.succeed(Right(one.id))
              case many       => ZIO.succeed(Left(many))
            }
      }

  private def one(project: String, id: String): ZIO[Client, String, String] =
    resolve(project, id).flatMap {
      case Right(full) => ZIO.succeed(full)
      case Left(many) =>
        ZIO.fail(s"'$id' matches ${many.size} jobs; give more characters of the id")
    }

  // Errors that differ only in numbers or ids are the same error.
  private def shape(error: String): String =
    error.take(200).replaceAll("[0-9a-f]{8}-[0-9a-f-]{27}", "<id>").replaceAll("\\d+", "<n>")

  private def enc(s: String): String = java.net.URLEncoder.encode(s, "UTF-8")

  extension (o: Json.Obj)
    private def add(fields: (String, Json)*): Json.Obj =
      val extra = obj(fields*)
      Json.Obj((o.fields.filterNot((k, _) => extra.fields.exists(_._1 == k)) ++ extra.fields)*)

/** A tool's arguments, read leniently: numbers may come as text and the other way round. */
final case class Args(args: Json.Obj, defaultProject: String):
  private def field(name: String): Option[Json] = args.fields.collectFirst { case (`name`, v) => v }

  def str(name: String): Option[String] = field(name).collect {
    case Json.Str(s) => s.trim
    case Json.Num(n) => n.toString
  }.filter(_.nonEmpty)

  def required(name: String): IO[String, String] =
    ZIO.fromOption(str(name)).orElseFail(s"$name is missing")

  def intOpt(name: String): Option[Int] = field(name).collect {
    case Json.Num(n)                                 => n.intValue
    case Json.Str(s) if s.trim.toIntOption.isDefined => s.trim.toInt
  }.map(_.max(1))

  def int(name: String, default: Int): Int = intOpt(name).getOrElse(default)

  def bool(name: String, default: Boolean): Boolean = field(name).collect {
    case Json.Bool(b) => b
    case Json.Str(s)  => Set("true", "yes", "on", "1")(s.trim.toLowerCase)
  }.getOrElse(default)

  def project: String = str("project").getOrElse(defaultProject)
