// The AI tools as the model sees them: name, when to use it, and its arguments as JSON
// Schema. The MCP server and the built-in assistant offer exactly these. Write tools are
// only offered when ZSTRAWBERRIES_AI_WRITE=on. The list is fixed and in a fixed order, so
// the assistant's prompt prefix stays the same and its cache keeps working.
package zstrawberries.ai

import zio.json.ast.Json

final case class ToolSpec(
    name: String,
    title: String,
    description: String,
    schema: Json.Obj,
    write: Boolean = false,
    destructive: Boolean = false
)

object ToolSpecs:
  private def prop(kind: String, text: String, extra: (String, Json)*): (String, Json) =
    "" -> Json.Obj((List("type" -> Json.Str(kind), "description" -> Json.Str(text)) ++ extra)*)

  private def schema(
      props: List[(String, (String, Json))],
      required: List[String] = Nil): Json.Obj =
    Json.Obj(
      "type" -> Json.Str("object"),
      "properties" -> Json.Obj(props.map((name, p) => name -> p._2)*),
      "required" -> Json.Arr(required.map(Json.Str(_))*),
      "additionalProperties" -> Json.Bool(false)
    )

  private val statuses = List(
    "Scheduled",
    "Waiting",
    "Enqueued",
    "Running",
    "Succeeded",
    "Failed",
    "Stopped",
    "Interrupted",
    "Cancelled",
    "Dropped")

  private val project = "project" -> prop(
    "string",
    "Project name (see list_projects). Leave out for the project the user is looking at, or " +
    "'default'.")
  private val jobId = "job_id" -> prop("string", "The job id, or its first 8 or more characters.")
  private def since(default: Int) = "since_minutes" -> prop(
    "integer",
    s"Only jobs that changed in the last N minutes (default $default).",
    "minimum" -> Json.Num(1))
  private val queue = "queue" -> prop("string", "Only this queue.")

  val read: List[ToolSpec] = List(
    ToolSpec(
      "list_projects",
      "List projects",
      "List the organization's projects with their queues and job counts (and each project's " +
      "leader " +
        "node in a cluster). Call this first when the user names a project, team or app you do " +
        "not know, " +
        "or asks about everything.",
      schema(Nil)
    ),
    ToolSpec(
      "queue_overview",
      "Queue overview",
      "Every queue of a project: waiting and running jobs, jobs held by a rate limit, counts by " +
      "status, " +
        "and how many jobs succeeded and failed in the last 5 and 60 minutes. Use it for 'how " +
        "are the " +
        "queues', 'is anything stuck', 'what is running right now', or before digging into one " +
        "queue.",
      schema(List(project))
    ),
    ToolSpec(
      "search_jobs",
      "Search jobs",
      "Find jobs by status, queue, handler, text (in id, handler, key, payload or error) and " +
      "time. " +
        "Newest first. Use it to list running, failed or waiting jobs, or to find jobs of one " +
        "customer, " +
        "order or key.",
      schema(List(
        project,
        "status" -> prop(
          "string",
          "Only jobs with this status.",
          "enum" -> Json.Arr(statuses.map(Json.Str(_))*)),
        queue,
        "handler" -> prop("string", "Only jobs of this handler."),
        "text" -> prop(
          "string",
          "Text to look for in the id, handler, key, payload values or error."),
        "since_minutes" -> prop(
          "integer",
          "Only jobs that changed in the last N minutes.",
          "minimum" -> Json.Num(1)),
        "limit" -> prop(
          "integer",
          "Most jobs to return (default 20, at most 100).",
          "minimum" -> Json.Num(1),
          "maximum" -> Json.Num(100))
      ))
    ),
    ToolSpec(
      "get_job",
      "Get one job",
      "One job in full: status, attempts, error, payload, priority, unique key, runtime and " +
      "stuck limits, saved steps, its timeline (what happened, " +
        "when), its side effects (HTTP calls and SQL with their undo state) and its children. " +
        "Use it to " +
        "explain why a job failed, is slow or was retried.",
      schema(List(project, jobId), List("job_id"))
    ),
    ToolSpec(
      "recent_failures",
      "Recent failures",
      "Failed jobs of the last N minutes, grouped by queue, handler and error, most frequent " +
      "first, " +
        "with sample job ids; also jobs that failed an attempt and are being retried. Use it for " +
        "'why " +
        "did X fail', 'what is broken', 'any errors in the last hour'.",
      schema(List(project, since(60), queue))
    ),
    ToolSpec(
      "scheduled_jobs",
      "Scheduled jobs",
      "Jobs waiting for their time: one-off delayed jobs and recurring ones (cron or every N " +
      "seconds), " +
        "soonest first, with their next run. Use it for 'what runs tonight', 'which cron jobs " +
        "exist'.",
      schema(List(
        project,
        "limit" -> prop(
          "integer",
          "Most jobs to return (default 30, at most 100).",
          "minimum" -> Json.Num(1),
          "maximum" -> Json.Num(100))))
    ),
    ToolSpec(
      "server_health",
      "Server and cluster health",
      "This server: version, uptime, CPU, memory, disk, whether it is quiet (no new jobs start), " +
      "and in " +
        "a cluster the nodes, the leader of every project and each node's role. Use it for 'is " +
        "the " +
        "server ok', 'who is the leader', 'why does nothing start'.",
      schema(Nil)
    ),
    ToolSpec(
      "metrics_summary",
      "Metrics summary",
      "Throughput and failure rate per queue and handler over the last N minutes, the time from " +
        "enqueue to end, and the jobs that used the most CPU. Use it for 'how busy are we', " +
        "'which " +
        "handler is slow', 'what is the failure rate'.",
      schema(List(project, since(60)))
    ),
    ToolSpec(
      "list_batches",
      "List batches",
      "Bulk enqueues and file imports with their progress (total, finished, succeeded, failed). " +
      "Use it " +
        "for questions about imports, campaigns or batches.",
      schema(List(
        project,
        "limit" -> prop(
          "integer",
          "Most batches to return (default 10, at most 50).",
          "minimum" -> Json.Num(1),
          "maximum" -> Json.Num(50))))
    ),
    ToolSpec(
      "busy_jobs",
      "Busy: running jobs",
      "What runs right now in every project (in a cluster, on every node), longest running " +
        "first: queue, handler, node, start, attempt, progress, the newest timeline line, CPU " +
        "and memory so far, seconds since its last activity and whether it is stuck (no " +
        "activity for longer than its limit). Also the paused queues. Use it for 'what is " +
        "running', 'what is stuck' or 'why is nothing happening'.",
      schema(List(
        "project" -> prop("string", "Only this project. Leave out for every project."),
        "limit" -> prop(
          "integer",
          "Most jobs to return (default 30, at most 100).",
          "minimum" -> Json.Num(1),
          "maximum" -> Json.Num(100))))
    ),
    ToolSpec(
      "alert_incidents",
      "Alert incidents",
      "The project's alert incidents, newest first: the rule, severity, title, detail, how " +
        "often it fired, when it opened and was last seen, whether it is resolved or " +
        "acknowledged, and some job ids. Use it for 'what is alerting', 'why did we get an " +
        "alert' or 'is the problem from the alert gone'.",
      schema(List(
        project,
        "open_only" -> prop("boolean", "Only open incidents (default true).")))
    )
  )

  val write: List[ToolSpec] = List(
    ToolSpec(
      "retry_job",
      "Retry a job",
      "Run one ended job (Failed, Stopped, Interrupted, Cancelled, Dropped) again. It keeps its " +
      "saved " +
        "steps, so it goes on where it stopped. Only when the user asks for it.",
      schema(List(project, jobId), List("job_id")),
      write = true
    ),
    ToolSpec(
      "retry_failed_jobs",
      "Retry failed jobs",
      "Run many failed jobs again, filtered by queue, handler, error code and batch. Call it " +
      "with " +
        "dry_run true first to count them and tell the user; then without dry_run when they agree.",
      schema(List(
        project,
        queue,
        "handler" -> prop("string", "Only jobs of this handler."),
        "error_code" -> prop("string", "Only jobs that failed with this error code."),
        "batch" -> prop("string", "Only jobs of this batch id."),
        "dry_run" -> prop("boolean", "Only count, change nothing (default false).")
      )),
      write = true
    ),
    ToolSpec(
      "stop_job",
      "Stop a running job",
      "Stop a running job. With revert true (default) its side effects are undone, newest first; " +
      "with " +
        "revert false it is only interrupted and its side effects stay. Only when the user asks " +
        "for it.",
      schema(
        List(project, jobId, "revert" -> prop("boolean", "Undo its side effects (default true).")),
        List("job_id")),
      write = true,
      destructive = true
    ),
    ToolSpec(
      "cancel_scheduled_job",
      "Cancel a scheduled job",
      "Delete a job that is waiting for its time (Scheduled), so it does not run; a recurring " +
      "job stops " +
        "recurring. Only when the user asks for it.",
      schema(List(project, jobId), List("job_id")),
      write = true,
      destructive = true
    ),
    ToolSpec(
      "set_quiet",
      "Quiet or resume the server",
      "quiet true: no new job starts on this server, running jobs end (before a restart). quiet " +
      "false: " +
        "jobs start again. Only when the user asks for it.",
      schema(List("quiet" -> prop("boolean", "true to quiet, false to resume.")), List("quiet")),
      write = true
    ),
    ToolSpec(
      "pause_queue",
      "Pause a queue",
      "Pause one queue of a project: none of its jobs starts, running ones go on to their end, " +
        "new jobs are still accepted and wait. It stays paused across restarts until resumed. " +
        "Only when the user asks for it.",
      schema(List(project, "queue" -> prop("string", "The queue to pause.")), List("queue")),
      write = true
    ),
    ToolSpec(
      "resume_queue",
      "Resume a queue",
      "Resume a paused queue: its jobs start again. Only when the user asks for it.",
      schema(List(project, "queue" -> prop("string", "The queue to resume.")), List("queue")),
      write = true
    )
  )

  /** The tools to offer: write tools only in write mode. */
  def offered(write: Boolean): List[ToolSpec] = if write then read ++ this.write else read

  def find(name: String): Option[ToolSpec] = (read ++ write).find(_.name == name)
