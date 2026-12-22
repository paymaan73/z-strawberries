// The published API description (GET /openapi.json) and its reference page (GET /docs).
// zio-http generates the paths and schemas from Endpoints; this file adds what a reader of
// the reference needs: an introduction, groups (tags), summaries and operation ids for
// generated clients, the API key scheme, parameter descriptions, examples, the shared
// error responses, and the streaming endpoints that are not Endpoint values.
package zstrawberries.api

import zio.Chunk
import zio.http.*
import zio.json.*
import zio.json.ast.Json
import zio.http.endpoint.openapi.OpenAPIGen

object ApiDocs:
  /** The version in the jar manifest (set by sbt), or "dev" when run from sources. */
  val version: String = Option(getClass.getPackage.getImplementationVersion).getOrElse("dev")

  private val httpMethods = Set("get", "put", "post", "delete", "patch")

  private final case class Op(tag: String, id: String, summary: String)

  // path -> method -> how the operation is presented
  private val operations: Map[(String, String), Op] = Map(
    ("/jobs", "post")               -> Op("Jobs", "enqueueJob", "Enqueue or schedule a job"),
    ("/jobs", "get")                -> Op("Jobs", "listJobs", "List jobs"),
    ("/jobs/{id}", "get")           -> Op("Jobs", "getJob", "Get a job with its timeline"),
    ("/jobs/{id}", "delete")        -> Op("Jobs", "deleteJob", "Delete a job"),
    ("/jobs/{id}/stop", "post")     -> Op("Jobs", "stopJob", "Stop a job and revert its side effects"),
    ("/jobs/{id}/interrupt", "post")-> Op("Jobs", "interruptJob", "Interrupt a job and keep its side effects"),
    ("/jobs/{id}/kill", "post")     -> Op("Jobs", "killJob", "Force kill a stuck job"),
    ("/jobs/{id}/reschedule", "post")-> Op("Jobs", "rescheduleJob", "Give a scheduled job a new time"),
    ("/jobs/{id}/run-now", "post")  -> Op("Jobs", "runNow", "Run a scheduled job now"),
    ("/system", "get")              -> Op("Monitoring", "getSystem", "Server version, uptime and resource usage"),
    ("/quiet", "get")               -> Op("Operations", "getQuiet", "Is the server quiet, and how many jobs run"),
    ("/quiet", "post")              -> Op("Operations", "quiet", "Quiet the server: start no new job"),
    ("/resume", "post")             -> Op("Operations", "resume", "End quiet mode"),
    ("/backup", "get")              -> Op("Backup", "backup", "Download a backup of the server or one queue"),
    ("/restore", "post")            -> Op("Backup", "restore", "Restore a backup"),
    ("/console", "post")            -> Op("Monitoring", "runConsoleCommand", "Run a command line tool command"),
    ("/queues", "get")              -> Op("Queues", "listQueues", "List queues with their load"),
    ("/handlers", "get")            -> Op("Queues", "listHandlers", "List job handler names"),
    ("/queues/{queueName}/pause", "post") ->
      Op("Queues", "pauseQueue", "Pause a queue: start none of its jobs"),
    ("/queues/{queueName}/resume", "post") ->
      Op("Queues", "resumeQueue", "Resume a paused queue"),
    ("/busy", "get")                -> Op("Monitoring", "busy", "Running jobs of every project"),
    ("/topics", "get")              -> Op("Topics", "listTopics", "List hub topics and subscribers"),
    ("/topics/{name}/publish", "post") -> Op("Topics", "publishEvent", "Publish an event to a topic"),
    ("/topics", "post")             -> Op("Topics", "createTopic", "Create a topic"),
    ("/topics/{name}", "get")       -> Op("Topics", "getTopic", "Get a topic with its recent jobs"),
    ("/topics/{name}", "put")       -> Op("Topics", "updateTopic", "Change a topic's description"),
    ("/topics/{name}", "delete")    -> Op("Topics", "deleteTopic", "Delete a topic"),
    ("/topics/{name}/subscribers", "post") -> Op("Topics", "addSubscriber", "Add a subscriber"),
    ("/topics/{name}/subscribers/{subscriber}", "put") -> Op("Topics", "updateSubscriber", "Change a subscriber"),
    ("/topics/{name}/subscribers/{subscriber}", "delete") -> Op("Topics", "removeSubscriber", "Remove a subscriber"),
    ("/auth/me", "get")             -> Op("Access", "whoami", "Who the caller is and its roles"),
    ("/auth/config", "get")         -> Op("Access", "authConfig", "Is SSO on, are keys needed"),
    ("/auth/keys", "get")           -> Op("Access", "listKeys", "List named API keys"),
    ("/auth/keys", "post")          -> Op("Access", "createKey", "Create an API key"),
    ("/auth/keys/{id}", "get")      -> Op("Access", "getKey", "Get an API key"),
    ("/auth/keys/{id}", "delete")   -> Op("Access", "revokeKey", "Revoke an API key"),
    ("/auth/keys/{id}/rotate", "post") -> Op("Access", "rotateKey", "Give an API key a new token"),
    ("/auth/users", "get")          -> Op("Access", "listUsers", "List SSO users with grants"),
    ("/auth/users/{email}", "put")  -> Op("Access", "putUser", "Set an SSO user's grants"),
    ("/auth/users/{email}", "delete") -> Op("Access", "removeUser", "Forget an SSO user's grants"),
    ("/auth/users/{email}/revoke-sessions", "post") ->
      Op("Access", "revokeSessions", "End every session of an SSO user"),
    ("/auth/settings", "get")       -> Op("Access", "getSettings", "Audit settings"),
    ("/auth/settings", "put")       -> Op("Access", "putSettings", "Change the audit settings"),
    ("/audit", "get")               -> Op("Access", "queryAudit", "Query the audit log"),
    ("/audit/verify", "get")        -> Op("Access", "verifyAudit", "Check the audit hash chain"),
    ("/org", "get")                 -> Op("Projects", "getOrg", "This server's organization and its projects"),
    ("/projects", "get")            -> Op("Projects", "listProjects", "List projects"),
    ("/projects", "post")           -> Op("Projects", "createProject", "Create a project with its queues"),
    ("/projects/{project}", "get")  -> Op("Projects", "getProject", "Get a project"),
    ("/projects/{project}", "put")  -> Op("Projects", "updateProject", "Change a project's title or queues"),
    ("/projects/{project}", "delete") -> Op("Projects", "deleteProject", "Remove a project and its jobs"),
    ("/jobs/bulk", "post")          -> Op("Jobs", "enqueueMany", "Enqueue many jobs from a list of payloads"),
    ("/jobs/{id}/retry", "post")    -> Op("Jobs", "retryJob", "Run an ended job again"),
    ("/jobs/retry", "post")         -> Op("Jobs", "retryJobs", "Run many ended jobs again"),
    ("/usage", "get")               -> Op("Jobs", "topUsage", "The jobs that used the most CPU and memory"),
    ("/batches", "get")             -> Op("Batches", "listBatches", "List batches with their progress"),
    ("/batches/{id}", "get")        -> Op("Batches", "getBatch", "Get a batch with its progress"),
    ("/batches/{id}/retry", "post") -> Op("Batches", "retryBatch", "Run a batch's unsuccessful jobs again"),
    ("/migrate/layouts", "get")     -> Op("Migration", "migrationLayouts", "List the layouts of known job systems"),
    ("/migrate/scan", "post")       -> Op("Migration", "scanMigration", "Read the jobs in a Redis with a layout"),
    ("/migrate", "post")            -> Op("Migration", "migrate", "Copy jobs in from another job system"),
    ("/scripts", "get")             -> Op("Scripts", "listScripts", "List script workers and languages"),
    ("/scripts", "post")            -> Op("Scripts", "createScript", "Create a script worker"),
    ("/scripts/{script}", "get")    -> Op("Scripts", "getScript", "Get a script worker with its code"),
    ("/scripts/{script}", "put")    -> Op("Scripts", "updateScript", "Change a script worker"),
    ("/scripts/{script}", "delete") -> Op("Scripts", "deleteScript", "Remove a script worker"),
    ("/scripts/{script}/test", "post") -> Op("Scripts", "testScript", "Run a script once with a payload"),
    ("/races", "post")              -> Op("Workflows", "startRace", "Race two jobs"),
    ("/flows", "post")              -> Op("Workflows", "startFlow", "Start a flow (parent and children)")
  ) ++ alertOps ++ circuitOps ++ schemaOps ++ errorOps

  private def errorOps: Map[(String, String), Op] = Map( // a def: used above, before init
    ("/errors", "get") -> Op("Errors", "listErrorGroups", "Error groups"),
    ("/errors/{errorId}", "get") -> Op("Errors", "getErrorGroup", "One error group"),
    ("/errors/{errorId}/resolve", "post") ->
      Op("Errors", "resolveErrorGroup", "Mark an error group resolved"),
    ("/errors/{errorId}/ignore", "post") -> Op("Errors", "ignoreErrorGroup", "Ignore an error group"),
    ("/errors/{errorId}/reopen", "post") -> Op("Errors", "reopenErrorGroup", "Open an error group again"),
    ("/errors/{errorId}/retry", "post") ->
      Op("Errors", "retryErrorGroup", "Run the failed jobs of an error group again"),
    ("/webhooks/secrets", "get") -> Op("Webhooks", "listWebhookSecrets", "Webhook signing secrets"),
    ("/webhooks/secrets", "post") ->
      Op("Webhooks", "addWebhookSecret", "Add a webhook signing secret"),
    ("/webhooks/secrets/{secretId}", "delete") ->
      Op("Webhooks", "removeWebhookSecret", "Remove a webhook signing secret")
  )

  private def circuitOps: Map[(String, String), Op] = Map( // a def: used above, before init
    ("/circuits", "get") -> Op("Circuits", "listCircuits", "Circuit breakers per host"),
    ("/circuits/{host}", "get") -> Op("Circuits", "getCircuit", "Get one host's circuit"),
    ("/circuits/settings", "put") ->
      Op("Circuits", "saveCircuitDefaults", "Change the project's circuit settings"),
    ("/circuits/{host}/settings", "put") ->
      Op("Circuits", "saveCircuitHost", "Give a host its own circuit settings"),
    ("/circuits/{host}/settings", "delete") ->
      Op("Circuits", "removeCircuitHost", "Remove a host's own circuit settings"),
    ("/circuits/{host}/open", "post") -> Op("Circuits", "openCircuit", "Force a circuit open"),
    ("/circuits/{host}/close", "post") -> Op("Circuits", "closeCircuit", "Force a circuit closed"),
    ("/circuits/{host}/reset", "post") ->
      Op("Circuits", "resetCircuit", "Reset a circuit to automatic")
  )

  private def alertOps: Map[(String, String), Op] = Map( // a def: used above, before init
    ("/alerts", "get") -> Op("Alerts", "getAlerts", "Alert rules, channels and incidents"),
    ("/alerts/incidents", "get") -> Op("Alerts", "listIncidents", "List incidents"),
    ("/alerts/incidents/{incidentId}", "get") -> Op("Alerts", "getIncident", "Get an incident"),
    ("/alerts/incidents/{incidentId}/ack", "post") ->
      Op("Alerts", "ackIncident", "Acknowledge an incident"),
    ("/alerts/rules", "post") -> Op("Alerts", "createAlertRule", "Add an alert rule"),
    ("/alerts/rules/{ruleId}", "put") -> Op("Alerts", "updateAlertRule", "Change an alert rule"),
    ("/alerts/rules/{ruleId}", "delete") ->
      Op("Alerts", "deleteAlertRule", "Remove an alert rule"),
    ("/alerts/channels/{channelName}", "put") ->
      Op("Alerts", "saveAlertChannel", "Add or change a channel"),
    ("/alerts/channels/{channelName}", "delete") ->
      Op("Alerts", "deleteAlertChannel", "Remove a channel"),
    ("/alerts/channels/{channelName}/test", "post") ->
      Op("Alerts", "testAlertChannel", "Send a test message")
  )

  private def schemaOps: Map[(String, String), Op] = Map( // a def: used above, before init
    ("/schemas", "get") -> Op("Schemas", "listSchemas", "Learned payload schemas"),
    ("/schemas/{handler}", "get") -> Op("Schemas", "getSchema", "A handler's payload schema"),
    ("/schemas/{handler}", "put") -> Op("Schemas", "editSchema", "Write a schema by hand"),
    ("/schemas/{handler}/history", "get") -> Op("Schemas", "schemaHistory", "Schema versions"),
    ("/schemas/{handler}/export", "get") ->
      Op("Schemas", "exportSchema", "Export a schema as JSON Schema"),
    ("/schemas/{handler}/import", "post") ->
      Op("Schemas", "importSchema", "Import a JSON Schema"),
    ("/schemas/{handler}/pin", "post") -> Op("Schemas", "pinSchema", "Freeze a schema"),
    ("/schemas/{handler}/unpin", "post") -> Op("Schemas", "unpinSchema", "Let a schema learn"),
    ("/schemas/{handler}/settings", "put") ->
      Op("Schemas", "saveSchemaSettings", "Mode and learning thresholds"),
    ("/schemas/{handler}/settings", "delete") ->
      Op("Schemas", "removeSchemaSettings", "Back to the project's schema settings")
  )

  private val parameterText = Map(
    "id"     -> "The job id (a UUID), as returned when the job was enqueued.",
    "name"   -> "The topic name.",
    "subscriber" -> "The subscriber name, unique within its topic.",
    "queue"  -> "Only jobs of this queue.",
    "status" -> "Only jobs in this status: Scheduled, Waiting, Enqueued, Running, Succeeded, Failed, Stopped, Interrupted, Cancelled or Dropped.",
    "limit"  -> "The most jobs to return, newest first. Default 100 (10 for /usage).",
    "offset" -> "Skip this many of the newest matching jobs first: the next page starts at offset + limit.",
    "q"      -> "Text to find, ignoring case, in the job's id, handler, key, payload values or error.",
    "batch"  -> "Only the jobs of this batch (its id, like batch-1a2b3c4d).",
    "running" -> "true: only the jobs running now.",
    "project" -> "The project name.",
    "host"    -> "A host the jobs call, like api.stripe.com, or a service the jobs name, like service:billing.",
    "errorId" -> "The error group's id (16 hex characters).",
    "secretId" -> "The webhook signing secret's id.",
    "confirm" -> "The project's name again.",
    "script"  -> "The script worker's name (it is also the handler name jobs use).",
    "queueName" -> "The queue's name.",
    "local"   -> "true: only this node's running jobs (no fan-out to the other cluster nodes).",
    "incidentId" -> "The incident's id.",
    "ruleId" -> "The alert rule's id.",
    "channelName" -> "The channel's name.",
    "open" -> "true: only open incidents.",
    "version" -> "A schema version number (default: the current one).",
    "handler" -> "The handler's name (the job type); * for the project's schema settings."
  )

  private val intro =
    """z-strawberries runs background jobs: it keeps them in queues, runs them with workers, records every side effect a job makes (HTTP calls, SQL queries) and can revert them when a job is stopped.
      |
      |## Authentication
      |When the server has API keys (`ZSTRAWBERRIES_API_KEYS`), every call needs `Authorization: Bearer <key>`. Without keys the API is open. To try calls from this page, put a key in the **API key** box at the top.
      |
      |## Organization and projects
      |A server belongs to one organization, fixed when it is built or started (`ZSTRAWBERRIES_ORG`). The organization has projects, created and changed at any time. Every project has its own queues, workers, memory, jobs, topics and log, and in a cluster its own Raft group with its own leader, so projects are spread over the nodes. The job handlers are the server's code and are shared. Every call below (jobs, queues, topics, backup, events, console) goes to one project:
      |
      |- the path prefix `/projects/<project>`, for example `GET /projects/shop/jobs`, or
      |- the header `X-Project: shop`, or
      |- the `zs_project` cookie (the dashboard's project picker sets it),
      |- or else the built-in project `default`, whose queues the server's code sets up.
      |
      |## Errors
      |Errors have a JSON body `{"message": "..."}` and one of these status codes:
      |
      |- `400` the request is invalid (JSON that can not be read, a missing field, an unknown status, a bad cron line)
      |- `401` the API key is missing or wrong
      |- `404` no such job, queue, handler or topic
      |- `409` the job's state does not allow the action (for example deleting a running job)
      |- `422` the payload breaks its handler's enforced schema (the answer lists the problems)
      |- `429` the queue is full and drops new jobs
      |- `503` cluster mode only: no leader right now; retry after the `Retry-After` header
      |
      |## Retries, saved progress and idempotency
      |A failed attempt has an error code: the one a handler gives (`user_not_found`), `timeout`, or the exception's class name. Retry rules (`retry` on a job, then on its queue) match it and decide: `Retry` (with `maxAttempts` and a `Fixed` or `Exponential` backoff), `Fail` at once, or `FixThenRetry`: run a `followUp` job (create the missing user), then try again. `Retry` and `Fail` can enqueue a `followUp` when the job gives up. Handlers save finished steps; a retry, or a run after a restart, starts after the last saved step (see `checkpoints` on a job). An `idempotencyKey` makes `POST /jobs` enqueue at most once: the same key returns the same job.
      |
      |## Live updates
      |`GET /events` streams every timeline event as Server-Sent Events; `GET /events?job=<id>` only one job's.
      |
      |## Clients
      |Ruby, Python and Go clients are in the repository under `clients/`; the command line tool (`z-strawberries help`) uses the same API. Generate a client for another language from this document.""".stripMargin

  private val tags = Json.Arr(
    tag("Jobs", "Enqueue, schedule, inspect, stop, interrupt and delete jobs."),
    tag("Queues", "Queues, their lanes and load, and the job handlers the server knows."),
    tag("Topics", "The hub: one published event becomes a job for every subscriber. Topics and subscribers can be created, changed and removed at any time; changes are stored and survive restarts."),
    tag("Workflows", "Races (first to succeed wins) and flows (a parent after its children)."),
    tag("Monitoring", "Server resource usage, live events and Prometheus metrics."),
    tag("Projects", "The organization and its projects. Every project has its own queues, memory, jobs, topics and log; in a cluster its own leader."),
    tag("Batches", "The jobs of one bulk enqueue (a file import, for example) form a batch: its progress is followed as a whole, its unsuccessful jobs can be run again together, and a callback job is enqueued once when every job has ended."),
    tag("Migration", "Copy waiting, scheduled, retrying and running jobs in from another job system that keeps them in Redis. A layout says where it keeps them; Sidekiq, Bull/BullMQ and Resque come with the server, and any other is written the same way. Redis is only read."),
    tag("Scripts", "Script workers: job handlers written in JavaScript, Python or Ruby from the dashboard, the command line or the API. A script reads the payload as JSON on stdin and writes progress, checkpoints and an error code as lines on stdout. Off unless the server runs with ZSTRAWBERRIES_SCRIPTS=on."),
    tag("Operations", "Quiet mode, for restarts and rolling updates: the server starts no new job and lets the running ones end. A stop signal (SIGTERM) does the same by itself, waits up to ZSTRAWBERRIES_SHUTDOWN_TIMEOUT_SECONDS for running jobs, then stops."),
    tag("Backup", "Save the whole state (or one queue) as a file and bring it back exactly."),
    tag("Alerts", "Alert rules (a job failed, a failure rate, a backlog, a stuck job, a " +
      "paused queue, a cluster node or project in trouble), the channels that carry the " +
      "messages (Slack, webhook, email, Microsoft Teams) and the incidents they open. One " +
      "incident sends one message and one when it is resolved. Kept in the project's log; " +
      "in a cluster the project's leader alone runs the rules."),
    tag("Circuits", "Circuit breakers per downstream host: when a host the jobs call keeps " +
      "failing, its circuit opens and the jobs that call it are held (not failed, no attempt " +
      "counted); after a cool-down trial jobs go through, and on success everything resumes. " +
      "States can be forced by hand; see docs/circuit-breaker.md."),
    tag("Schemas", "Payload schemas learned from the jobs that arrive, per handler: the " +
      "fields with their types and presence, versions with what changed, and drift (a field " +
      "missing, a type changed). Pin, edit, import or export a schema as JSON Schema; mode " +
      "Enforce refuses a payload that breaks it with 422. Only paths, types and counts are " +
      "kept, never a value."),
    tag("Errors", "Error groups: every failed attempt grouped by job kind (payload job_class, " +
      "else the handler), error class and normalized message (ids, numbers, strings and " +
      "query strings replaced), with counts, distinct jobs, a sample message, the newest " +
      "backtrace and failures per hour. Resolve, ignore or reopen a group, or run its failed " +
      "jobs again; a resolved group that fails again is open again. See docs/errors.md."),
    tag("Webhooks", "The secrets that sign the calls of the webhook handler (X-ZS-Signature: " +
      "v1=HMAC-SHA256 of the timestamp and body), two at most for a rotation. Never shown in " +
      "full after they are created; see docs/rails.md."),
    tag("Workers", "Pull workers: programs outside the server (a Rails, Node, Python or PHP " +
      "app) that lease the jobs of external queues, report a heartbeat while they run one, " +
      "and complete, fail or release (hand back) it. A leased job is Running like any other; a lease that is not " +
      "renewed in time fails the attempt with LeaseExpired. Errors of these calls are " +
      "{\"message\": ...}, except 409, which is {\"error\": \"lease_lost\", \"message\": ...}. " +
      "See docs/workers.md."),
    tag("Files", "Files uploaded for the stream_import handler, which reads a large CSV or " +
      "JSON Lines file in one job and hands its rows to the app in chunks. A file is kept on " +
      "the node that received it, for ZSTRAWBERRIES_UPLOAD_KEEP_DAYS days; see " +
      "docs/stream-imports.md."),
    tag("Access", "Roles (viewer, operator, admin, worker) per organization or project, named API " +
      "keys (shown once, stored hashed), SSO users and the hash-chained audit log of every " +
      "change. Only with access control on; see docs/security.md.")
  )

  private def tag(name: String, text: String) =
    Json.Obj("name" -> Json.Str(name), "description" -> Json.Str(text))

  private def errorRef(text: String) = Json.Obj(
    "description" -> Json.Str(text),
    "content" -> Json.Obj("application/json" -> Json.Obj("schema" -> Json.Obj("$ref" -> Json.Str("#/components/schemas/Error"))))
  )

  // Paths served by plain routes (streams and metrics), described by hand.
  private val extraPaths: Json.Obj = """{
    "/events": {"get": {
      "tags": ["Monitoring"], "operationId": "streamEvents", "summary": "Stream live timeline events",
      "description": "Server-Sent Events. Each message's data is one TimelineEvent as JSON. The connection stays open; browsers reconnect by themselves.",
      "parameters": [{"name": "job", "in": "query", "required": false, "schema": {"type": "string"},
        "description": "Only the events of this job."}],
      "responses": {"200": {"description": "An endless event stream.",
        "content": {"text/event-stream": {"schema": {"$ref": "#/components/schemas/TimelineEvent"}}}},
        "401": {"$ref": "#/components/responses/Unauthorized"}}}},
    "/metrics": {"get": {
      "tags": ["Monitoring"], "operationId": "getMetrics", "summary": "Prometheus metrics",
      "description": "Counters and histograms in the Prometheus text format: jobs by queue and status, durations, queue depth.",
      "responses": {"200": {"description": "Metrics", "content": {"text/plain": {"schema": {"type": "string"}}}},
        "401": {"$ref": "#/components/responses/Unauthorized"}}}},
    "/workers/lease": {"post": {
      "tags": ["Workers"], "operationId": "leaseJobs", "summary": "Lease jobs of external queues",
      "description": "Long-poll: answers as soon as at least one job is leased, or after waitSeconds (at most 30) with no jobs. Queues are checked in the order given; priorities, key order, pause, quiet mode, rate limits and circuits apply as for the server's own workers. A leased job is Running. Defaults: max 1 (at most 100), leaseSeconds 60 (1 to 3600), waitSeconds 20. 400 for a queue that is not external, 404 for an unknown queue. See docs/workers.md.",
      "requestBody": {"required": true, "content": {"application/json": {"schema": {
        "type": "object", "required": ["worker", "queues"],
        "properties": {"worker": {"type": "string"}, "queues": {"type": "array", "items": {"type": "string"}},
          "max": {"type": "integer"}, "leaseSeconds": {"type": "integer"}, "waitSeconds": {"type": "integer"}}},
        "example": {"worker": "host-1:4242", "queues": ["default", "mailers"], "max": 5, "leaseSeconds": 60, "waitSeconds": 20}}}},
      "responses": {"200": {"description": "The leased jobs (none after the wait).", "content": {"application/json": {"schema": {
        "type": "object", "properties": {"jobs": {"type": "array", "items": {"$ref": "#/components/schemas/LeasedJob"}}}}}}},
        "400": {"$ref": "#/components/responses/BadRequest"},
        "401": {"$ref": "#/components/responses/Unauthorized"}}}},
    "/jobs/{id}/heartbeat": {"post": {
      "tags": ["Workers"], "operationId": "heartbeat", "summary": "Extend a lease and report progress",
      "description": "leaseSeconds defaults to the lease's own length; progress is 0 to 100. stop is true when the job was stopped, interrupted, timed out or killed: abort it and report fail. 409 lease_lost when the lease expired or is no longer the caller's.",
      "parameters": [{"name": "id", "in": "path", "required": true, "schema": {"type": "string"}}],
      "requestBody": {"required": true, "content": {"application/json": {"schema": {
        "type": "object", "required": ["leaseToken"],
        "properties": {"leaseToken": {"type": "string"}, "leaseSeconds": {"type": "integer"}, "progress": {"type": "integer"}}}}}},
      "responses": {"200": {"description": "OK", "content": {"application/json": {"schema": {
        "type": "object", "properties": {"ok": {"type": "boolean"}, "stop": {"type": "boolean"}, "leaseExpiresAt": {"type": "integer"}}}}}},
        "409": {"$ref": "#/components/responses/LeaseLost"},
        "401": {"$ref": "#/components/responses/Unauthorized"}}}},
    "/jobs/{id}/complete": {"post": {
      "tags": ["Workers"], "operationId": "completeJob", "summary": "Report a leased job done",
      "description": "The attempt succeeds; result (any JSON) is kept on the job as the checkpoint result. Answers once the job is Succeeded. 409 lease_lost when the lease is gone, or the job was stopped meanwhile.",
      "parameters": [{"name": "id", "in": "path", "required": true, "schema": {"type": "string"}}],
      "requestBody": {"required": true, "content": {"application/json": {"schema": {
        "type": "object", "required": ["leaseToken"],
        "properties": {"leaseToken": {"type": "string"}, "result": {}}}}}},
      "responses": {"200": {"description": "OK", "content": {"application/json": {"schema": {"$ref": "#/components/schemas/WorkerAck"}}}},
        "409": {"$ref": "#/components/responses/LeaseLost"},
        "401": {"$ref": "#/components/responses/Unauthorized"}}}},
    "/jobs/{id}/fail": {"post": {
      "tags": ["Workers"], "operationId": "failJob", "summary": "Report a leased job failed",
      "description": "The attempt fails with the error \"error_class: error\" (default class RuntimeError); the error class is the code retry rules match. The same path as a webhook's failure answer: the failure is grouped (GET /errors), backtrace (at most 50 lines) is kept with the attempt (GET /jobs/{id} failures), retry false fails the job now, without further attempts, and service counts the failure for the circuit service:<name>. After a stop the report is noted and answers stopped true.",
      "parameters": [{"name": "id", "in": "path", "required": true, "schema": {"type": "string"}}],
      "requestBody": {"required": true, "content": {"application/json": {"schema": {
        "type": "object", "required": ["leaseToken"],
        "properties": {"leaseToken": {"type": "string"}, "error_class": {"type": "string"}, "error": {"type": "string"},
          "backtrace": {"type": "array", "items": {"type": "string"}}, "retry": {"type": "boolean"}, "service": {"type": "string"}}},
        "example": {"leaseToken": "6f1c...", "error_class": "RuntimeError", "error": "boom", "backtrace": ["app/jobs/x.rb:12:in `perform'"], "retry": true, "service": "urmcore"}}}},
      "responses": {"200": {"description": "OK", "content": {"application/json": {"schema": {"$ref": "#/components/schemas/WorkerAck"}}}},
        "409": {"$ref": "#/components/responses/LeaseLost"},
        "401": {"$ref": "#/components/responses/Unauthorized"}}}},
    "/jobs/{id}/release": {"post": {
      "tags": ["Workers"], "operationId": "releaseJob", "summary": "Hand a leased job back",
      "description": "For a worker that shuts down before it finished the job: the attempt does not count and the job goes back to its queue (Enqueued) for the next lease call. After a stop it answers stopped true and changes nothing. 409 lease_lost when the lease is gone.",
      "parameters": [{"name": "id", "in": "path", "required": true, "schema": {"type": "string"}}],
      "requestBody": {"required": true, "content": {"application/json": {"schema": {
        "type": "object", "required": ["leaseToken"],
        "properties": {"leaseToken": {"type": "string"}}}}}},
      "responses": {"200": {"description": "OK", "content": {"application/json": {"schema": {"$ref": "#/components/schemas/WorkerAck"}}}},
        "409": {"$ref": "#/components/responses/LeaseLost"},
        "401": {"$ref": "#/components/responses/Unauthorized"}}}},
    "/files": {"post": {
      "tags": ["Files"], "operationId": "uploadFile", "summary": "Upload a file for stream_import",
      "description": "The request body is the raw file (any content type), written to disk as it arrives. The file belongs to the project and lives on the node that received it (in a cluster, give stream_import a URL instead). Larger than ZSTRAWBERRIES_UPLOAD_MAX_MB (default 2048): 413. Deleted ZSTRAWBERRIES_UPLOAD_KEEP_DAYS (default 7) days after the upload. Use the answer's id as the source upload:<id>. See docs/stream-imports.md.",
      "parameters": [{"name": "name", "in": "query", "required": false, "schema": {"type": "string"},
        "description": "The file's name, like users.csv (shown in lists)."}],
      "requestBody": {"required": true, "content": {"application/octet-stream": {"schema": {"type": "string", "format": "binary"}}}},
      "responses": {"201": {"description": "Kept.", "content": {"application/json": {"schema": {"$ref": "#/components/schemas/UploadedFile"}}}},
        "413": {"description": "The file is larger than the limit.", "content": {"application/json": {"schema": {"$ref": "#/components/schemas/Error"}}}},
        "401": {"$ref": "#/components/responses/Unauthorized"}}},
      "get": {
      "tags": ["Files"], "operationId": "listFiles", "summary": "List uploaded files",
      "description": "The project's files on this node, newest first.",
      "responses": {"200": {"description": "OK", "content": {"application/json": {"schema": {
        "type": "array", "items": {"$ref": "#/components/schemas/UploadedFile"}}}}},
        "401": {"$ref": "#/components/responses/Unauthorized"}}}},
    "/files/{id}": {"delete": {
      "tags": ["Files"], "operationId": "deleteFile", "summary": "Delete an uploaded file",
      "parameters": [{"name": "id", "in": "path", "required": true, "schema": {"type": "string"},
        "description": "The file's id, as POST /files answered."}],
      "responses": {"200": {"description": "Deleted.", "content": {"application/json": {"schema": {"$ref": "#/components/schemas/Ack"}}}},
        "404": {"description": "No such file in the project.", "content": {"application/json": {"schema": {"$ref": "#/components/schemas/Error"}}}},
        "401": {"$ref": "#/components/responses/Unauthorized"}}}},
    "/jobs/{id}/rejects": {"get": {
      "tags": ["Jobs"], "operationId": "jobRejects", "summary": "Rejected rows of a stream_import job (CSV)",
      "description": "The first 1000 rows a stream_import job rejected (rows the app answered as rejected and rows that could not be read), as CSV with the columns row, error and data. The job's checkpoint rows_rejected counts all of them. 404 when the job has none.",
      "parameters": [{"name": "id", "in": "path", "required": true, "schema": {"type": "string"}}],
      "responses": {"200": {"description": "OK", "content": {"text/csv": {"schema": {"type": "string"},
        "example": "row,error,data\r\n7,email is not valid,\"7,sara,not-an-email\"\r\n"}}},
        "404": {"description": "No such job, or it rejected no row.", "content": {"application/json": {"schema": {"$ref": "#/components/schemas/Error"}}}},
        "401": {"$ref": "#/components/responses/Unauthorized"}}}},
    "/workers": {"get": {
      "tags": ["Workers"], "operationId": "listWorkers", "summary": "Pull workers of the project",
      "description": "The workers that called in the last 5 minutes or hold a job: their queues, first and last call, whether a lease call of theirs waits now, and the jobs they hold.",
      "responses": {"200": {"description": "OK", "content": {"application/json": {"schema": {
        "type": "array", "items": {"type": "object", "properties": {"name": {"type": "string"},
          "queues": {"type": "array", "items": {"type": "string"}}, "firstSeenAt": {"type": "integer"},
          "lastSeenAt": {"type": "integer"}, "polling": {"type": "boolean"},
          "jobs": {"type": "array", "items": {"type": "object"}}}}}}}},
        "401": {"$ref": "#/components/responses/Unauthorized"}}}}
  }""".fromJson[Json.Obj].fold(e => sys.error(s"extra paths: $e"), identity)

  // Shapes used only by the paths described by hand above.
  private val extraSchemas: Json.Obj = """{
    "LeasedJob": {"type": "object",
      "required": ["id", "queue", "handler", "payload", "attempt", "maxAttempts", "leaseToken", "leaseExpiresAt", "timeoutSeconds"],
      "properties": {"id": {"type": "string"}, "queue": {"type": "string"}, "handler": {"type": "string"},
        "payload": {"type": "object", "additionalProperties": {"type": "string"}},
        "attempt": {"type": "integer"}, "maxAttempts": {"type": "integer"}, "leaseToken": {"type": "string"},
        "leaseExpiresAt": {"type": "integer", "description": "Epoch milliseconds."},
        "timeoutSeconds": {"type": "integer", "description": "The attempt fails after this long, lease or not."}}},
    "UploadedFile": {"type": "object", "required": ["id", "name", "bytes", "sha256", "createdAt"],
      "properties": {"id": {"type": "string"}, "name": {"type": "string"}, "bytes": {"type": "integer"},
        "sha256": {"type": "string"}, "createdAt": {"type": "integer", "description": "Epoch milliseconds."}},
      "example": {"id": "0b8f3c52-6a1e-4c1f-9d0e-2f7a1c9e4b11", "name": "users.csv", "bytes": 48213377, "sha256": "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08", "createdAt": 1766400000000}},
    "WorkerAck": {"type": "object", "properties": {"ok": {"type": "boolean"}, "stopped": {"type": "boolean"}}},
    "LeaseLost": {"type": "object", "required": ["error", "message"],
      "properties": {"error": {"type": "string", "enum": ["lease_lost"]}, "message": {"type": "string"}}}
  }""".fromJson[Json.Obj].fold(e => sys.error(s"extra schemas: $e"), identity)

  private val examples: Map[String, Json] = Map(
    "EnqueueRequest" -> """{"queue": "billing", "handler": "bill_customer", "payload": {"customer": "sara", "amount": "42.00", "to": "sara@example.com"}, "idempotencyKey": "order-1001", "retry": [{"error": "network_error", "action": "Retry", "maxAttempts": 5, "backoffMillis": 500, "backoff": "Fixed"}]}""".fromJson[Json].toOption.get,
    "RetryRule" -> """{"error": "user_not_found", "action": "FixThenRetry", "maxAttempts": 3, "followUp": {"queue": "default", "handler": "create_customer"}}""".fromJson[Json].toOption.get,
    "ConsoleRequest" -> """{"line": "jobs --status Failed --limit 5"}""".fromJson[Json].toOption.get,
    "TopicRequest" -> """{"name": "order_paid", "description": "An order was paid in the shop.", "subscribers": [{"name": "receipt", "queue": "emails", "handler": "send_email"}, {"name": "erp", "queue": "webhooks", "handler": "webhook", "extra": {"url": "https://erp.example.com/hooks/orders"}}]}""".fromJson[Json].toOption.get,
    "SubscriberInfo" -> """{"name": "receipt", "queue": "emails", "handler": "send_email", "extra": {"template": "receipt"}}""".fromJson[Json].toOption.get,
    "RescheduleRequest" -> """{"cron": "0 9 * * 1-5", "timeZone": "Asia/Tehran"}""".fromJson[Json].toOption.get,
    "PublishRequest" -> """{"payload": {"email": "sara@example.com", "app_id": "shop-7"}}""".fromJson[Json].toOption.get
  )

  // Field descriptions for the request a client sends most.
  private val enqueueFields = Map(
    "queue"        -> "The queue the job waits in. GET /queues lists them.",
    "handler"      -> "The code that runs the job. GET /handlers lists them.",
    "payload"      -> "The job's input: string names and string values.",
    "key"          -> "Partition key: jobs with the same key run one after another, in order.",
    "delaySeconds" -> "Run once, this many seconds from now.",
    "runAt"        -> "Run once at this time, in epoch milliseconds.",
    "everySeconds" -> "Run again every N seconds (a recurring job).",
    "cron"         -> "Run on a cron schedule (minute hour day month weekday), read in UTC."
  )

  /** The OpenAPI document as JSON, with everything above added. */
  lazy val json: Json = // lazy: built after every value below is ready
    val generated = OpenAPIGen.fromEndpoints("z-strawberries API", version,
      Endpoints.all ++ ReplayEndpoints.all ++ zstrawberries.alerts.AlertEndpoints.all ++
        CircuitEndpoints.all ++ zstrawberries.schemas.SchemaEndpoints.all ++ ErrorEndpoints.all ++
        zstrawberries.security.SecurityEndpoints.all).toJson
    generated.fromJson[Json.Obj].fold(e => sys.error(s"openapi: $e"), enrich)

  def jsonText: String = json.toJsonPretty

  private def enrich(doc: Json.Obj): Json =
    val paths = field(doc, "paths").map { (path, item) =>
      path -> Json.Obj(obj(item).fields.collect {
        case (method, op) if httpMethods(method) => method -> operation(path, method, obj(op))
      }.toSeq*)
    }
    val schemas = field(field(doc, "components"), "schemas").map { (name, schema) =>
      name -> this.schema(name, obj(schema))
    }
    Json.Obj(
      "openapi" -> doc.get(zio.json.ast.JsonCursor.field("openapi")).getOrElse(Json.Str("3.1.0")),
      "info" -> Json.Obj(
        "title" -> Json.Str("z-strawberries API"),
        "version" -> Json.Str(version),
        "description" -> Json.Str(intro)
      ),
      "servers" -> Json.Arr(Json.Obj("url" -> Json.Str("/"), "description" -> Json.Str("This server"))),
      "tags" -> tags,
      "security" -> Json.Arr(Json.Obj("apiKey" -> Json.Arr())),
      "paths" -> Json.Obj((paths ++ extraPaths.fields).toSeq*),
      "components" -> Json.Obj(
        "schemas" -> Json.Obj((schemas ++ extraSchemas.fields :+ ("Error" -> errorSchema)).toSeq*),
        "responses" -> Json.Obj(
          "Unauthorized" -> errorRef("Missing or wrong API key."),
          "BadRequest" -> errorRef("The request is invalid."),
          "LeaseLost" -> Json.Obj(
            "description" -> Json.Str("The lease expired or is no longer the caller's: stop working on the job."),
            "content" -> Json.Obj("application/json" -> Json.Obj("schema" ->
              Json.Obj("$ref" -> Json.Str("#/components/schemas/LeaseLost")))))),
        "securitySchemes" -> Json.Obj(
          "apiKey" -> Json.Obj(
            "type" -> Json.Str("http"),
            "scheme" -> Json.Str("bearer"),
            "description" -> Json.Str("One of the server's API keys (ZSTRAWBERRIES_API_KEYS).")
          )
        )
      )
    )

  private val errorSchema = Json.Obj(
    "type" -> Json.Str("object"),
    "required" -> Json.Arr(Json.Str("message")),
    "properties" -> Json.Obj("message" -> Json.Obj("type" -> Json.Str("string"))),
    "example" -> Json.Obj("message" -> Json.Str("job 1cf0d6ef-... is running; stop or interrupt it first"))
  )

  private def operation(path: String, method: String, op: Json.Obj): Json =
    val info = operations.get(path -> method)
    val params = op.fields.collectFirst { case ("parameters", Json.Arr(ps)) => ps }.getOrElse(Chunk.empty).map { p =>
      val o = obj(p)
      val name = o.fields.collectFirst { case ("name", Json.Str(n)) => n }.getOrElse("")
      Json.Obj((o.fields.filterNot(_._1 == "description") ++ parameterText.get(name).map(t => "description" -> Json.Str(t))).toSeq*)
    }
    val responses = op.fields.collectFirst { case ("responses", r: Json.Obj) => r }.getOrElse(Json.Obj()).fields.map {
      case ("200", r) => "200" -> Json.Obj((obj(r).fields.filterNot(_._1 == "description") :+ ("description" -> Json.Str("OK"))).toSeq*)
      case (code, _)  => code -> errorRef(errorText(code))
    } :+ ("401" -> Json.Obj("$ref" -> Json.Str("#/components/responses/Unauthorized")))
    val kept = op.fields.filterNot((k, _) => Set("parameters", "responses", "tags", "summary", "operationId", "description")(k))
    val description = op.fields.collectFirst { case ("description", Json.Str(t)) => t.trim }
    Json.Obj(
      (info.toList.flatMap(i => List(
        "tags" -> Json.Arr(Json.Str(i.tag)),
        "summary" -> Json.Str(i.summary),
        "operationId" -> Json.Str(i.id)
      )) ++ description.map("description" -> Json.Str(_)) ++ kept ++
        Option.when(params.nonEmpty)("parameters" -> Json.Arr(params)) :+
        ("responses" -> Json.Obj(responses.toSeq*))).toSeq*
    )

  private def errorText(code: String): String =
    code match
      case "400" => "The request is invalid (for example an unknown status or a bad cron line)."
      case "404" => "No such job, queue, handler or topic."
      case "409" => "The job's state does not allow this (for example it is running, or not running)."
      case "429" => "The queue is full and drops new jobs."
      case other => s"Error $other."

  // zio-schema writes "If not set, this field defaults to ..." on optional fields: replace it.
  private def schema(name: String, s: Json.Obj): Json =
    val props = field(s, "properties").map { (prop, value) =>
      val o = obj(value).fields.filterNot(_._1 == "description")
      val text = if name == "EnqueueRequest" then enqueueFields.get(prop) else None
      prop -> Json.Obj((o ++ text.map("description" -> Json.Str(_))).toSeq*)
    }
    val base = s.fields.filterNot((k, _) => k == "properties" || k == "description")
    Json.Obj((base ++ Option.when(props.nonEmpty)("properties" -> Json.Obj(props.toSeq*)) ++
      examples.get(name).map("example" -> _)).toSeq*)

  private def field(o: Json.Obj, name: String): Json.Obj =
    o.fields.collectFirst { case (`name`, v: Json.Obj) => v }.getOrElse(Json.Obj())

  private def obj(j: Json): Json.Obj = j match
    case o: Json.Obj => o
    case _           => Json.Obj()

  extension (o: Json.Obj)
    private def map(f: (String, Json) => (String, Json)): Chunk[(String, Json)] = o.fields.map(f.tupled)

