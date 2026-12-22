// One function per HTTP endpoint of the z-strawberries server that the dashboard uses.
// The request and response types are the shared model, the same classes the server uses.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import scala.scalajs.js.URIUtils.encodeURIComponent
import zio.json.*
import zstrawberries.model.*

object ServerApi:
  def queues: EventStream[Reply[List[QueueInfo]]] = Http.get("/queues")

  /** The pull workers of the project (docs/workers.md). */
  def pullWorkers: EventStream[Reply[List[ExternalWorker]]] = Http.get("/workers")

  /** Only the names of the queues (no names if the call failed). For drop-down lists. */
  def queueNames: EventStream[List[String]] =
    queues.map(_.toOption.toList.flatten.map(_.config.name))

  def backupText(queue: Option[String]): EventStream[Reply[String]] =
    Http.text("/backup" + queue.fold("")(q => s"?queue=${encodeURIComponent(q)}"))

  /** The backup file's text is sent as it is, not decoded and encoded again. */
  def restore(backupText: String, queue: Option[String]): EventStream[Reply[RestoreResult]] =
    Http.post("/restore" + queue.fold("")(q => s"?queue=${encodeURIComponent(q)}"), backupText)

  def console(line: String): EventStream[Reply[ConsoleResponse]] =
    Http.post("/console", ConsoleRequest(line).toJson)

  def system: EventStream[Reply[SystemInfo]] = Http.get("/system")

  def quietState: EventStream[Reply[QuietState]] = Http.get("/quiet")
  def quiet: EventStream[Reply[QuietState]]      = Http.post("/quiet", "")
  def resume: EventStream[Reply[QuietState]]     = Http.post("/resume", "")

  def org: EventStream[Reply[OrgInfo]] = Http.get("/org")

  /** Running jobs of every project (and in a cluster of every node), longest first. */
  def busy(project: Option[String]): EventStream[Reply[BusyReport]] =
    Http.get("/busy" + project.fold("")(p => s"?project=${encodeURIComponent(p)}"))

  private def inProject(project: String) = s"/projects/${encodeURIComponent(project)}"

  /** Stop (revert) or interrupt a running job of any project, for the Busy page. */
  def stopIn(project: String, id: String): EventStream[Reply[Job]] =
    Http.post(s"${inProject(project)}/jobs/$id/stop", "")
  def interruptIn(project: String, id: String): EventStream[Reply[Job]] =
    Http.post(s"${inProject(project)}/jobs/$id/interrupt", "")
  /** Force kill: closes the job as Failed at once, without waiting for it. */
  def killIn(project: String, id: String): EventStream[Reply[Job]] =
    Http.post(s"${inProject(project)}/jobs/$id/kill", "")

  /** Pause or resume one queue of the project shown, or of another project. */
  def pauseQueue(name: String, on: Boolean): EventStream[Reply[QueueInfo]] =
    Http.post(s"/queues/${encodeURIComponent(name)}/${pauseVerb(on)}", "")
  def pauseQueueIn(project: String, name: String, on: Boolean): EventStream[Reply[QueueInfo]] =
    Http.post(s"${inProject(project)}/queues/${encodeURIComponent(name)}/${pauseVerb(on)}", "")
  private def pauseVerb(on: Boolean) = if on then "pause" else "resume"

  /** Circuit breakers per host (docs/circuit-breaker.md). */
  def circuits: EventStream[Reply[CircuitOverview]] = Http.get("/circuits")

  /** Force a host's circuit open or closed ("open", "close"), or reset it ("reset"). */
  def circuitAction(host: String, action: String): EventStream[Reply[CircuitInfo]] =
    Http.post(s"/circuits/${encodeURIComponent(host)}/$action", "")

  def saveCircuitDefaults(s: CircuitSettings): EventStream[Reply[CircuitSettings]] =
    Http.put("/circuits/settings", s.toJson)

  /** Error groups (docs/errors.md), newest first; status open, resolved, ignored or all. */
  def errorGroups(status: String, limit: Int = 200): EventStream[Reply[List[ErrorGroup]]] =
    Http.get(s"/errors?status=${encodeURIComponent(status)}&limit=$limit")

  def errorGroup(id: String): EventStream[Reply[ErrorGroupDetails]] =
    Http.get(s"/errors/${encodeURIComponent(id)}")

  /** Resolve, ignore or reopen an error group ("resolve", "ignore", "reopen"). */
  def errorAction(id: String, verb: String): EventStream[Reply[ErrorGroup]] =
    Http.post(s"/errors/${encodeURIComponent(id)}/$verb", ErrorStatusRequest().toJson)

  /** Runs the failed jobs of an error group again. */
  def retryErrorGroup(id: String): EventStream[Reply[RetryResult]] =
    Http.post(s"/errors/${encodeURIComponent(id)}/retry", "")

  /** The project's webhook signing secrets (last 4 characters only). */
  def webhookSecrets: EventStream[Reply[WebhookSecrets]] = Http.get("/webhooks/secrets")

  def addWebhookSecret(secret: Option[String]): EventStream[Reply[CreatedWebhookSecret]] =
    Http.post("/webhooks/secrets", NewWebhookSecret(secret).toJson)

  def removeWebhookSecret(id: String): EventStream[Reply[WebhookSecrets]] =
    Http.delete(s"/webhooks/secrets/${encodeURIComponent(id)}")

  /** Every cluster node as it reports itself (404 on a single server). */
  def clusterOverview: EventStream[Reply[ClusterOverview]] = Http.get("/cluster/overview")

  def drainNode(id: String, on: Boolean): EventStream[Reply[zio.json.ast.Json]] =
    Http.post(s"/cluster/nodes/${encodeURIComponent(id)}/${if on then "drain" else "undrain"}", "")

  def createProject(req: NewProject): EventStream[Reply[ProjectInfo]] = Http.post("/projects", req.toJson)

  def changeProject(name: String, change: ProjectChange): EventStream[Reply[ProjectInfo]] =
    Http.put(s"/projects/${encodeURIComponent(name)}", change.toJson)

  def deleteProject(name: String): EventStream[Reply[Ack]] =
    Http.delete(s"/projects/${encodeURIComponent(name)}?confirm=${encodeURIComponent(name)}")

  def handlers: EventStream[Reply[List[String]]] = Http.get("/handlers")

  def topics: EventStream[Reply[List[TopicInfo]]] = Http.get("/topics")

  /** Newest jobs first. None means "no filter"; `search` is text found by the server in the
    * id, handler, key, payload or error of every job. */
  def jobs(queue: Option[String], status: Option[String], limit: Int, batch: Option[String] = None,
      search: Option[String] = None, priority: Option[String] = None)
      : EventStream[Reply[List[Job]]] =
    val filters = queue.map("queue" -> _).toList ++ status.map("status" -> _).toList ++
      batch.map("batch" -> _).toList ++ search.map("q" -> _).toList ++
      priority.map("priority" -> _).toList
    val query   = (filters :+ ("limit" -> limit.toString))
      .map((name, value) => s"$name=${encodeURIComponent(value)}")
      .mkString("&")
    Http.get(s"/jobs?$query")

  def job(id: String): EventStream[Reply[JobDetails]] = Http.get(s"/jobs/$id")

  /** A job of another project (to find where a shared link belongs). */
  def jobIn(project: String, id: String): EventStream[Reply[JobDetails]] =
    Http.get(s"/projects/${encodeURIComponent(project)}/jobs/$id")

  def stop(id: String): EventStream[Reply[Job]] = Http.post(s"/jobs/$id/stop", "")

  def interrupt(id: String): EventStream[Reply[Job]] = Http.post(s"/jobs/$id/interrupt", "")

  def kill(id: String): EventStream[Reply[Job]] = Http.post(s"/jobs/$id/kill", "")

  def reschedule(id: String, req: RescheduleRequest): EventStream[Reply[Job]] =
    Http.post(s"/jobs/$id/reschedule", req.toJson)

  def runNow(id: String): EventStream[Reply[Job]] = Http.post(s"/jobs/$id/run-now", "")

  def delete(id: String): EventStream[Reply[Ack]] = Http.delete(s"/jobs/$id")

  /** Runs an ended job (Failed, Stopped, Interrupted, Cancelled, Dropped) again. */
  def retryJob(id: String): EventStream[Reply[Job]] = Http.post(s"/jobs/$id/retry", "")

  /** Replays an ended job in a sandbox (docs/replay.md) and answers the comparison. */
  def replay(id: String, req: RehearsalRequest): EventStream[Reply[Rehearsal]] =
    Http.post(s"/jobs/$id/replays", req.toJson)

  def replays(id: String): EventStream[Reply[List[RehearsalSummary]]] =
    Http.get(s"/jobs/$id/replays")

  def replayOf(id: String, replay: String): EventStream[Reply[Rehearsal]] =
    Http.get(s"/jobs/$id/replays/${encodeURIComponent(replay)}")

  /** Runs the job again for real with the payload of a replay that worked. */
  def promoteReplay(id: String, replay: String): EventStream[Reply[Job]] =
    Http.post(s"/jobs/$id/replays/${encodeURIComponent(replay)}/promote", "")

  /** Runs the ended jobs that match the filters again; with dryRun only counts them. */
  def retryJobs(req: RetryJobs): EventStream[Reply[RetryResult]] = Http.post("/jobs/retry", req.toJson)

  // Batches: the jobs of one bulk enqueue (a file import), followed as a whole.
  private def batchUrl(id: String) = s"/batches/${encodeURIComponent(id)}"

  /** Newest first. */
  def batches: EventStream[Reply[List[BatchInfo]]] = Http.get("/batches")

  def batch(id: String): EventStream[Reply[BatchInfo]] = Http.get(batchUrl(id))

  /** Runs the jobs of the batch that ended without success again. */
  def retryBatch(id: String): EventStream[Reply[RetryResult]] = Http.post(s"${batchUrl(id)}/retry", "")

  /** The jobs that used the most CPU, memory (script workers) and allocation (Scala
    * handlers), biggest first. Running jobs show what they used so far; `running` shows only them. */
  def usage(limit: Int, running: Boolean, queue: Option[String]): EventStream[Reply[TopUsage]] =
    val query = List(Some("limit" -> limit.toString), Option.when(running)("running" -> "true"),
      queue.map("queue" -> _)).flatten.map((k, v) => s"$k=${encodeURIComponent(v)}").mkString("&")
    Http.get(s"/usage?$query")

  def enqueue(request: EnqueueRequest): EventStream[Reply[Job]] =
    Http.post("/jobs", request.toJson)

  private def topicUrl(name: String) = s"/topics/${encodeURIComponent(name)}"

  def topic(name: String): EventStream[Reply[TopicDetails]] = Http.get(topicUrl(name))

  def createTopic(req: TopicRequest): EventStream[Reply[TopicInfo]] = Http.post("/topics", req.toJson)

  def describeTopic(name: String, description: String): EventStream[Reply[TopicInfo]] =
    Http.put(topicUrl(name), TopicUpdate(description).toJson)

  def deleteTopic(name: String): EventStream[Reply[Ack]] = Http.delete(topicUrl(name))

  def subscribe(topic: String, s: SubscriberInfo): EventStream[Reply[TopicInfo]] =
    Http.post(s"${topicUrl(topic)}/subscribers", s.toJson)

  def resubscribe(topic: String, s: SubscriberInfo): EventStream[Reply[TopicInfo]] =
    Http.put(s"${topicUrl(topic)}/subscribers/${encodeURIComponent(s.name)}", s.toJson)

  def unsubscribe(topic: String, name: String): EventStream[Reply[TopicInfo]] =
    Http.delete(s"${topicUrl(topic)}/subscribers/${encodeURIComponent(name)}")

  def publish(topic: String, payload: Map[String, String])
      : EventStream[Reply[PublishResponse]] =
    Http.post(s"/topics/${encodeURIComponent(topic)}/publish", PublishRequest(payload).toJson)

  // Script workers: handlers written as scripts, stored with the project.
  private def scriptUrl(name: String) = s"/scripts/${encodeURIComponent(name)}"

  def scripts: EventStream[Reply[ScriptsInfo]] = Http.get("/scripts")

  def script(name: String): EventStream[Reply[ScriptWorker]] = Http.get(scriptUrl(name))

  def createScript(req: NewScriptWorker): EventStream[Reply[ScriptWorker]] = Http.post("/scripts", req.toJson)

  def changeScript(name: String, change: ScriptWorkerChange): EventStream[Reply[ScriptWorker]] =
    Http.put(scriptUrl(name), change.toJson)

  def deleteScript(name: String): EventStream[Reply[Ack]] = Http.delete(scriptUrl(name))

  /** Runs the code once outside any job. An unsaved worker sends its code and language. */
  def testScript(name: String, test: ScriptTest): EventStream[Reply[ScriptTestResult]] =
    Http.post(s"${scriptUrl(name)}/test", test.toJson)

  /** One job per payload (the rows of a CSV or JSON file). */
  def bulkEnqueue(req: BulkEnqueue): EventStream[Reply[BulkResult]] = Http.post("/jobs/bulk", req.toJson)

  /** The layouts that come with the server (Sidekiq, Bull/BullMQ, Resque). */
  def migrationLayouts: EventStream[Reply[List[RedisLayout]]] = Http.get("/migrate/layouts")

  /** Reads what the layout finds in the old system's Redis; changes nothing there. */
  def scanMigration(req: MigrationConnect): EventStream[Reply[MigrationScan]] =
    Http.post("/migrate/scan", req.toJson)

  /** Copies the jobs in, or with dryRun says how many would be copied. */
  def migrate(req: MigrationRequest): EventStream[Reply[MigrationResult]] = Http.post("/migrate", req.toJson)
