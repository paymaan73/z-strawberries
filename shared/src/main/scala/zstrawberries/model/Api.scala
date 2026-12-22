// Request and response shapes of the HTTP API (shared with the dashboard and clients).
package zstrawberries.model

import zio.json.*
import zio.schema.*

final case class EnqueueRequest(
    queue: String,
    handler: String,
    payload: Map[String, String] = Map.empty,
    key: Option[String] = None,
    delaySeconds: Option[Long] = None,
    runAt: Option[Long] = None,         // epoch millis
    everySeconds: Option[Long] = None,
    cron: Option[String] = None,
    runAtLocal: Option[String] = None,  // "2026-12-31T09:30", a wall-clock time in timeZone
    timeZone: Option[String] = None,    // IANA zone like "Asia/Tehran" for runAtLocal and cron; default UTC
    retry: List[RetryRule] = Nil,       // rules for this job, checked before its queue's
    idempotencyKey: Option[String] = None, // at most once: the same key returns the same job
    priority: Option[Int] = None,        // 0..9, higher starts first; default 5
    uniqueKey: Option[String] = None,    // no second job with this key while this one holds it
    unique: Option[UniqueOptions] = None, // how long the key is held, the key from payload fields
    maxRuntimeSeconds: Option[Long] = None, // all attempts together; else the queue's limit
    stuckAfterSeconds: Option[Long] = None, // no activity this long: stuck; else the queue's
    traceparent: Option[String] = None     // W3C trace context to join (else the request's header)
) derives JsonCodec, Schema

/** A new time for a scheduled job. Give exactly one of delaySeconds, runAt, runAtLocal
  * (run once) or everySeconds, cron (recurring); it replaces the job's old timing.
  * delaySeconds = 0 runs it now. */
final case class RescheduleRequest(
    delaySeconds: Option[Long] = None,
    runAt: Option[Long] = None,
    runAtLocal: Option[String] = None,
    everySeconds: Option[Long] = None,
    cron: Option[String] = None,
    timeZone: Option[String] = None
) derives JsonCodec, Schema

final case class JobDetails(
    job: Job,
    timeline: List[TimelineEvent],
    sideEffects: List[SideEffect],
    children: List[Job],
    failures: List[AttemptFailure] = Nil // the newest failed attempts, with backtraces
) derives JsonCodec, Schema

final case class QueueInfo(
    config: QueueConfig,
    waiting: Int,
    running: Int,
    lanes: List[Int] = Nil,             // waiting jobs per lane (partition)
    counts: Map[String, Int] = Map.empty, // remembered jobs of this queue by status
    waitingBytes: Long = 0,             // memory the payloads of the waiting jobs use
    heldByRate: Int = 0,                // of `waiting`: taken from a lane, held by the rate limit
    paused: Boolean = false,            // paused: accepts jobs, starts none
    pausedSince: Option[Long] = None,
    saturation: Option[QueueSaturation] = None, // how busy its workers are, with a scaling hint
    stuck: Int = 0,                     // running jobs without activity for too long
    heldByCircuit: Int = 0              // of `waiting`: held while a host's circuit is open
) derives JsonCodec, Schema

/** A subscriber turns every event of its topic into a job in its own queue. `extra` is
  * added to the event's payload (for example the URL a webhook handler calls). */
final case class SubscriberInfo(
    name: String,
    queue: String,
    handler: String,
    extra: Map[String, String] = Map.empty
) derives JsonCodec, Schema

/** A hub topic: one published event becomes one job per subscriber (fan-out). */
final case class TopicInfo(
    name: String,
    subscribers: List[SubscriberInfo],
    description: String = ""
) derives JsonCodec, Schema

/** Creates a topic, with or without subscribers. */
final case class TopicRequest(
    name: String,
    description: String = "",
    subscribers: List[SubscriberInfo] = Nil
) derives JsonCodec, Schema

/** Changes a topic's description. */
final case class TopicUpdate(description: String) derives JsonCodec, Schema

/** A topic and the newest jobs its events created (newest first). */
final case class TopicDetails(topic: TopicInfo, jobs: List[Job]) derives JsonCodec, Schema

final case class PublishRequest(payload: Map[String, String]) derives JsonCodec, Schema

final case class PublishResponse(topic: String, subscribers: List[String])
    derives JsonCodec, Schema

final case class RaceRequest(a: EnqueueRequest, b: EnqueueRequest) derives JsonCodec, Schema

final case class RaceResponse(a: Job, b: Job) derives JsonCodec, Schema

final case class FlowRequest(parent: EnqueueRequest, children: List[EnqueueRequest])
    derives JsonCodec, Schema

final case class FlowResponse(parent: Job, children: List[Job]) derives JsonCodec, Schema

final case class Ack(message: String) derives JsonCodec, Schema

/** A file sent with POST /files, for stream_import (docs/stream-imports.md). It is kept on
  * the node that received it. `createdAt` in epoch milliseconds. */
final case class UploadedFile(id: String, name: String, bytes: Long, sha256: String, createdAt: Long)
    derives JsonCodec, Schema

/** Whether this server is quiet (starts no new job), how many jobs it still runs, and
  * which queues are paused. */
final case class QuietState(
    quiet: Boolean,
    running: Int,
    pausedQueues: List[String] = Nil // paused queues of every project, as project/queue
) derives JsonCodec, Schema

/** Everything the server knows, or one queue's part of it, as one JSON document. Restoring
  * it brings that state back: the jobs with their status, payload, attempts, saved steps,
  * timelines and side effects, and (for a whole-server backup) the hub topics. */
final case class Backup(
    format: Int,              // 1; a newer server can still read older formats
    version: String,          // the server version that wrote it
    createdAt: Long,          // epoch millis
    queue: Option[String],    // None: the whole server
    queues: List[QueueConfig], // the queues' settings when the backup was made (for reading only)
    jobs: List[Job],
    timeline: List[TimelineEvent],
    sideEffects: List[SideEffect],
    topics: Option[List[TopicInfo]], // only in a whole-server backup
    scripts: Option[List[ScriptWorker]] = None // only in a whole-server backup
) derives JsonCodec, Schema

/** What a restore did. */
final case class RestoreResult(
    queue: Option[String],  // None: the whole server
    removed: Int,           // jobs that were there before and are gone now
    jobs: Int,              // jobs restored
    events: Int,
    sideEffects: Int,
    topics: Option[Int],
    enqueued: Int,          // waiting or running in the backup: back in their queues
    scheduled: Int,         // scheduled again for their time
    message: String
) derives JsonCodec, Schema

/** One command line for the console, as typed after "z-strawberries". */
final case class ConsoleRequest(line: String) derives JsonCodec, Schema

/** What the command printed, and its exit code (0 is success, 2 a wrong command). */
final case class ConsoleResponse(output: String, exitCode: Int) derives JsonCodec, Schema

/** One reading of the server's resources, taken every few seconds. */
final case class ResourceSample(
    at: Long,          // epoch millis
    cpu: Double,       // this process: share of all cores, 0 to 1
    systemCpu: Double, // the whole machine: 0 to 1
    heapUsed: Long,    // bytes
    threads: Int
) derives JsonCodec, Schema

/** This server (or, in a cluster, this node): what runs, since when, and what it uses. */
final case class SystemInfo(
    version: String,
    mode: String,          // "single server" or "cluster node n1"
    host: String,
    pid: Long,
    startedAt: Long,
    now: Long,
    java: String,
    os: String,
    cpus: Int,
    loadAverage: Double,   // -1 when the system does not report it
    heapUsed: Long,
    heapCommitted: Long,
    heapMax: Long,
    nonHeapUsed: Long,
    memoryTotal: Long,     // physical memory of the machine
    memoryFree: Long,
    threads: Int,
    peakThreads: Int,
    gcCount: Long,
    gcMillis: Long,
    dataDir: String,
    dataBytes: Long,       // size of the log under the data dir
    diskFree: Long,
    diskTotal: Long,
    current: ResourceSample,
    history: List[ResourceSample] // oldest first, about the last 10 minutes
) derives JsonCodec, Schema

// The organization and its projects. A server belongs to one organization, set when it is
// built or started (ZSTRAWBERRIES_ORG). Every project has its own queues, jobs, topics and
// log, and in a cluster its own Raft group with its own leader. The built-in project
// "default" is the one the server's code sets up.

/** A project with its queues and how many jobs it has now. */
final case class ProjectInfo(
    name: String,
    title: String,
    createdAt: Long,
    builtIn: Boolean,             // "default": its queues come from the server's code
    queues: List[QueueConfig],
    jobs: Int,
    unfinished: Int,
    running: Int,
    leader: Option[String] = None // cluster mode: the node that runs this project's jobs now
) derives JsonCodec, Schema

final case class OrgInfo(name: String, title: String, cluster: Boolean, projects: List[ProjectInfo])
    derives JsonCodec, Schema

final case class NewProject(name: String, title: Option[String] = None, queues: List[QueueConfig] = Nil)
    derives JsonCodec, Schema

/** A change to a project: a new title, and/or its whole new list of queues. */
final case class ProjectChange(title: Option[String] = None, queues: Option[List[QueueConfig]] = None)
    derives JsonCodec, Schema

/** The language a script worker is written in. */
enum ScriptLanguage:
  case JavaScript, Python, Ruby

object ScriptLanguage:
  /** "python", "Python" and "PYTHON" are the same language (the command line sends lower case). */
  def named(text: String): Option[ScriptLanguage] = values.find(_.toString.equalsIgnoreCase(text.trim))

  private def read(text: String): Either[String, ScriptLanguage] =
    named(text).toRight(s"unknown language '$text' (use ${values.mkString(", ")})")

  // Written as "Python" as before; read in any case.
  given JsonCodec[ScriptLanguage] = JsonCodec.string.transformOrFail(read, _.toString)
  given Schema[ScriptLanguage]    = Schema[String].transformOrFail(read, l => Right(l.toString))

/** A job handler written as a script in the dashboard, the command line or the API. Jobs
  * name it as their handler like any handler in the server's code. */
final case class ScriptWorker(
    name: String,
    language: ScriptLanguage,
    code: String,
    description: String = "",
    timeoutSeconds: Long = 300, // one run is killed after this long
    createdAt: Long = 0,
    updatedAt: Long = 0,
    memoryMb: Option[Int] = None // one run is killed when it uses more memory than this
) derives JsonCodec, Schema

final case class NewScriptWorker(
    name: String,
    language: ScriptLanguage,
    code: String,
    description: String = "",
    timeoutSeconds: Long = 300,
    memoryMb: Option[Int] = None
) derives JsonCodec, Schema

/** Only the given fields change. */
final case class ScriptWorkerChange(
    language: Option[ScriptLanguage] = None,
    code: Option[String] = None,
    description: Option[String] = None,
    timeoutSeconds: Option[Long] = None,
    memoryMb: Option[Int] = None // 0 removes the limit
) derives JsonCodec, Schema

/** A language's program on the server, and whether it was found. */
final case class ScriptRuntime(language: ScriptLanguage, command: String, version: Option[String])
    derives JsonCodec, Schema

/** The script workers of a project, and whether this server runs scripts at all. */
final case class ScriptsInfo(enabled: Boolean, runtimes: List[ScriptRuntime], workers: List[ScriptWorker])
    derives JsonCodec, Schema

/** Runs a script once with this payload, outside any job (nothing is stored). */
final case class ScriptTest(payload: Map[String, String] = Map.empty, code: Option[String] = None,
    language: Option[ScriptLanguage] = None) derives JsonCodec, Schema

final case class ScriptTestResult(
    ok: Boolean,
    exitCode: Option[Int], // None when it was killed (timeout) or did not start
    millis: Long,
    output: List[String],  // stdout and stderr lines, in order
    progress: Option[Int],
    errorCode: Option[String], // as a job would get: memory_limit, timeout, the printed code or script_failed
    error: Option[String],
    peakRssBytes: Long = 0,    // the highest memory of the script's process and its children
    cpuMillis: Long = 0        // the CPU time they used
) derives JsonCodec, Schema

/** Many jobs at once, one per payload (for example the rows of a CSV file). */
final case class BulkEnqueue(
    queue: String,
    handler: String,
    payloads: List[Map[String, String]],
    keyField: Option[String] = None,       // the payload field used as each job's partition key
    runAt: Option[Long] = None,            // the first job runs at this time (epoch millis)...
    delaySeconds: Option[Long] = None,     // ...or this many seconds from now; else now
    spreadSeconds: Option[Long] = None,    // spread the jobs evenly over this many seconds
    idempotencyPrefix: Option[String] = None, // job i gets the key "<prefix>-<i>": a repeat enqueues nothing new
    retry: List[RetryRule] = Nil,
    batchName: Option[String] = None,      // shown with the batch; the file name, for example
    onComplete: Option[BatchCallback] = None, // enqueued once when every job of the batch has ended
    priority: Option[Int] = None,          // of every job
    unique: Option[UniqueOptions] = None,  // each row's key from these fields; taken: `existing`
    idempotencyKeys: List[String] = Nil   // row i's own idempotency key, instead of idempotencyPrefix
) derives JsonCodec, Schema

/** `enqueued` new jobs; `existing` rows whose idempotency key already had a job. */
final case class BulkResult(enqueued: Int, existing: Int, firstId: Option[String], lastId: Option[String],
    firstRunAt: Option[Long], lastRunAt: Option[Long], batchId: Option[String] = None) derives JsonCodec, Schema

/** A batch and how far it is. `counts` are its jobs by status; it is done when every job
  * has ended. */
final case class BatchInfo(
    id: String,
    name: String,
    queue: String,
    handler: String,
    total: Int,
    finished: Int,
    succeeded: Int,
    failed: Int,              // ended without success: failed, stopped, dropped and so on
    counts: Map[String, Int],
    done: Boolean,
    createdAt: Long,
    endedAt: Option[Long],    // when the last job ended, once done
    onComplete: Option[BatchCallback] = None,
    callbackJobId: Option[String] = None
) derives JsonCodec, Schema

/** Which ended jobs to run again. Every filter given must match; `statuses` is Failed
  * unless given. With dryRun only the count is returned. */
final case class RetryJobs(
    queue: Option[String] = None,
    handler: Option[String] = None,
    errorCode: Option[String] = None,
    batch: Option[String] = None,
    statuses: List[JobStatus] = Nil,
    ids: List[String] = Nil,
    dryRun: Boolean = false
) derives JsonCodec, Schema

/** `retried` jobs are back in their queues (`dropped` of them found a full queue). */
final case class RetryResult(retried: Int, dropped: Int, skipped: Int, ids: List[String], dryRun: Boolean,
    message: String) derives JsonCodec, Schema

/** A job's state in the old system. */
enum SourceState derives JsonCodec, Schema:
  case Waiting   // in a queue
  case Scheduled // waiting for a time
  case Retry     // failed, waiting for its next attempt
  case Active    // a worker of the old system runs it right now

/** One place in Redis where a job system keeps jobs.
  *
  * `key` is the key, or a pattern of keys: `{queue}` stands for the queue's name (and becomes the
  * job's queue), `*` for anything. `kind` is its Redis type: list, zset, set, hash (each value is
  * an item) or string. Each item is a job as JSON, or with `byId` the id of a job kept at that key
  * (`{queue}` and `{id}` filled in; a hash or JSON text). With `inner` the job is at that path of
  * the item. */
final case class JobSource(
    key: String,
    kind: String,
    state: SourceState,
    byId: Option[String] = None,
    inner: Option[String] = None
) derives JsonCodec, Schema

/** Where a job's parts are, as paths in the job (`args.0.email`; JSON in text is read as JSON).
  * Each list is tried in order, the first that has a value wins. `@id` is the id from `byId`,
  * `@score` the item's score in a zset, `@key` the Redis key, `@field` the field in a hash.
  * `runAt` values are added up (Bull: timestamp + delay), in milliseconds or seconds. */
final case class JobFields(
    handler: List[String],
    payload: List[String],
    id: List[String] = List("@id"),
    queue: List[String] = Nil,
    attempts: List[String] = Nil,
    runAt: List[String] = Nil,
    runAtInSeconds: Boolean = false
) derives JsonCodec, Schema

/** How a job system keeps its jobs in Redis. Sidekiq, Bull and Resque come with the server;
  * any other is written the same way. */
final case class RedisLayout(name: String, description: String, sources: List[JobSource], fields: JobFields)
    derives JsonCodec, Schema

/** The Redis of the old system (the URL may carry a password; it is never stored or shown). */
final case class MigrationConnect(redisUrl: String, layout: RedisLayout) derives JsonCodec, Schema

/** One job as read from the old system. */
final case class SourceJob(
    id: String,
    queue: String,
    handler: String,
    state: SourceState,
    payload: Map[String, String],
    runAt: Option[Long],
    attempts: Int,
    key: String // the Redis key it was read from
) derives JsonCodec, Schema

/** What was found at one source of the layout. */
final case class SourceFound(
    key: String,
    state: SourceState,
    keys: Int,        // keys that match
    jobs: Int,
    unreadable: Int,  // items that are not a job of this layout
    otherType: Int,   // matching keys of another Redis type, left alone
    problem: Option[String] // why the first unreadable item could not be read
) derives JsonCodec, Schema

final case class SourceQueue(name: String, counts: Map[String, Int], target: Option[String]) derives JsonCodec, Schema
final case class SourceHandler(name: String, jobs: Int, target: Option[String]) derives JsonCodec, Schema

final case class MigrationScan(
    layout: String,
    server: String, // host:port/db and the Redis version, never the password
    total: Int,
    sources: List[SourceFound],
    queues: List[SourceQueue],
    handlers: List[SourceHandler],
    samples: List[SourceJob],
    notes: List[String]
) derives JsonCodec, Schema

/** Copies the chosen jobs in. Queues and handlers are mapped old name -> name here. A queue
  * that is not mapped keeps its name if this project has it; a handler that is not mapped runs
  * as the matching one (WelcomeMailerJob -> welcome_mailer); else its jobs are skipped. */
final case class MigrationRequest(
    redisUrl: String,
    layout: RedisLayout,
    queues: Map[String, String] = Map.empty,
    handlers: Map[String, String] = Map.empty,
    states: List[SourceState] = List(SourceState.Waiting, SourceState.Scheduled, SourceState.Retry),
    dryRun: Boolean = false
) derives JsonCodec, Schema

final case class MigrationResult(
    imported: Int,                 // new jobs here (in a dry run: that would be)
    existing: Int,                 // copied before (same layout, queue and id): not added again
    skipped: Int,
    byState: Map[String, Int],
    skippedWhy: Map[String, Int],
    dryRun: Boolean,
    message: String
) derives JsonCodec, Schema

/** One job in the list of jobs that used the most CPU or memory. */
final case class JobUsageRow(
    id: String,
    queue: String,
    handler: String,
    status: JobStatus,
    running: Boolean,      // still running: its numbers are still growing
    cpuMillis: Long,
    allocatedBytes: Long,  // allocated by a Scala handler in the server's JVM
    peakRssBytes: Long,    // highest resident memory of a script worker's process
    memoryBytes: Long,     // the peak if any, else allocated (kept for older clients)
    updatedAt: Long
) derives JsonCodec, Schema

/** The jobs that used the most CPU, the script workers that held the most memory, and the
  * Scala handlers that allocated the most. Memory and allocation are different measures
  * (a peak versus a running total), so each has its own list. */
final case class TopUsage(
    cpu: List[JobUsageRow],
    memory: List[JobUsageRow],  // script workers, by peakRssBytes
    running: Int,          // jobs being measured right now
    measured: Int,         // jobs looked at (running and ended)
    jvmMeasured: Boolean,  // false when this JVM can not measure threads (only scripts are)
    allocated: List[JobUsageRow] = Nil // Scala handlers, by allocatedBytes
) derives JsonCodec, Schema
