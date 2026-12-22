// Worker management: what runs right now (the Busy page), paused queues, how saturated a
// queue is, and the cluster's nodes as one view.
package zstrawberries.model

import zio.json.*
import zio.schema.*

/** One running job, as the Busy page shows it. `activity` is the job's newest timeline
  * line (a step, a log line, a side effect), so a stuck job shows what it did last. */
final case class BusyJob(
    id: String,
    project: String,
    queue: String,
    handler: String,
    node: String,               // the node that runs it ("single" on a single server)
    startedAt: Long,            // epoch millis, when this run started
    runningMillis: Long,
    attempt: Int,
    maxAttempts: Int,
    progress: Int,
    key: Option[String] = None,
    activity: Option[String] = None,
    activityAt: Option[Long] = None,
    cpuMillis: Long = 0,
    allocatedBytes: Long = 0,   // Scala handlers: bytes allocated so far
    peakRssBytes: Long = 0,     // script workers: highest resident memory so far
    priority: Int = Priority.normal,
    idleSeconds: Long = 0,      // since its last activity (a timeline line or a heartbeat)
    stuck: Boolean = false,     // no activity for longer than its stuck limit
    stuckAfterSeconds: Option[Long] = None,
    maxRuntimeSeconds: Option[Long] = None,
    worker: Option[String] = None // the pull worker that holds its lease (external queues)
) derives JsonCodec, Schema:
  /** The memory number to show: resident memory for script workers, else allocations. */
  def memoryBytes: Long = if peakRssBytes > 0 then peakRssBytes else allocatedBytes

/** Whether a node answered the Busy call, and how many jobs it runs. */
final case class BusyNode(
    node: String,
    answered: Boolean,
    running: Int,
    message: Option[String] = None
) derives JsonCodec, Schema

/** A queue that starts no job until it is resumed. */
final case class PausedQueue(project: String, queue: String, since: Long) derives JsonCodec, Schema

/** GET /busy: every running job of every project (in a cluster, of every node), longest
  * running first. `partial` is true when a node did not answer: its jobs are missing. */
final case class BusyReport(
    jobs: List[BusyJob],
    nodes: List[BusyNode],
    partial: Boolean,
    pausedQueues: List[PausedQueue],
    at: Long
) derives JsonCodec, Schema

/** How busy a queue's workers are, sampled every few seconds. `saturatedSeconds` is how long
  * every lane has been busy while jobs waited; `hint` says what to do about it, if anything. */
final case class QueueSaturation(
    workers: Int,
    busy: Int,
    waiting: Int,
    oldestWaitSeconds: Long,
    saturatedSeconds: Long,
    hint: Option[String] = None
) derives JsonCodec, Schema

/** One node in GET /cluster/overview. A node that did not answer has `reachable` false and
  * only its id and the reason. */
final case class NodeOverview(
    node: String,
    reachable: Boolean,
    message: Option[String] = None,
    ready: Boolean = false,
    readiness: String = "",
    draining: Boolean = false,
    version: Int = 0,             // cluster protocol version of its build
    appVersion: String = "",
    leading: List[String] = Nil,  // projects it leads now; "(project list)" for the meta group
    running: Int = 0,             // jobs running on it
    cpu: Double = 0,              // its process, share of all cores (0 to 1)
    heapUsed: Long = 0,
    heapMax: Long = 0,
    startedAt: Long = 0,
    unreadableEntries: Long = 0
) derives JsonCodec, Schema

/** A project and the node that leads it, as the node that answered sees it. */
final case class ProjectPlacement(project: String, leader: Option[String], preferred: String)
    derives JsonCodec, Schema

/** GET /cluster/overview: every node as it reports itself, gathered by the node that answers. */
final case class ClusterOverview(
    answeredBy: String,
    clusterVersion: Int,
    nodes: List[NodeOverview],
    projects: List[ProjectPlacement],
    partial: Boolean
) derives JsonCodec, Schema
