// Which cluster features this build understands, so a rolling upgrade never makes an old
// node mis-apply what a new node wrote.
//
// Rules for changing what goes into a Raft log (a project's log or the meta group's):
//   - a new field with a default on an existing case class is free: old nodes ignore it,
//     new nodes read old entries with the default;
//   - a new LogEntry or Change case, or a new value of an enum inside one, is a new
//     protocol version: raise `version` below and write the new thing only when the
//     meta group's `clusterVersion` has reached it, that is, once every node runs it.
//
// The cluster version lives in the meta group. Its leader raises it when every configured
// node reports a protocol version at least as high (GET /readyz); it is never lowered. A
// node refuses to run when the cluster version is above its own protocol version: an
// older build would not understand everything in the logs.
package zstrawberries.cluster

object Protocol:
  /** 0: 0.7.0 and older (they report no version).
    * 1: 0.8.0: the LeaseReleased marker in project logs, SetClusterVersion in the meta group.
    * 2: 0.9.0: AiContextSaved (the assistant's business context) in the default project.
    * 3: 0.10.0: QueuePaused (pause and resume one queue) in project logs.
    * 4: 0.11.0: unique jobs (the UniqueScope enum on a job) and the Stuck and Killed timeline
    *    events in project logs.
    * 5: 0.11.0: AlertChanged (alert rules, channels and incidents) in project logs.
    * 6: 0.12.0: Security (API keys, SSO users, settings, the audit log) in the meta group.
    * 7: 0.12.0: encrypted batches and snapshot lines ("enc1:...", docs/encryption.md).
    * 8: 0.13.0: CircuitChanged (circuit breaker settings and forced states) in project logs,
    *    and the CircuitOpen alert kind (docs/circuit-breaker.md).
    * 9: 0.13.0: CallRecorded (a job's outside calls, for replays, docs/replay.md) in project
    *    logs.
    * 10: 0.13.0: SchemaChanged (payload schema settings, pins and versions) in project logs,
    *    and the SchemaDrift alert rule kind (docs/schemas.md).
    * 11: 0.15.0: AttemptFailed, FailureKept and ErrorChanged (failed attempts and error
    *    groups, docs/errors.md) and WebhookChanged (webhook signing secrets, docs/rails.md)
    *    in project logs, and the NewError and ErrorSpike alert rule kinds.
    * 12: 0.15.0: pull workers (docs/workers.md): the Worker role in grants of the meta
    *    group's security state, and external queues (`external` on a queue: an older leader
    *    would run their jobs itself, under handler names it does not know). Leases are not
    *    replicated: they live on the project's leader only. */
  val version: Int = 12

  /** The version that brought the lease release marker (graceful handover). */
  val leaseMarker: Int = 1

  /** The version that brought the assistant's business context into the log. */
  val aiContext: Int = 2

  /** The version that brought pausing one queue into project logs. */
  val queuePause: Int = 3

  /** The version that brought unique jobs and the Stuck and Killed timeline events. Before
    * it, a unique enqueue answers 409 and those events are written as Log lines. */
  val uniqueAndStuck: Int = 4

  /** The version that brought alert rules, channels and incidents into project logs. */
  val alerts: Int = 5

  /** The version that brought access control and the audit log into the meta group. */
  val security: Int = 6

  /** The version from which batches and snapshots may be encrypted at rest. */
  val encryption: Int = 7

  /** The version that brought circuit breaker settings and forced states into project logs,
    * and the CircuitOpen alert kind. */
  val circuits: Int = 8

  /** The version that brought recorded calls (replays) into project logs. Before it, calls
    * are not recorded and a replay finds nothing to answer from. */
  val replay: Int = 9

  /** The version that brought payload schemas and the SchemaDrift alert kind. Before it,
    * schemas are still learned and checked in memory, but nothing about them is written. */
  val schemas: Int = 10

  /** The version that brought failed attempts, error groups, webhook signing secrets and the
    * NewError and ErrorSpike alert kinds. Before it, failures are not grouped or kept with
    * their attempt, nothing about them is written, and webhook calls are not signed with a
    * project secret (the server-wide ZSTRAWBERRIES_WEBHOOK_SECRET still signs). */
  val errorGroups: Int = 11

  /** The version that brought pull workers: the Worker role and external queues. Before it,
    * a grant of the Worker role and a queue with `external` answer 409. */
  val pullWorkers: Int = 12

  /** Why this node must not run with this cluster version, if it must not. */
  def tooOld(clusterVersion: Int): Option[String] =
    Option.when(clusterVersion > version)(
      s"the cluster runs protocol version $clusterVersion, this build only knows $version: " +
        "start a newer build (a downgrade below the cluster version is not possible)")
