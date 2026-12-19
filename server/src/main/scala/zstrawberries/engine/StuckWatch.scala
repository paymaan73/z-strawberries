// Stuck jobs: a running job with no activity (no timeline line, no heartbeat) for longer
// than its `stuckAfterSeconds` (the job's, else its queue's) is marked stuck: one Stuck event
// on its timeline, a counter, a gauge per queue and a flag on the Busy page. It is not
// stopped: a long call without output may be fine, so the operator decides (stop, kill).
// When it shows activity again the mark goes and a line says so.
package zstrawberries.engine

import zio.*
import zstrawberries.model.*

object StuckWatch:
  /** How often running jobs are looked at. */
  val every: Duration = 1.second

  /** The stuck limit of a job: its own, else its queue's. */
  def limitOf(job: Job, queue: Option[QueueConfig]): Option[Long] =
    job.stuckAfterSeconds.orElse(queue.flatMap(_.stuckAfterSeconds)).filter(_ > 0)

  /** Running jobs of a queue that are marked stuck now. */
  def count(running: RunningJobs, queue: String): UIO[Int] =
    running.all.flatMap(all =>
      ZIO.filter(all.filter(_.job.queue == queue))(_.stuckSince.get.map(_.isDefined)).map(_.size))

  def check(queues: QueueManager, running: RunningJobs, recorder: Recorder, tools: Tools)
      : UIO[Unit] =
    val labels = tools.labels
    for
      now   <- Time.now
      all   <- running.all
      stuck <- ZIO.foreach(all) { r =>
                 val limit = limitOf(r.job, queues.config(r.job.queue))
                 for
                   last  <- r.activity.get
                   since <- r.stuckSince.get
                   idle   = now - last
                   over   = limit.exists(s => idle >= s * 1000)
                   _     <- (over, since) match
                              case (true, None) =>
                                r.stuckSince.set(Some(now)) *>
                                  JobMetrics.stuckFound(labels, r.job.queue) *>
                                  mark(recorder, tools, r.job.id,
                                    s"no activity for ${idle / 1000} s (its limit is " +
                                      s"${limit.get} s): no timeline line and no heartbeat. " +
                                      "It still runs; stop or kill it if it hangs") *>
                                  traced(tools, r.job, last, now)
                              case (false, Some(at)) =>
                                r.stuckSince.set(None) *>
                                  recorder.note(r.job.id, EventKind.Log,
                                    s"active again after being stuck for ${(now - at) / 1000} s")
                              case _ => ZIO.unit
                 yield Option.when(over)(r.job.queue)
               }
      byQueue = stuck.flatten.groupBy(identity).view.mapValues(_.size).toMap
      _     <- ZIO.foreachDiscard(queues.configs.map(_.name))(q =>
                 JobMetrics.gauge(JobMetrics.stuck, labels, q, byQueue.getOrElse(q, 0).toDouble))
    yield ()

  // Tracing: a "stuck" span in the job's trace (under its enqueue span), from its last
  // activity to the moment it was marked, so a trace view shows where it went quiet.
  private def traced(tools: Tools, job: Job, from: Long, to: Long): UIO[Unit] =
    val t = tools.telemetry
    ZIO.when(t.enabled)(t.span("stuck",
      parent = job.trace.flatMap(zstrawberries.telemetry.Telemetry.parse),
      attributes = zstrawberries.telemetry.Telemetry.attrs("zs.job.id" -> job.id,
        "zs.idle.seconds" -> (to - from) / 1000), startAt = Some(from))(ZIO.unit)).unit

  // The Stuck kind is written once every cluster node knows it; before, a Log line.
  private def mark(recorder: Recorder, tools: Tools, id: String, text: String): UIO[Unit] =
    if tools.clusterVersion() >= zstrawberries.cluster.Protocol.uniqueAndStuck then
      recorder.note(id, EventKind.Stuck, text)
    else recorder.note(id, EventKind.Log, s"stuck: $text")
