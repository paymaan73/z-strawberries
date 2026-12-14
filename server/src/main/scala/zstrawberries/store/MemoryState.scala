// All jobs in memory as one immutable value, plus the rules to change it.
package zstrawberries.store

import scala.collection.immutable.Queue
import zstrawberries.model.*

final case class MemoryState(
    jobs: Map[String, Job],
    timelines: Map[String, Vector[TimelineEvent]],
    effects: Map[String, Vector[SideEffect]],
    finished: Queue[String], // ids of finished jobs, oldest first (for retention)
    keepFinished: Int        // retention: how many finished jobs we remember
):
  def saveJob(job: Job): MemoryState =
    val wasFinished = jobs.get(job.id).exists(_.status.isFinished)
    val next        = copy(jobs = jobs.updated(job.id, job))
    if job.status.isFinished && !wasFinished then next.rememberFinished(job.id)
    else next

  def deleteJob(id: String): MemoryState =
    copy(jobs = jobs - id, timelines = timelines - id, effects = effects - id)

  // Events of unknown jobs are ignored (the job may be deleted or forgotten already).
  // The same event twice is ignored too, so replaying a log is safe.
  def addEvent(e: TimelineEvent): MemoryState =
    if !jobs.contains(e.jobId) then this
    else
      val old = timelines.getOrElse(e.jobId, Vector.empty)
      if old.contains(e) then this else copy(timelines = timelines.updated(e.jobId, old :+ e))

  // A side effect is saved again when its undo status changes: replace by seq.
  def saveEffect(s: SideEffect): MemoryState =
    if !jobs.contains(s.jobId) then this
    else
      val old  = effects.getOrElse(s.jobId, Vector.empty).filterNot(_.seq == s.seq)
      val list = (old :+ s).sortBy(_.seq)
      copy(effects = effects.updated(s.jobId, list))

  // Retention: when too many finished jobs are remembered, forget the oldest one.
  private def rememberFinished(id: String): MemoryState =
    val withNew = copy(finished = finished.enqueue(id))
    if withNew.finished.size <= keepFinished then withNew
    else
      val (oldest, rest) = withNew.finished.dequeue
      withNew.copy(finished = rest).forgetIfFinished(oldest)

  private def forgetIfFinished(id: String): MemoryState =
    if jobs.get(id).exists(_.status.isFinished) then deleteJob(id) else this

object MemoryState:
  def empty(keepFinished: Int): MemoryState =
    MemoryState(Map.empty, Map.empty, Map.empty, Queue.empty, keepFinished)
