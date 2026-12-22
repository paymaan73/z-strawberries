// All jobs in memory as one immutable value, plus the rules to change it.
package zstrawberries.store

import scala.collection.immutable.Queue
import zstrawberries.model.*

final case class MemoryState(
    jobs: Map[String, Job],
    timelines: Map[String, Vector[TimelineEvent]],
    effects: Map[String, Vector[SideEffect]],
    finished: Queue[String], // ids of finished jobs, oldest first (for retention)
    keepFinished: Int,       // retention: how many finished jobs we remember
    // Hub topics by name. None until the first topic change: the server then starts with
    // the topics of its Setup and writes them to the log, which is the truth from then on.
    topics: Option[Map[String, TopicInfo]] = None,
    scripts: Map[String, ScriptWorker] = Map.empty, // script workers by name
    aiContext: Option[AssistantContext] = None,    // the assistant's business context
    pausedQueues: Map[String, Long] = Map.empty,   // paused queue -> paused since (epoch millis)
    // Unique key -> ids of the remembered jobs with it. Built from the jobs, never logged.
    uniques: Map[String, Set[String]] = Map.empty,
    alerts: zstrawberries.alerts.AlertState = zstrawberries.alerts.AlertState(), // docs/alerts.md
    // Circuit breaker settings and forced states (docs/circuit-breaker.md).
    circuits: zstrawberries.engine.CircuitBook = zstrawberries.engine.CircuitBook(),
    calls: Map[String, Vector[RecordedCall]] = Map.empty, // recorded outside calls, by job
    // docs/schemas.md
    schemas: zstrawberries.schemas.SchemaState = zstrawberries.schemas.SchemaState(),
    // docs/errors.md: the newest failed attempts of each job, and the error groups
    failures: Map[String, Vector[AttemptFailure]] = Map.empty,
    errors: zstrawberries.engine.ErrorBook = zstrawberries.engine.ErrorBook(),
    // docs/rails.md: webhook signing secrets
    webhooks: zstrawberries.engine.WebhookBook = zstrawberries.engine.WebhookBook()
):
  def saveScript(script: ScriptWorker): MemoryState = copy(scripts = scripts.updated(script.name, script))
  def deleteScript(name: String): MemoryState        = copy(scripts = scripts - name)

  def seedTopics: MemoryState = if topics.isDefined then this else copy(topics = Some(Map.empty))

  def saveTopic(topic: TopicInfo): MemoryState =
    copy(topics = Some(topics.getOrElse(Map.empty).updated(topic.name, topic)))

  def deleteTopic(name: String): MemoryState =
    copy(topics = Some(topics.getOrElse(Map.empty) - name))

  def saveJob(job: Job): MemoryState =
    val old         = jobs.get(job.id)
    val wasFinished = old.exists(_.status.isFinished)
    val keys        = indexUnique(old.flatMap(_.unique).map(_.key), job.unique.map(_.key), job.id)
    val next        = copy(jobs = jobs.updated(job.id, job), uniques = keys)
    if job.status.isFinished && !wasFinished then next.rememberFinished(job.id)
    else next

  def deleteJob(id: String): MemoryState =
    val keys = indexUnique(jobs.get(id).flatMap(_.unique).map(_.key), None, id)
    copy(jobs = jobs - id, timelines = timelines - id, effects = effects - id, calls = calls - id,
      failures = failures - id, uniques = keys)

  /** The remembered jobs with this unique key. */
  def byUniqueKey(key: String): List[Job] =
    uniques.getOrElse(key, Set.empty).toList.flatMap(jobs.get)

  private def indexUnique(was: Option[String], now: Option[String], id: String) =
    if was == now then uniques
    else
      val without = was.fold(uniques) { k =>
        val left = uniques.getOrElse(k, Set.empty) - id
        if left.isEmpty then uniques - k else uniques.updated(k, left)
      }
      now.fold(without)(k => without.updated(k, without.getOrElse(k, Set.empty) + id))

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

  // A recorded call of an unknown job is ignored, the same call twice too (by its number).
  def recordCall(c: RecordedCall): MemoryState =
    if !jobs.contains(c.jobId) then this
    else
      val old = calls.getOrElse(c.jobId, Vector.empty)
      if old.exists(_.n == c.n) then this
      else copy(calls = calls.updated(c.jobId, (old :+ c).sortBy(_.n)))

  /** A failed attempt: counted in its group (once per job in `jobs`) and kept with its job.
    * The same attempt twice (same job, attempt and time) is ignored, so replaying is safe. */
  def attemptFailed(f: AttemptFailure): MemoryState =
    val old = failures.getOrElse(f.jobId, Vector.empty)
    if old.exists(o => o.attempt == f.attempt && o.at == f.at) then this
    else
      val known  = jobs.contains(f.jobId)
      val newJob =
        if known then !old.exists(_.group == f.group)
        else !errors.groups.get(f.group).exists(_.recentJobs.contains(f.jobId))
      keepFailure(f).copy(errors = errors.failed(f, newJob))

  /** A failed attempt kept with its job only (the newest few per job); unknown jobs are
    * ignored. */
  def keepFailure(f: AttemptFailure): MemoryState =
    if !jobs.contains(f.jobId) then this
    else
      val old = failures.getOrElse(f.jobId, Vector.empty)
      if old.exists(o => o.attempt == f.attempt && o.at == f.at) then this
      else
        val kept = (old :+ f).sortBy(x => (x.at, x.attempt))
          .takeRight(zstrawberries.engine.ErrorBook.keepPerJob)
        copy(failures = failures.updated(f.jobId, kept))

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
