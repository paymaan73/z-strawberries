// Backup and restore of the whole server or of one queue.
//
// A backup is every job (any status, with payload, attempts, retry rules, saved steps and
// idempotency key), its timeline and its side effects, and for the whole server the hub
// topics. A restore makes the server (or the queue) look exactly like the backup:
//
//   1. what is there now goes: waiting jobs leave their lanes, scheduled jobs stop
//      sleeping, running jobs are interrupted (their side effects stay), all are deleted;
//   2. the backup's jobs, events and side effects are stored as they were;
//   3. unfinished jobs go on, as after a restart: enqueued jobs go back in their queue,
//      scheduled jobs wait for their time, flow parents wait for their children, and jobs
//      that were running are enqueued again and go on after their saved steps.
//
// One restore at a time. Jobs of queues this server does not have, or with handlers it
// does not know, are refused before anything changes.
package zstrawberries.engine

import zio.*
import zstrawberries.model.*
import zstrawberries.model.ApiError.*
import zstrawberries.store.JobStore

final class Backups(
    store: JobStore,
    queues: QueueManager,
    scheduler: JobScheduler,
    running: RunningJobs,
    flows: Flows,
    recorder: Recorder,
    topics: Topics,
    configs: () => List[QueueConfig], // the queues now (they may change while it runs)
    handlerNames: () => Set[String],
    restoring: Semaphore,
    scripts: ScriptWorkers
):
  def backup(queue: Option[String], version: String): IO[ApiError, Backup] =
    for
      _       <- known(queue)
      now     <- Time.now
      jobs    <- all(queue).map(_.sortBy(_.createdAt))
      events  <- ZIO.foreach(jobs)(j => store.timeline(j.id)).map(_.flatten)
      effects <- ZIO.foreach(jobs)(j => store.sideEffects(j.id)).map(_.flatten)
      hub     <- ZIO.when(queue.isEmpty)(topics.infos)
      code    <- ZIO.when(queue.isEmpty)(store.scripts)
      kept     = configs().filter(c => queue.forall(_ == c.name))
    yield Backup(1, version, now, queue, kept, jobs, events, effects, hub, code)

  /** Restores `backup`, or only the part of it in `only` (a queue). */
  def restore(backup: Backup, only: Option[String]): IO[ApiError, RestoreResult] =
    restoring.withPermit {
      val scope = only.orElse(backup.queue)
      val jobs  = backup.jobs.filter(j => scope.forall(_ == j.queue))
      val ids   = jobs.map(_.id).toSet
      for
        _       <- ZIO.when(backup.format != 1)(ZIO.fail(BadRequest(s"backup format ${backup.format} is not known to this server")))
        _       <- known(scope)
        _       <- ZIO.when(only.isDefined && backup.queue.exists(q => !only.contains(q)))(
                     ZIO.fail(BadRequest(s"this backup is of queue ${backup.queue.get}, not ${only.get}")))
        workers  = backup.scripts.filter(_ => scope.isEmpty)
        _       <- check(jobs, workers.toList.flatten.map(_.name).toSet)
        removed <- clear(scope)
        _       <- ZIO.foreachDiscard(workers)(scripts.replaceAll)
        _       <- ZIO.foreachParDiscard(jobs)(j => store.save(j).orDie).withParallelism(64)
        events   = backup.timeline.filter(e => ids(e.jobId)).sortBy(_.at)
        effects  = backup.sideEffects.filter(e => ids(e.jobId)).sortBy(e => (e.jobId, e.seq))
        _       <- ZIO.foreachDiscard(events)(store.addEvent)
        _       <- ZIO.foreachDiscard(effects)(store.saveSideEffect)
        hub     <- ZIO.foreach(backup.topics.filter(_ => scope.isEmpty))(topics.replaceAll)
        counts  <- restart(jobs)
        (back, later) = counts
        where    = scope.fold("the whole server")(q => s"queue $q")
        _       <- ZIO.logInfo(s"restore of $where: ${jobs.size} jobs back, $removed removed")
      yield RestoreResult(scope, removed, jobs.size, events.size, effects.size, hub, back, later,
        s"$where is as it was at the backup: ${Format.count(jobs.size, "job")}, " +
          s"$back back in their queues, $later scheduled")
    }

  private def all(queue: Option[String]): UIO[List[Job]] = store.list(queue, None, Int.MaxValue)

  private def known(queue: Option[String]): IO[ApiError, Unit] =
    ZIO.foreachDiscard(queue)(q =>
      ZIO.when(queues.config(q).isEmpty)(ZIO.fail(NotFound(s"no queue named '$q'"))))

  private def check(jobs: List[Job], restoredScripts: Set[String]): IO[ApiError, Unit] =
    val known     = handlerNames() ++ restoredScripts
    val noQueue   = jobs.map(_.queue).distinct.filter(q => queues.config(q).isEmpty)
    val noHandler = jobs.filterNot(_.status.isFinished).map(_.handler).distinct.filterNot(known)
    ZIO.when(noQueue.nonEmpty)(ZIO.fail(BadRequest(
      s"the backup has jobs in queues this server does not have: ${noQueue.mkString(", ")}"))) *>
      ZIO.when(noHandler.nonEmpty)(ZIO.fail(BadRequest(
        s"the backup has unfinished jobs for handlers this server does not have: ${noHandler.mkString(", ")}"))).unit

  // Twice, because a worker may take a job from its lane while the first round runs.
  private def clear(scope: Option[String]): UIO[Int] =
    def round: UIO[Int] =
      for
        _    <- queues.drain(scope)
        now  <- all(scope)
        _    <- ZIO.foreachDiscard(now)(j => scheduler.cancel(j.id))
        busy <- running.ids(scope)
        _    <- ZIO.foreachParDiscard(busy)(running.stop(_, StopMode.Interrupt))
        _    <- ZIO.foreachParDiscard(now)(j => store.delete(j.id).orDie).withParallelism(64)
      yield now.size
    round.zipWith(round)(_ + _)

  private def restart(jobs: List[Job]): UIO[(Int, Int)] =
    val byStatus = jobs.sortBy(_.createdAt).groupBy(_.status).withDefaultValue(Nil)
    for
      _ <- ZIO.foreachDiscard(byStatus(JobStatus.Waiting))(flows.resume)
      _ <- ZIO.foreachDiscard(byStatus(JobStatus.Scheduled))(scheduler.schedule)
      _ <- ZIO.foreachDiscard(byStatus(JobStatus.Enqueued))(queues.push)
      _ <- ZIO.foreachDiscard(byStatus(JobStatus.Running)) { job =>
             val again = job.copy(status = JobStatus.Enqueued)
             recorder.event(job.id, EventKind.Recovered,
               "was running when the backup was made; enqueued again, it goes on after its saved steps") *>
               store.update(again) *> queues.push(again)
           }
    yield (byStatus(JobStatus.Enqueued).size + byStatus(JobStatus.Running).size, byStatus(JobStatus.Scheduled).size)

  private object Format:
    def count(n: Int, word: String): String = if n == 1 then s"1 $word" else s"$n ${word}s"
