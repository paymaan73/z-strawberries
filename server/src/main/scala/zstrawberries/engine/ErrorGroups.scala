// The error groups of one engine (docs/errors.md): every failed attempt is stored with its
// job and counted in its group (ErrorBook, in the project's log); the API lists the groups,
// shows one with its recent jobs and newest backtrace, sets their status and runs their
// failed jobs again.
//
// `attemptFailed` is the one path every failure takes, whoever ran the attempt: a handler in
// this server, a webhook app that answered with a failure body, an external worker that
// reported a failure. It is called by the runner after each failed attempt.
package zstrawberries.engine

import zio.*
import zstrawberries.cluster.Protocol
import zstrawberries.model.*
import zstrawberries.model.ApiError.*
import zstrawberries.store.JobStore

final class ErrorGroups(store: JobStore, project: String, clusterVersion: () => Int):
  /** True once every node knows the log entries (cluster version 11). */
  def mayWrite: Boolean = clusterVersion() >= Protocol.errorGroups

  /** A failed attempt of a job, from the error it failed with: stored with the job and
    * counted in its group. Returns the failure as stored. */
  def attemptFailed(job: Job, attempt: Int, error: Throwable): UIO[AttemptFailure] =
    Time.now.flatMap(now => record(ErrorGrouping.fromError(job, project, attempt, now, error)))

  /** A failed attempt that ended without an error value (a force kill, the runtime limit,
    * an unknown handler): `errorClass` is its error code. */
  def ended(job: Job, attempt: Int, errorClass: String, message: String): UIO[AttemptFailure] =
    Time.now.flatMap(now =>
      record(ErrorGrouping.failure(job, project, attempt, now, errorClass, message)))

  private def record(f: AttemptFailure): UIO[AttemptFailure] =
    ZIO.when(mayWrite)(store.recordFailure(f)).as(f)

  // ---- what the API does ----

  /** The groups, newest lastSeen first; `status` open, resolved, ignored (or all). */
  def list(status: Option[String], limit: Int): IO[ApiError, List[ErrorGroup]] =
    for
      wanted <- ZIO.fromEither(statusFilter(status)).mapError(BadRequest(_))
      _      <- ZIO.when(limit < 1 || limit > ErrorGroups.maxLimit)(ZIO.fail(BadRequest(
                  s"limit must be 1 to ${ErrorGroups.maxLimit}")))
      book   <- store.errors
      now    <- Time.now
    yield book.groups.values.filter(g => wanted.forall(_ == g.status)).toList
      .sortBy(g => (-g.lastSeen, g.id)).take(limit).map(_.view(now))

  /** How many groups are open (the dashboard's badge). */
  def openCount: UIO[Int] = store.errors.map(_.groups.valuesIterator.count(_.status == ErrorStatus.open))

  def get(id: String): IO[ApiError, ErrorGroupDetails] =
    for
      g    <- find(id)
      now  <- Time.now
      jobs <- ZIO.foreach(g.recentJobs)(store.get).map(_.flatten)
      // The newest failure of the group that is still kept with its job has the backtrace;
      // the group keeps its newest one too, for when the job is gone.
      kept <- ZIO.foreach(jobs)(j => store.failures(j.id).map(_.filter(_.group == id)))
      latest = (kept.flatten ++ g.latest.toList).sortBy(f => (-f.at, -f.attempt)).headOption
    yield ErrorGroupDetails(g.view(now), jobs, latest, latest.toList.flatMap(_.backtrace))

  /** Sets a group's status by hand: resolved, ignored, or open again. */
  def setStatus(id: String, status: String, by: Option[String]): IO[ApiError, ErrorGroup] =
    for
      _   <- gate
      _   <- find(id)
      now <- Time.now
      _   <- store.saveError(ErrorChange.StatusSet(id, status, now, by.map(_.trim)
               .filter(_.nonEmpty).map(_.take(100))))
               .mapError(e => Conflict(s"the change was not stored: ${e.getMessage}; retry"))
      _   <- ZIO.logInfo(s"error group $id of project $project: $status" +
               by.fold("")(b => s" by $b"))
      g   <- find(id)
    yield g.view(now)

  /** The ids of the group's jobs that ended Failed with their last failure in this group. */
  def failedJobs(id: String): IO[ApiError, List[String]] =
    for
      _      <- find(id)
      failed <- store.list(None, Some(JobStatus.Failed), Int.MaxValue)
      mine   <- ZIO.filter(failed)(j =>
                  store.failures(j.id).map(_.lastOption.exists(_.group == id)))
    yield mine.map(_.id)

  private def find(id: String): IO[ApiError, GroupRecord] =
    store.errors.flatMap(b => ZIO.fromOption(b.groups.get(id))
      .orElseFail(NotFound(s"no error group '$id'")))

  private def gate: IO[ApiError, Unit] =
    val reached = clusterVersion()
    ZIO.when(reached < Protocol.errorGroups)(ZIO.fail(Conflict(
      "the cluster is being upgraded: error groups can be changed once every node runs " +
        s"0.15.0 or newer (cluster version ${Protocol.errorGroups}, now $reached)"))).unit

  private def statusFilter(status: Option[String]): Either[String, Option[String]] =
    status.map(_.trim.toLowerCase).filter(_.nonEmpty) match
      case None | Some("all")                       => Right(None)
      case Some(s) if ErrorStatus.all.contains(s) => Right(Some(s))
      case Some(s) => Left(s"unknown status '$s' (${(ErrorStatus.all :+ "all").mkString(", ")})")

object ErrorGroups:
  val maxLimit     = 1000
  val defaultLimit = 100
