// The projects of this server's organization. Every project is a whole engine of its own:
// its own queues, workers, jobs, topics, scheduler and memory, and its own append-only log
// (under <data dir>/projects/<project>). The handlers are the server's code and are shared.
// The built-in project "default" is the engine the server always had: its queues come from
// the code and its log is the data dir itself. The project list is kept in
// <data dir>/projects.json, written atomically. (In a cluster, see cluster/ClusterProjects.)
package zstrawberries.engine

import zstrawberries.model.Words.{count, verb}
import java.nio.file.{Files, Path, StandardCopyOption}
import java.nio.charset.StandardCharsets.UTF_8
import zio.*
import zio.json.*
import zstrawberries.model.*
import zstrawberries.model.ApiError.*
import zstrawberries.store.{JobStore, LogStore, LogStoreConfig, MemoryState}

/** The organization's projects, as the API sees them; A answers a project's requests. */
trait ProjectDirectory[+A]:
  def org: UIO[OrgInfo]
  def project(name: String): IO[ApiError, ProjectInfo]
  def add(req: NewProject): IO[ApiError, ProjectInfo]
  def change(name: String, change: ProjectChange): IO[ApiError, ProjectInfo]
  def remove(name: String): IO[ApiError, Ack]
  def find(name: String): UIO[Option[A]]

/** A running project: its engine and whatever the server built on it (its HTTP routes). */
final case class LiveProject[+R](engine: Engine, extra: R, scope: Scope.Closeable)

final class Projects[R](
    orgName: String,
    orgTitle: String,
    store: LogStoreConfig,
    handlers: List[JobHandler],
    tools: Tools,
    builtIn: LiveProject[R],
    builtInCreated: Long,
    build: (String, Engine) => R,
    live: Ref.Synchronized[Map[String, LiveProject[R]]],
    saved: Ref[Projects.Saved]
) extends ProjectDirectory[R]:
  import Projects.*

  def find(name: String): UIO[Option[R]] = running(name).map(_.map(_.extra))

  /** Every project's engine, by project name, the built-in one first. */
  def engines: UIO[List[(String, Engine)]] =
    live.get.map(m =>
      (builtInName -> builtIn.engine) :: m.toList.sortBy(_._1).map((n, p) => n -> p.engine))

  /** The project's engine, if it exists. */
  def running(name: String): UIO[Option[LiveProject[R]]] =
    if name == builtInName then ZIO.some(builtIn) else live.get.map(_.get(name))

  def org: UIO[OrgInfo] =
    for
      all   <- saved.get
      lives <- live.get
      infos <- ZIO.foreach(builtInProject(builtInCreated) :: all.projects) { p =>
                 val engine = if p.name == builtInName then Some(builtIn.engine) else lives.get(p.name).map(_.engine)
                 engine.fold(ZIO.succeed(infoOf(p, MemoryState.empty(1), None)))(e => infoFrom(p, e))
               }
    yield OrgInfo(orgName, orgTitle, cluster = false, infos)

  def project(name: String): IO[ApiError, ProjectInfo] =
    org.map(_.projects.find(_.name == name)).someOrFail(NotFound(s"no project '$name'"))

  def add(req: NewProject): IO[ApiError, ProjectInfo] =
    live.modifyZIO { lives =>
      for
        all     <- saved.get
        _       <- checkNew(req, all.projects.map(_.name))
        now     <- Time.now
        p        = SavedProject(req.name, title(req.title, req.name), now, req.queues)
        started <- start(req.name, req.queues)
        _       <- write(all.copy(projects = all.projects :+ p))
        info    <- infoFrom(p, started.engine)
      yield (info, lives + (req.name -> started))
    }

  /** A new title and/or new queues. Queues are added, changed and removed in the running
    * engine (see QueueManager.reconfigure): no restart, no running job is interrupted. */
  def change(name: String, change: ProjectChange): IO[ApiError, ProjectInfo] =
    live.modifyZIO { lives =>
      for
        all   <- saved.get
        old   <- ownProject(all, name)
        now    = lives(name)
        next  <- checkChange(old, change, now.engine.store.unfinished)
        _     <- write(all.copy(projects = all.projects.map(p => if p.name == name then next else p)))
        _     <- ZIO.when(next.queues != old.queues)(now.engine.queues.reconfigure(next.queues))
        info  <- infoFrom(next, now.engine)
      yield (info, lives)
    }

  /** Stops the project's engine and deletes its jobs, topics and log. */
  def remove(name: String): IO[ApiError, Ack] =
    live.modifyZIO { lives =>
      for
        all <- saved.get
        _   <- ownProject(all, name)
        _   <- ZIO.foreachDiscard(lives.get(name))(_.scope.close(Exit.unit))
        _   <- write(all.copy(projects = all.projects.filterNot(_.name == name)))
        _   <- deleteTree(dirOf(name)).orDie
      yield (Ack(s"project $name removed with its jobs"), lives - name)
    }

  private def start(name: String, queues: List[QueueConfig]): IO[ApiError, LiveProject[R]] =
    (for
      scope  <- Scope.make
      log    <- LogStore.make(store.copy(dir = dirOf(name))).provideEnvironment(ZEnvironment(scope))
                  .onError(_ => scope.close(Exit.unit))
      engine <- Engine.make(Setup(queues, handlers, Nil))
                  .provideEnvironment(
                    ZEnvironment[Scope, JobStore, Tools](scope, log, tools.copy(project = name)))
    yield LiveProject(engine, build(name, engine), scope))
      .tapErrorCause(c => ZIO.logErrorCause(s"project $name did not start", c))
      .mapError(e => BadRequest(s"project $name did not start: ${e.getMessage}"))

  private def dirOf(name: String): Path = store.dir.resolve("projects").resolve(name)

  private def write(next: Saved): UIO[Unit] =
    ZIO.attemptBlocking {
      val file = fileOf(store.dir)
      Files.createDirectories(file.getParent)
      val temp = file.resolveSibling("projects.json.tmp")
      Files.writeString(temp, next.toJsonPretty, UTF_8)
      Files.move(temp, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE)
    }.orDie *> saved.set(next)

  private def infoFrom(p: SavedProject, engine: Engine): UIO[ProjectInfo] =
    for
      queues <- engine.queues.infos
      jobs   <- engine.store.list(None, None, Int.MaxValue)
      busy   <- engine.running.ids(None)
    yield ProjectInfo(p.name, p.title, p.createdAt, p.name == builtInName,
      if p.name == builtInName then queues.map(_.config) else p.queues,
      jobs.size, jobs.count(j => !j.status.isFinished), busy.size)

object Projects:
  val builtInName = "default"

  final case class SavedProject(name: String, title: String, createdAt: Long, queues: List[QueueConfig])
      derives JsonCodec
  /** `clusterVersion` is used in cluster mode only (the meta group's state): the protocol
    * version every node has reached, see cluster/Protocol. Old files have no field: 0. */
  final case class Saved(projects: List[SavedProject], clusterVersion: Int = 0) derives JsonCodec

  private val namePattern  = "[a-z0-9][a-z0-9-]{0,39}".r
  private val queuePattern = "[A-Za-z0-9][A-Za-z0-9_.-]{0,62}".r

  def fileOf(dir: Path): Path = dir.resolve("projects.json")

  def builtInProject(created: Long): SavedProject = SavedProject(builtInName, "Default", created, Nil)

  /** A project from what a cluster node knows: its saved settings and replicated state. */
  def infoOf(p: SavedProject, state: MemoryState, leader: Option[String]): ProjectInfo =
    val jobs = state.jobs.values
    ProjectInfo(p.name, p.title, p.createdAt, p.name == builtInName, p.queues, jobs.size,
      jobs.count(j => !j.status.isFinished), jobs.count(_.status == JobStatus.Running), leader)

  def checkName(name: String): IO[ApiError, Unit] =
    ZIO.unless(namePattern.matches(name))(ZIO.fail(BadRequest(
      s"project name '$name': use 1 to 40 lowercase letters, digits and '-', starting with a letter or digit"))).unit

  /** A new project: a free, valid name and valid queues. */
  def checkNew(req: NewProject, taken: List[String]): IO[ApiError, Unit] =
    for
      _ <- checkName(req.name)
      _ <- ZIO.when(req.name == builtInName || taken.contains(req.name))(ZIO.fail(Conflict(s"project ${req.name} exists")))
      _ <- ZIO.fromEither(checkQueues(req.queues)).mapError(BadRequest(_))
    yield ()

  /** The project after a change; a queue that still has unfinished jobs can not go. */
  def checkChange(old: SavedProject, change: ProjectChange, unfinished: UIO[List[Job]]): IO[ApiError, SavedProject] =
    val next = old.copy(title = change.title.map(t => title(Some(t), old.name)).getOrElse(old.title),
      queues = change.queues.getOrElse(old.queues))
    for
      _    <- ZIO.fromEither(checkQueues(next.queues)).mapError(BadRequest(_))
      gone  = old.queues.map(_.name).toSet -- next.queues.map(_.name)
      open <- unfinished.map(_.filter(j => gone(j.queue)))
      _    <- ZIO.when(open.nonEmpty)(ZIO.fail(Conflict(
                s"${open.map(_.queue).distinct.size match { case 1 => "queue"; case _ => "queues" }} " +
                  s"${open.map(_.queue).distinct.sorted.mkString(", ")} still " +
                  s"${verb(open.map(_.queue).distinct.size, "has", "have")} ${count(open.size, "unfinished job")}; " +
                  "let them finish or delete them first")))
    yield next

  def ownProject(all: Saved, name: String): IO[ApiError, SavedProject] =
    if name == builtInName then ZIO.fail(Conflict("the built-in project 'default' is set up by the server's code"))
    else ZIO.fromOption(all.projects.find(_.name == name)).orElseFail(NotFound(s"no project '$name'"))

  /** Queue settings a project may use; the same checks the server's own queues pass. */
  def checkQueues(queues: List[QueueConfig]): Either[String, Unit] =
    val names = queues.map(_.name)
    def each(q: QueueConfig): Either[String, Unit] =
      val n = q.name
      if !queuePattern.matches(n) then Left(s"queue name '$n': use letters, digits, '_', '-' and '.'")
      else if q.partitions < 1 || q.partitions > 64 then Left(s"queue $n: partitions must be 1 to 64")
      else if q.capacity.exists(_ < 1) then Left(s"queue $n: capacity must be at least 1")
      else if q.maxAttempts < 1 || q.maxAttempts > 100 then Left(s"queue $n: maxAttempts must be 1 to 100")
      else if q.backoffMillis < 0 then Left(s"queue $n: backoffMillis can not be negative")
      else if q.timeoutSeconds < 1 then Left(s"queue $n: timeoutSeconds must be at least 1")
      else if q.keyField.exists(_.trim.isEmpty) then Left(s"queue $n: keyField can not be empty")
      else if q.rateLimit.exists(r => r.jobs < 1 || r.perSeconds < 1) then
        Left(s"queue $n: a rate limit needs at least 1 job in at least 1 second")
      else if q.maxPayloadKb.exists(kb => kb < 1 || kb > 1024 * 1024) then Left(s"queue $n: maxPayloadKb must be 1 to 1048576")
      else if q.memoryMb.exists(mb => mb < 1 || mb > 1024 * 1024) then Left(s"queue $n: memoryMb must be 1 to 1048576")
      else if q.maxRuntimeSeconds.exists(_ < 1) then
        Left(s"queue $n: maxRuntimeSeconds must be at least 1")
      else if q.stuckAfterSeconds.exists(_ < 1) then
        Left(s"queue $n: stuckAfterSeconds must be at least 1")
      else if q.killAfterSeconds < 1 || q.killAfterSeconds > 3600 then
        Left(s"queue $n: killAfterSeconds must be 1 to 3600")
      else if q.agingSeconds < 1 || q.agingSeconds > 86400 then
        Left(s"queue $n: agingSeconds must be 1 to 86400")
      else if q.hosts.exists(h => HostNames.normal(h).isEmpty) then
        Left(s"queue $n: hosts are host names like api.stripe.com, not " +
          q.hosts.filter(h => HostNames.normal(h).isEmpty).mkString(", "))
      else RetryPolicy.check(q.retry, n, names.contains, _ => true)
    names.diff(names.distinct).headOption match
      case Some(twice) => Left(s"queue '$twice' is listed twice")
      case None        => queues.foldLeft[Either[String, Unit]](Right(()))((ok, q) => ok.flatMap(_ => each(q)))

  /** A valid organization name, for ZSTRAWBERRIES_ORG. */
  def checkOrg(name: String): Either[String, String] =
    if namePattern.matches(name) then Right(name)
    else Left(s"ZSTRAWBERRIES_ORG '$name': use 1 to 40 lowercase letters, digits and '-'")

  def title(text: Option[String], name: String): String =
    text.map(_.trim).filter(_.nonEmpty).getOrElse(name)

  def deleteTree(dir: Path): Task[Unit] =
    ZIO.attemptBlocking {
      if Files.exists(dir) then
        val walk = Files.walk(dir)
        try walk.sorted(java.util.Comparator.reverseOrder()).forEach(p => Files.delete(p))
        finally walk.close()
    }

  /** Loads projects.json and starts every project's engine. They stop with the scope. */
  def make[R](
      orgName: String,
      orgTitle: String,
      store: LogStoreConfig,
      handlers: List[JobHandler],
      builtIn: Engine,
      build: (String, Engine) => R
  ): ZIO[Scope & Tools, Throwable, Projects[R]] =
    for
      tools <- ZIO.service[Tools]
      file   = fileOf(store.dir)
      text  <- ZIO.attemptBlocking(if Files.exists(file) then Some(Files.readString(file, UTF_8)) else None)
      all   <- ZIO.fromEither(text.fold[Either[String, Saved]](Right(Saved(Nil)))(_.fromJson[Saved]))
                 .mapError(e => IllegalStateException(s"$file: $e"))
      now   <- Time.now
      // The built-in project is as old as the data dir.
      born  <- ZIO.attemptBlocking(Files.getAttribute(store.dir, "creationTime")
                 .asInstanceOf[java.nio.file.attribute.FileTime].toMillis).orElseSucceed(now)
      own   <- Scope.make
      first  = LiveProject(builtIn, build(builtInName, builtIn), own)
      live  <- Ref.Synchronized.make(Map.empty[String, LiveProject[R]])
      saved <- Ref.make(all)
      projects = Projects(orgName, orgTitle, store, handlers, tools, first, born, build, live, saved)
      _     <- ZIO.addFinalizer(live.get.flatMap(m => ZIO.foreachDiscard(m.values)(_.scope.close(Exit.unit))))
      _     <- ZIO.foreachDiscard(all.projects) { p =>
                 projects.start(p.name, p.queues).mapError(e => IllegalStateException(e.message))
                   .flatMap(lp => live.update(_ + (p.name -> lp)))
               }
      _     <- ZIO.logInfo(s"organization $orgName: ${count(all.projects.size + 1, "project")}")
    yield projects
