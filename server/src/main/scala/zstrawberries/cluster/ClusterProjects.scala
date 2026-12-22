// The organization's projects in a cluster. The list of projects is the meta group's state;
// every project is its own Raft group: its own replicated log and memory on every node, and
// its own leader, which alone runs the project's engine. Group leaders are spread over the
// nodes (each project prefers one node, by its name), so every node is the master of some
// projects and a follower of the others.
//
// Every node runs `sync` all the time: it joins the group of every project in the list (and
// starts its LeaderEngine), and leaves the groups of projects that were removed. Changes to
// the list go through the meta group's leader (ClusterRoutes forwards them there).
package zstrawberries.cluster

import zio.*
import zio.http.*
import zstrawberries.api.ProjectRoutes.Answer
import zstrawberries.engine.*
import zstrawberries.engine.Projects.*
import zstrawberries.model.*
import zstrawberries.model.ApiError.*

final class ClusterProjects(
    orgName: String,
    orgTitle: String,
    val cluster: ClusterServer,
    builtIn: Setup,
    tools: Tools,
    batchSize: Int,
    batchWait: Duration,
    born: Long,
    answerFor: (String, ClusterProjects.Member) => Answer,
    members: Ref.Synchronized[Map[String, ClusterProjects.Member]],
    val settings: ClusterSettings,
    val state: NodeState
) extends ProjectDirectory[Answer]:
  import ClusterProjects.*

  def find(name: String): UIO[Option[Answer]] = members.get.map(_.get(name).map(m => answerFor(name, m)))

  def member(name: String): UIO[Option[Member]] = members.get.map(_.get(name))

  /** The engines this node runs now (the projects it leads), by project name. */
  def engines: UIO[List[(String, Engine)]] =
    members.get
      .flatMap(all =>
        ZIO.foreach(all.toList.sortBy(_._1))((name, m) => m.leader.engine.map(_.map(name -> _))))
      .map(_.flatten)

  /** Paused queues of every project, from this node's replicated copy of each log. */
  def pausedQueues: UIO[List[PausedQueue]] =
    members.get.map(_.toList.sortBy(_._1).flatMap((name, m) =>
      m.node.machine.current.pausedQueues.toList.sortBy(_._1)
        .map((q, at) => PausedQueue(name, q, at))))

  /** Every project this node is a member of, the built-in one included. */
  def all: UIO[Map[String, Member]] = members.get

  /** The projects in the list that this node has not joined yet. */
  def notJoined: UIO[List[String]] =
    members.get.map(now => cluster.registry.current.projects.map(_.name).filterNot(now.contains))

  private def saved: List[SavedProject] =
    builtInProject(born).copy(queues = builtIn.queues) :: cluster.registry.current.projects

  def org: UIO[OrgInfo] =
    for
      all   <- members.get
      infos <- ZIO.foreach(saved) { p =>
                 all.get(p.name) match
                   case None    => ZIO.succeed(infoOf(p, zstrawberries.store.MemoryState.empty(1), None))
                   case Some(m) => m.node.status.map(s => infoOf(p, m.node.machine.current, s.leader))
               }
    yield OrgInfo(orgName, orgTitle, cluster = true, infos)

  def project(name: String): IO[ApiError, ProjectInfo] =
    org.map(_.projects.find(_.name == name)).someOrFail(NotFound(s"no project '$name'"))

  def add(req: NewProject): IO[ApiError, ProjectInfo] =
    for
      _   <- onMetaLeader
      _   <- checkNew(req, cluster.registry.current.projects.map(_.name))
      _   <- externalAllowed(req.queues)
      now <- Time.now
      p    = SavedProject(req.name, title(req.title, req.name), now, req.queues)
      _   <- commit(RegistryMachine.Change.Put(p))
    yield infoOf(p, zstrawberries.store.MemoryState.empty(1), None)

  def change(name: String, change: ProjectChange): IO[ApiError, ProjectInfo] =
    for
      _    <- onMetaLeader
      old  <- ownProject(cluster.registry.current, name)
      m    <- member(name)
      open  = m.toList.flatMap(_.node.machine.current.jobs.values.filter(j => !j.status.isFinished))
      next <- checkChange(old, change, ZIO.succeed(open))
      _    <- externalAllowed(next.queues.filterNot(old.queues.contains))
      _    <- commit(RegistryMachine.Change.Put(next))
      info <- project(name).orElseSucceed(infoOf(next, zstrawberries.store.MemoryState.empty(1), None))
    yield info.copy(title = next.title, queues = next.queues)

  def remove(name: String): IO[ApiError, Ack] =
    for
      _ <- onMetaLeader
      _ <- ownProject(cluster.registry.current, name)
      _ <- commit(RegistryMachine.Change.Remove(name))
    yield Ack(s"project $name removed with its jobs (every node leaves its Raft group)")

  // An external queue is saved once every node runs a build that knows pull workers: an
  // older leader would run its jobs itself (see Protocol.pullWorkers).
  private def externalAllowed(queues: List[QueueConfig]): IO[ApiError, Unit] =
    val reached = cluster.registry.current.clusterVersion
    ZIO.when(queues.exists(_.external) && reached < Protocol.pullWorkers)(ZIO.fail(Conflict(
      "the cluster is being upgraded: external queues work once every node runs 0.15.0 or " +
        s"newer (cluster version ${Protocol.pullWorkers}, now $reached)"))).unit

  private def onMetaLeader: IO[ApiError, Unit] =
    ZIO.unlessZIO(cluster.metaLeaderReady)(ZIO.fail(Conflict("this node does not lead the project list; retry"))).unit

  private def commit(change: RegistryMachine.Change): IO[ApiError, Unit] =
    cluster.submitMeta(change).mapError(e => Conflict(s"the change was not committed: ${e.getMessage}; retry"))

  /** Joins the groups of listed projects, leaves those of removed ones. */
  def sync: UIO[Unit] =
    members.updateZIO { now =>
      val listed = cluster.registry.current.projects
      val wanted = listed.map(_.name).toSet + builtInName
      for
        added <- ZIO.foldLeft(listed.filterNot(p => now.contains(p.name)))(now) { (acc, p) =>
                   join(p.name).map(m => acc + (p.name -> m))
                     .catchAllCause(c => ZIO.logDebug(s"project ${p.name}: not joined yet: ${c.squash.getMessage}").as(acc))
                 }
        gone   = added.keySet -- wanted
        _     <- ZIO.foreachDiscard(gone) { name =>
                   added(name).scope.close(Exit.unit) *>
                     cluster.leave(ClusterServer.projectGroupId(name))
                       .tapBoth(e => ZIO.logWarning(s"project $name: could not leave its group: $e"),
                         _ => ZIO.logInfo(s"project $name removed: left its Raft group")).ignore
                 }
      yield added -- gone
    }

  private def join(name: String): Task[Member] =
    val id = ClusterServer.projectGroupId(name)
    for
      _      <- cluster.join(id)
      node    = cluster.node(id)
      _      <- ZIO.succeed(node.machine.name = name)
      scope  <- Scope.make
      setup   = ZIO.succeed(cluster.registry.current.projects.find(_.name == name).map(p => Setup(p.queues, builtIn.handlers, Nil)))
      leader <- scope.extend[Any](LeaderEngine.make(name, node, setup, tools, batchSize, batchWait, settings.lease,
                  mayStart(cluster, state)))
      _      <- ZIO.logInfo(s"project $name: joined its Raft group")
    yield Member(node, leader, scope)

object ClusterProjects:
  final case class Member(node: RaftNode, leader: LeaderEngine, scope: Scope.Closeable)

  // No engine starts on a node that is stopping, or that is older than the cluster.
  private def mayStart(cluster: ClusterServer, state: NodeState): UIO[Boolean] =
    state.stopping.map(stopping => !stopping && Protocol.tooOld(cluster.registry.current.clusterVersion).isEmpty)

  def make(
      orgName: String,
      orgTitle: String,
      cluster: ClusterServer,
      builtIn: Setup,
      shared: Tools,
      batchSize: Int,
      batchWait: Duration,
      answerFor: (String, Member) => Answer,
      settings: ClusterSettings = ClusterSettings()
  ): ZIO[Scope, Nothing, ClusterProjects] =
    // Engines here are named by this node, and may write new kinds of log entries only
    // once every node knows them (see Protocol).
    val tools = shared.copy(node = cluster.config.self.id,
      clusterVersion = () => cluster.registry.current.clusterVersion)
    for
      born    <- Time.now
      state   <- NodeState.make
      node     = cluster.node(ClusterServer.defaultGroupId)
      _       <- ZIO.succeed(node.machine.name = builtInName)
      scope   <- Scope.make
      leader  <- scope.extend[Any](LeaderEngine.make(builtInName, node, ZIO.some(builtIn), tools, batchSize, batchWait,
                   settings.lease, mayStart(cluster, state)))
      members <- Ref.Synchronized.make(Map(builtInName -> Member(node, leader, scope)))
      projects = ClusterProjects(orgName, orgTitle, cluster, builtIn, tools, batchSize, batchWait, born, answerFor, members,
                   settings, state)
      _       <- ZIO.addFinalizer(members.get.flatMap(m => ZIO.foreachDiscard(m.values)(_.scope.close(Exit.unit))))
      _       <- projects.sync.repeat(Schedule.spaced(500.millis)).forkScoped
    yield projects
