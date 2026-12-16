// This node's part in planned changes: readiness, drain, a gentle stop, and the background
// upkeep that keeps leaders where they belong.
//
//   readiness  GET /readyz: ready once it knows the project list's leader, has joined every
//              project group and has caught up with each; not ready while draining,
//              stopping, or when it is older than the cluster
//   drain      hand every project this node leads to another node (graceful handover, see
//              LeaderEngine) and stop standing for election, so it leads nothing; undrain
//              lets it lead again. Running jobs may end within the shutdown timeout and are
//              interrupted after it, as on a stop. Not kept across restarts: a restarted
//              node is undrained.
//   stop       on a stop signal: drain, with running jobs allowed to end within
//              ZSTRAWBERRIES_SHUTDOWN_TIMEOUT_SECONDS, then interrupted
//   upkeep     every couple of seconds:
//                - equal Raft priorities in every group this node leads (see RaftNode)
//                - on the project list's leader: raise the cluster version once every node
//                  runs this protocol version (see Protocol)
//                - while draining: hand over whatever this node still leads
//                - rebalance: give a project back to its preferred node once that node is
//                  up and ready again (see Rebalancer)
package zstrawberries.cluster

import org.apache.ratis.protocol.RaftGroupId
import zio.*
import zio.http.*
import zio.json.*
import zstrawberries.api.Readiness
import zstrawberries.engine.Projects.builtInName

/** Cluster timing. Every node should use the same values. */
final case class ClusterSettings(
    lease: Duration = LeaderEngine.defaultLease,
    handoverWait: Duration = 25.seconds,   // how long running jobs may take to end on a drain or stop
    rebalance: Boolean = true,             // ZSTRAWBERRIES_REBALANCE=auto|off
    rebalanceEvery: Duration = 5.seconds,  // at most one project moves per node per period
    settle: Duration = 30.seconds,         // a node must be ready this long before leaders move to it
    patience: Duration = 2.minutes,        // a busy project waits this long for an idle moment to move
    upkeepEvery: Duration = 2.seconds
)

/** Flags other parts read: is this node draining, is it stopping. */
final class NodeState(drainingRef: Ref[Boolean], stoppingRef: Ref[Boolean]):
  def draining: UIO[Boolean] = drainingRef.get
  def stopping: UIO[Boolean] = stoppingRef.get
  private[cluster] def setDraining(on: Boolean): UIO[Unit] = drainingRef.set(on)
  private[cluster] def setStopping: UIO[Unit]              = stoppingRef.set(true)

object NodeState:
  def make: UIO[NodeState] = Ref.make(false).zipWith(Ref.make(false))(NodeState(_, _))

/** How this node learns about the other nodes: their GET /readyz. None when a node does not
  * answer, or answers without a version (0.7.0 and older have no /readyz). */
trait PeerProbe:
  def readiness(peer: Peer): UIO[Option[Readiness]]

object PeerProbe:
  def http(client: Client): PeerProbe = peer =>
    (for
      url  <- ZIO.fromEither(URL.decode(s"${peer.httpUrl}/readyz"))
      res  <- client.batched(Request.get(url))
      text <- res.body.asString
    yield text.fromJson[Readiness].toOption)
      .timeout(1.second).map(_.flatten).orElseSucceed(None)

final class NodeControl(
    projects: ClusterProjects,
    probe: PeerProbe,
    peers: Ref[Map[String, NodeControl.PeerSeen]],
    paused: Ref[Set[RaftGroupId]],
    seenLeader: Ref[Set[RaftGroupId]],
    rebalancer: Rebalancer,
    version: Int
):
  import NodeControl.*
  private val cluster  = projects.cluster
  private val config   = cluster.config
  private val self     = config.self.id
  private val settings = projects.settings
  private val state    = projects.state

  def draining: UIO[Boolean] = state.draining

  def readiness: UIO[Readiness] =
    for
      stopping <- state.stopping
      draining <- state.draining
      why      <- notReadyBecause
      reason    = if stopping then Some("stopping") else if draining then Some("draining") else why
    yield Readiness(self, version, reason.isEmpty, reason.getOrElse("ready"), draining, stopping)

  private def notReadyBecause: UIO[Option[String]] =
    Protocol.tooOld(cluster.registry.current.clusterVersion) match
      case Some(problem) => ZIO.some(problem)
      case None =>
        for
          meta    <- cluster.metaStatus
          missing <- projects.notJoined
          groups  <- cluster.groupIds
          behind  <- ZIO.filter(groups)(caughtUpOnce(_).map(!_))
        yield
          if meta.leader.isEmpty then Some("starting: no leader of the project list yet")
          else if missing.nonEmpty then Some(s"starting: joining ${missing.size} project group(s)")
          else if behind.nonEmpty then Some(s"catching up in ${behind.size} group(s)")
          else None

  // A group counts once this node has seen a leader in it and applied its log; after that
  // an election (no leader for a moment) does not make the node unready.
  private def caughtUpOnce(id: RaftGroupId): UIO[Boolean] =
    seenLeader.get.flatMap { seen =>
      if seen(id) then cluster.caughtUp(id, catchUpSlack, needLeader = false)
      else cluster.caughtUp(id, catchUpSlack, needLeader = true).tap(ok => ZIO.when(ok)(seenLeader.update(_ + id)))
    }

  /** Starts a drain (returns at once); `GET /cluster` shows when this node leads nothing. */
  def drain: UIO[Unit] =
    state.setDraining(true) *> ZIO.logInfo(s"node $self: draining, handing over every project it leads") *>
      (pauseAll *> handOverAll(interrupt = true, settings.handoverWait)).forkDaemon.unit

  def undrain: UIO[Unit] =
    for
      _      <- state.setDraining(false)
      groups <- paused.getAndSet(Set.empty)
      _      <- ZIO.foreachDiscard(groups)(id => cluster.pauseElections(id, pause = false).ignoreLogged)
      _      <- ZIO.logInfo(s"node $self: undrained, it may lead projects again")
    yield ()

  /** A stop signal: lead nothing, letting running jobs end within the shutdown timeout. */
  def stop: UIO[Unit] =
    for
      _ <- state.setStopping *> state.setDraining(true)
      _ <- pauseAll
      _ <- handOverAll(interrupt = true, settings.handoverWait)
    yield ()

  /** The names of the projects (and the project list) this node leads now. */
  def leading: UIO[List[String]] =
    for
      all  <- projects.all
      led  <- ZIO.filter(all.toList)((_, m) => m.node.isLeaderReady)
      meta <- cluster.metaLeaderReady
    yield led.map(_._1).sorted ++ Option.when(meta)("(project list)")

  private def pauseAll: UIO[Unit] =
    for
      groups <- cluster.groupIds
      done   <- paused.get
      _      <- ZIO.foreachDiscard(groups.filterNot(done)) { id =>
                  cluster.pauseElections(id, pause = true).zipRight(paused.update(_ + id)).ignoreLogged
                }
    yield ()

  // Every project this node leads, all at once: idle ones move in about a second, busy ones
  // after their running jobs end. Then the project list, which has no jobs.
  // On a stop, a project with nowhere to go is still handed over (its jobs end, its engine
  // closes, the marker is written); on a drain it simply stays until a node can take it.
  private def handOverAll(interrupt: Boolean, wait: Duration): UIO[Unit] =
    for
      _        <- lookAtPeers // fresh: another node may be stopping too
      stopping <- state.stopping
      all      <- projects.all
      marker   <- ZIO.succeed(cluster.registry.current.clusterVersion >= Protocol.leaseMarker)
      targets  <- targetsFor
      _        <- ZIO.foreachParDiscard(all.toList) { (name, m) =>
                    m.node.isLeaderReady.flatMap(leads => ZIO.when(leads && (stopping || targets(name).nonEmpty))(
                      m.leader.handOver(targets(name), wait, interrupt, marker)))
                  }
      meta     <- cluster.metaLeaderReady
      _        <- ZIO.when(meta)(ZIO.foldLeft(targets(""))(false) { (done, to) =>
                    if done then ZIO.succeed(true)
                    else cluster.transfer(ClusterServer.metaGroupId, to, 3.seconds).as(true).orElseSucceed(false)
                  })
    yield ()

  // Where a project can go: nodes that are ready and not draining, its preferred node first;
  // then nodes we know nothing about (a peer that does not answer /readyz may still be fine,
  // and Raft refuses a node that is not up to date). Nodes known to be draining are skipped.
  private def targetsFor: UIO[String => List[String]] =
    peers.get.map { seen =>
      val others  = config.peers.map(_.id).filterNot(_ == self)
      val good    = others.filter(id => seen.get(id).flatMap(_.last).exists(r => r.ready))
      val unknown = others.filter(id => seen.get(id).flatMap(_.last).isEmpty)
      name => {
        val home = if name.isEmpty then None else Some(ClusterServer.preferredNode(config, name))
        val first = good.sortBy(id => if home.contains(id) then 0 else 1)
        first ++ unknown
      }
    }

  /** One round of upkeep; runs every `upkeepEvery` (see make). */
  private[cluster] def upkeep: UIO[Unit] =
    for
      _ <- equalize
      _ <- lookAtPeers
      _ <- raiseClusterVersion
      d <- state.draining
      s <- state.stopping
      _ <- ZIO.when(d && !s)(pauseAll *> leading.flatMap(l =>
             ZIO.when(l.nonEmpty)(handOverAll(interrupt = true, settings.handoverWait))))
      _ <- ZIO.unless(d || s)(rebalancer.maybeStep(projects, peers))
    yield ()

  private def equalize: UIO[Unit] =
    cluster.groupIds.flatMap(ZIO.foreachDiscard(_) { id =>
      cluster.equalizePriorities(id)
        .tap(changed => ZIO.when(changed)(ZIO.logInfo(s"group $id: equal Raft priorities now; " +
          "leaders move back to their preferred node only by graceful handover")))
        .ignoreLogged
    })

  private def lookAtPeers: UIO[Unit] =
    for
      now  <- Clock.nanoTime
      seen <- ZIO.foreachPar(config.peers.filterNot(_.id == self))(p => probe.readiness(p).map(p.id -> _))
      _    <- peers.update(old => seen.map { (id, r) =>
                val before = old.get(id)
                val since  = if r.exists(_.ready) then before.flatMap(_.readySince).orElse(Some(now)) else None
                id -> PeerSeen(r, since)
              }.toMap)
    yield ()

  private def raiseClusterVersion: UIO[Unit] =
    ZIO.whenZIO(cluster.metaLeaderReady) {
      val now = cluster.registry.current.clusterVersion
      ZIO.when(now < Protocol.version && version >= Protocol.version) {
        peers.get.flatMap { seen =>
          val all = config.peers.filterNot(_.id == self).forall(p =>
            seen.get(p.id).flatMap(_.last).exists(_.version >= Protocol.version))
          ZIO.when(all)(
            cluster.submitMeta(RegistryMachine.Change.SetClusterVersion(Protocol.version)) *>
              ZIO.logInfo(s"every node runs protocol version ${Protocol.version}: cluster version raised from $now"))
        }
      }
    }.ignoreLogged

object NodeControl:
  /** What this node last heard from a peer, and since when it has been ready (monotonic). */
  final case class PeerSeen(last: Option[Readiness], readySince: Option[Long])

  // A follower may trail the commit index it knows by this many entries and still count as
  // caught up (it applies them within milliseconds).
  private val catchUpSlack = 50L

  /** `version` is this node's protocol version; only tests pass an older one. */
  def make(projects: ClusterProjects, probe: PeerProbe, version: Int = Protocol.version): URIO[Scope, NodeControl] =
    for
      peers   <- Ref.make(Map.empty[String, PeerSeen])
      paused  <- Ref.make(Set.empty[RaftGroupId])
      seen    <- Ref.make(Set.empty[RaftGroupId])
      rebal   <- Rebalancer.make(projects.settings)
      control  = NodeControl(projects, probe, peers, paused, seen, rebal, version)
      _       <- control.upkeep.repeat(Schedule.spaced(projects.settings.upkeepEvery)).forkScoped
    yield control
