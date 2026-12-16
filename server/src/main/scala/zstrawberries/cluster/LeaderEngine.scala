// Runs one project's engine on that project's leader only. Every node watches its own role
// in the project's Raft group:
//   becomes leader -> wait until it has applied the whole log, then start an engine on a copy
//                     of the replicated state; recovery re-enqueues jobs that were running
//   stops leading  -> stop that engine (workers interrupted, nothing more is written)
//   queues changed -> change them in the running engine (no restart, no job interrupted)
//   project gone   -> stop
// In between, the project's API on this node is forwarded to its leader (see ClusterRoutes).
//
// A job never runs on two nodes at once. Raft alone does not promise that: a leader cut off
// from the majority still thinks it leads for a while and keeps running its jobs, while the
// majority elects a new leader that recovers the same jobs. So the engine holds a lease:
//   - the leader renews it by committing an empty batch through Raft (a majority must
//     answer) every lease / 5. When no renewal has succeeded for 3/5 of the lease, measured
//     from when the last good one was sent, it stops its own engine: workers are interrupted
//     and nothing more is written.
//   - a new leader waits one whole lease, on its own clock, after it has the log and before
//     it starts its engine. By then an old leader on the other side of a partition has
//     stopped. Only the rate of the clocks matters, not their time of day: both sides measure
//     durations with a monotonic clock, and 2/5 of the lease is left for drift and pauses.
//
// A planned move (drain, stop signal, rebalancing) is a handover instead of a crash:
//   1. this project goes quiet (its own switch: other projects keep working) and its running
//      jobs may end, up to a time limit;
//   2. the engine is closed: from here nothing of this project runs or writes on this node;
//   3. a LeaseReleased marker is committed, if every node knows it (cluster version 1) and
//      this node held the lease in the current term;
//   4. Raft moves the leadership to the chosen node at once (no election timeout).
// The new leader skips the lease wait only when it is provably safe: the marker is in the
// log and every batch after it comes from the new leader's own term. Any leader in between
// would have committed batches of its own term before running a job (one before and one
// after its lease wait), so a clean marker means nobody ran a job since the old engine was
// closed. In every other case (no marker, a snapshot dropped it, another term in between,
// an old node) the new leader waits the whole lease as before.
package zstrawberries.cluster

import zio.*
import zstrawberries.engine.*
import zstrawberries.store.*

final class LeaderEngine(
    name: String,
    node: RaftNode,
    current: Ref[Option[LeaderEngine.Active]],
    handingOver: Ref[Boolean],
    lock: Semaphore,
    oneAtATime: Semaphore,
    heldTerm: Ref[Option[Long]],
    lastStart: Ref[Option[LeaderEngine.StartKind]]
):
  import LeaderEngine.*

  /** The engine, if this node is the project's leader right now. */
  def engine: UIO[Option[Engine]] = current.get.map(_.map(_.engine))

  /** Jobs of this project running on this node now. */
  def running: UIO[Int] = current.get.flatMap(ZIO.foreach(_)(_.work.running)).map(_.getOrElse(0))

  /** When (monotonic nanos) this node's engine for the project started, if it runs. */
  def startedAt: UIO[Option[Long]] = current.get.map(_.map(_.startedAt))

  /** How the last engine start on this node went: after a lease wait, or at once. */
  def lastStartKind: UIO[Option[StartKind]] = lastStart.get

  def isHandingOver: UIO[Boolean] = handingOver.get

  /** What this node does for the project now, for /cluster. */
  def state: UIO[String] =
    for
      over    <- handingOver.get
      active  <- current.get
      leading <- node.isLeaderReady
    yield
      if over then "handing over"
      else if active.isDefined then "running"
      else if leading then "starting"
      else "follower"

  /**
   * Moves this project's leadership to the first of `targets` that takes it.
   *   wait:      how long running jobs may take to end
   *   interrupt: when they have not ended by then, interrupt them (they run again on the
   *              new leader, from their last saved step); otherwise give up the handover
   *              and let them go on (the rebalancer never interrupts a job)
   *   marker:    every node knows the LeaseReleased marker (cluster version 1)
   */
  def handOver(targets: List[String], wait: Duration, interrupt: Boolean, marker: Boolean): UIO[Handover] =
    val run =
      for
        _       <- handingOver.set(true)
        // Let a start that is under way (it may be waiting out a lease) finish first.
        _       <- lock.withPermit(ZIO.unit)
        leading <- node.isLeaderReady
        result  <- if !leading then ZIO.succeed(Handover.NotLeader) else quietThenMove(targets, wait, interrupt, marker)
      yield result
    // A drain and the rebalancer may ask at the same time: the second sees the first's result.
    oneAtATime.withPermit(run.ensuring(handingOver.set(false)))

  private def quietThenMove(targets: List[String], wait: Duration, interrupt: Boolean, marker: Boolean): UIO[Handover] =
    for
      active <- current.get
      left   <- ZIO.foreach(active)(_.work.drain(wait)).map(_.getOrElse(0))
      result <-
        if left > 0 && !interrupt then
          ZIO.foreachDiscard(active)(_.work.resume).as(Handover.Busy(left))
        else
          lock.withPermit {
            for
              _      <- ZIO.when(left > 0)(ZIO.logWarning(s"project $name: $left job(s) still running after " +
                          s"${wait.toSeconds} s are interrupted for the handover; they run again on the new leader"))
              // Closing the engine waits until its workers have stopped: nothing of this
              // project runs or writes on this node from here on.
              _      <- stop(current)
              term   <- node.term
              held   <- heldTerm.get
              marked <- ZIO.when(marker && held.contains(term))(
                          node.submit(Chunk(LogEntry.LeaseReleased(node.config.self.id, term))).as(true)
                            .catchAll(e => ZIO.logDebug(s"project $name: release marker not committed: $e").as(false))
                        ).map(_.getOrElse(false))
              moved  <- transferToFirst(targets)
              _      <- moved match
                          case Some(to) => ZIO.logInfo(s"project $name: handed over to $to" +
                                             (if marked then " (lease released, it starts at once)" else ""))
                          case None     => ZIO.logWarning(s"project $name: no node took the leadership " +
                                             s"(tried ${targets.mkString(", ")}); this node goes on leading")
            yield moved.fold(Handover.Failed)(Handover.Moved(_))
          }
    yield result

  private def transferToFirst(targets: List[String]): UIO[Option[String]] =
    ZIO.foldLeft(targets)(Option.empty[String]) {
      case (done @ Some(_), _) => ZIO.succeed(done)
      case (None, to) =>
        node.transferTo(to, transferTimeout).as(Some(to))
          .catchAll(e => ZIO.logDebug(s"project $name: transfer to $to failed: ${e.getMessage}").as(None))
    }

object LeaderEngine:
  final case class Active(engine: Engine, setup: Setup, scope: Scope.Closeable, renewed: Ref[Long],
      work: WorkSwitch, startedAt: Long)

  /** How a new leader started its engine: after waiting out the lease, or at once because
    * the old leader released it. */
  enum StartKind:
    case AfterLease, Released

  enum Handover:
    case Moved(to: String)
    case Busy(running: Int) // jobs did not end in time and were left running: not moved
    case NotLeader
    case Failed             // no node took the leadership

  /** How long a leader's right to run jobs lasts without a renewal through the majority. */
  val defaultLease: Duration = 5.seconds

  // How long Raft may take to move the leadership to one node (it lets it catch up first).
  private val transferTimeout: Duration = 3.seconds

  // The leader stops running jobs when its last good renewal is older than this.
  private def fence(lease: Duration): Duration = lease.multipliedBy(3).dividedBy(5)

  /** `setup` is read on every check: None means the project is gone. `mayStart` is false
    * while this node is stopping or is too old for the cluster: then no engine starts here. */
  def make(
      name: String,
      node: RaftNode,
      setup: UIO[Option[Setup]],
      tools: Tools,
      batchSize: Int,
      batchWait: Duration,
      lease: Duration = defaultLease,
      mayStart: UIO[Boolean] = ZIO.succeed(true)
  ): URIO[Scope, LeaderEngine] =
    for
      current <- Ref.make(Option.empty[Active])
      over    <- Ref.make(false)
      lock    <- Semaphore.make(1)
      single  <- Semaphore.make(1)
      held    <- Ref.make(Option.empty[Long])
      last    <- Ref.make(Option.empty[StartKind])
      leader   = LeaderEngine(name, node, current, over, lock, single, held, last)
      _       <- ZIO.addFinalizer(stop(current))
      checks   = Checks(name, node, current, setup, tools, batchSize, batchWait, lease, mayStart, over, held, last)
      _       <- lock.withPermit(checks.once).repeat(Schedule.spaced(250.millis)).forkScoped
    yield leader

  private final case class Checks(
      name: String,
      node: RaftNode,
      current: Ref[Option[Active]],
      setup: UIO[Option[Setup]],
      tools: Tools,
      batchSize: Int,
      batchWait: Duration,
      lease: Duration,
      mayStart: UIO[Boolean],
      handingOver: Ref[Boolean],
      heldTerm: Ref[Option[Long]],
      lastStart: Ref[Option[StartKind]]
  ):
    def once: UIO[Unit] =
      for
        leading <- node.isLeaderReady
        wanted  <- setup
        active  <- current.get
        over    <- handingOver.get
        allowed <- mayStart
        now     <- Clock.nanoTime
        lapsed  <- ZIO.foreach(active)(_.renewed.get).map(_.exists(t => now - t > fence(lease).toNanos))
        _       <- (leading, wanted, active) match
                     case (_, _, Some(_)) if lapsed =>
                       ZIO.logWarning(s"project $name: the majority has not confirmed this leader for " +
                         s"${fence(lease).toMillis} ms, engine stopped so no job runs on two nodes") *> stop(current)
                     // A handover in progress decides itself when the engine stops.
                     case (true, Some(s), None) if !over && allowed => start(s)
                     case (true, Some(s), Some(a)) if a.setup.queues != s.queues && !over =>
                       ZIO.logInfo(s"project $name: queues changed, applied without a restart") *>
                         a.engine.queues.reconfigure(s.queues) *>
                         current.set(Some(a.copy(setup = s)))
                     case (_, None, Some(_))     => stop(current)
                     case (false, _, Some(_))    =>
                       ZIO.logWarning(s"project $name: no longer the leader, engine stopped") *> stop(current)
                     case _                      => ZIO.unit
      yield ()

    private def start(setup: Setup): UIO[Unit] =
      val run =
        for
          // An empty batch through Raft: when it is applied here, so is everything before it.
          _      <- node.submit(Chunk.empty)
          term   <- node.term
          clean   = node.machine.releasedFor(term)
          // Wait out the lease of a leader that may still be running jobs on the other side,
          // unless the old leader provably released it (see the top of this file).
          _      <- if clean then ZIO.logInfo(s"project $name: elected; the last leader released its lease, starting now")
                    else ZIO.logInfo(s"project $name: elected; waiting ${lease.toMillis} ms for any old leader's lease") *>
                      ZIO.sleep(lease)
          still  <- node.isLeaderReady
          now    <- node.term
          _      <- ZIO.unless(still && now == term)(ZIO.fail(RuntimeException("lost the leadership while waiting")))
          _      <- node.submit(Chunk.empty)
          renewed <- Clock.nanoTime.flatMap(Ref.make(_))
          memory <- Ref.make(node.machine.current).map(InMemoryStore(_))
          scope  <- Scope.make
          work    = tools.work.child
          engine <- scope.extend[Any] {
                      for
                        writer <- BatchWriter.make(batchSize, batchWait)(node.submit)
                        lock   <- Semaphore.make(1)
                        store   = LogStore(memory, writer, lock)
                        engine <- Engine.make(setup).provideSomeEnvironment[Scope](
                                    _ ++ ZEnvironment[JobStore, Tools](
                                      store, tools.copy(work = work, project = name)))
                        _      <- renew(node, renewed, lease).forkScoped
                      yield engine
                    }.onError(cause => scope.close(Exit.failCause(cause)))
          at     <- Clock.nanoTime
          _      <- current.set(Some(Active(engine, setup, scope, renewed, work, at)))
          _      <- heldTerm.set(Some(term))
          _      <- lastStart.set(Some(if clean then StartKind.Released else StartKind.AfterLease))
          _      <- ZIO.logInfo(s"project $name: this node is the leader now (term $term), engine started")
        yield ()
      run.catchAllCause(cause => ZIO.logDebug(s"project $name: could not start the engine yet: ${cause.squash.getMessage}"))

  // Every lease / 5, commit an empty batch through the majority; when it is committed the
  // lease runs from the moment it was sent. A failed or slow renewal just leaves the time as
  // it was, and the check above stops the engine once it is too old.
  private def renew(node: RaftNode, renewed: Ref[Long], lease: Duration): UIO[Unit] =
    val once =
      for
        sent <- Clock.nanoTime
        ok   <- node.submit(Chunk.empty).timeout(fence(lease)).fold(_ => false, _.isDefined)
        _    <- ZIO.when(ok)(renewed.set(sent))
      yield ()
    (once *> ZIO.sleep(lease.dividedBy(5))).forever

  private def stop(current: Ref[Option[Active]]): UIO[Unit] =
    current.getAndSet(None).flatMap(ZIO.foreachDiscard(_)(_.scope.close(Exit.unit)))
