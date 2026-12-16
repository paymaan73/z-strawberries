// Runs one project's engine on that project's leader only. Every node watches its own role
// in the project's Raft group:
//   becomes leader -> wait until it has applied the whole log, then start an engine on a copy
//                     of the replicated state; recovery re-enqueues jobs that were running
//   stops leading  -> stop that engine (workers interrupted, nothing more is written)
//   queues changed -> stop the engine and start it again with the new queues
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
package zstrawberries.cluster

import zio.*
import zstrawberries.engine.*
import zstrawberries.store.*

final class LeaderEngine(current: Ref[Option[LeaderEngine.Active]]):
  /** The engine, if this node is the project's leader right now. */
  def engine: UIO[Option[Engine]] = current.get.map(_.map(_.engine))

object LeaderEngine:
  final case class Active(engine: Engine, setup: Setup, scope: Scope.Closeable, renewed: Ref[Long])

  /** How long a leader's right to run jobs lasts without a renewal through the majority. */
  val defaultLease: Duration = 5.seconds

  // The leader stops running jobs when its last good renewal is older than this.
  private def fence(lease: Duration): Duration = lease.multipliedBy(3).dividedBy(5)

  /** `setup` is read on every check: None means the project is gone. */
  def make(
      name: String,
      node: RaftNode,
      setup: UIO[Option[Setup]],
      tools: Tools,
      batchSize: Int,
      batchWait: Duration,
      lease: Duration = defaultLease
  ): URIO[Scope, LeaderEngine] =
    for
      current <- Ref.make(Option.empty[Active])
      _       <- ZIO.addFinalizer(stop(current))
      _       <- check(name, node, current, setup, tools, batchSize, batchWait, lease)
                   .repeat(Schedule.spaced(250.millis))
                   .forkScoped
    yield LeaderEngine(current)

  private def check(
      name: String,
      node: RaftNode,
      current: Ref[Option[Active]],
      setup: UIO[Option[Setup]],
      tools: Tools,
      batchSize: Int,
      batchWait: Duration,
      lease: Duration
  ): UIO[Unit] =
    for
      leading <- node.isLeaderReady
      wanted  <- setup
      active  <- current.get
      now     <- Clock.nanoTime
      lapsed  <- ZIO.foreach(active)(_.renewed.get).map(_.exists(t => now - t > fence(lease).toNanos))
      _       <- (leading, wanted, active) match
                   case (_, _, Some(_)) if lapsed =>
                     ZIO.logWarning(s"project $name: the majority has not confirmed this leader for " +
                       s"${fence(lease).toMillis} ms, engine stopped so no job runs on two nodes") *> stop(current)
                   case (true, Some(s), None) => start(name, node, current, s, tools, batchSize, batchWait, lease)
                   case (true, Some(s), Some(a)) if a.setup.queues != s.queues =>
                     ZIO.logInfo(s"project $name: queues changed, engine restarted") *> stop(current) *>
                       start(name, node, current, s, tools, batchSize, batchWait, lease)
                   case (_, None, Some(_))     => stop(current)
                   case (false, _, Some(_))    =>
                     ZIO.logWarning(s"project $name: no longer the leader, engine stopped") *> stop(current)
                   case _                      => ZIO.unit
    yield ()

  private def start(
      name: String,
      node: RaftNode,
      current: Ref[Option[Active]],
      setup: Setup,
      tools: Tools,
      batchSize: Int,
      batchWait: Duration,
      lease: Duration
  ): UIO[Unit] =
    val run =
      for
        // An empty batch through Raft: when it is applied here, so is everything before it.
        _      <- node.submit(Chunk.empty)
        // Wait out the lease of a leader that may still be running jobs on the other side.
        _      <- ZIO.logInfo(s"project $name: elected; waiting ${lease.toMillis} ms for any old leader's lease")
        _      <- ZIO.sleep(lease)
        still  <- node.isLeaderReady
        _      <- ZIO.unless(still)(ZIO.fail(RuntimeException("lost the leadership while waiting")))
        _      <- node.submit(Chunk.empty)
        renewed <- Clock.nanoTime.flatMap(Ref.make(_))
        memory <- Ref.make(node.machine.current).map(InMemoryStore(_))
        scope  <- Scope.make
        engine <- scope.extend[Any] {
                    for
                      writer <- BatchWriter.make(batchSize, batchWait)(node.submit)
                      lock   <- Semaphore.make(1)
                      store   = LogStore(memory, writer, lock)
                      engine <- Engine.make(setup).provideSomeEnvironment[Scope](
                                  _ ++ ZEnvironment[JobStore, Tools](store, tools))
                      _      <- renew(node, renewed, lease).forkScoped
                    yield engine
                  }.onError(cause => scope.close(Exit.failCause(cause)))
        _      <- current.set(Some(Active(engine, setup, scope, renewed)))
        status <- node.status
        _      <- ZIO.logInfo(s"project $name: this node is the leader now (term ${status.term}), engine started")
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
