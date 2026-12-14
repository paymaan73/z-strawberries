// Runs one project's engine on that project's leader only. Every node watches its own role
// in the project's Raft group:
//   becomes leader -> wait until it has applied the whole log, then start an engine on a copy
//                     of the replicated state; recovery re-enqueues jobs that were running
//   stops leading  -> stop that engine (workers interrupted, nothing more is written)
//   queues changed -> stop the engine and start it again with the new queues
//   project gone   -> stop
// In between, the project's API on this node is forwarded to its leader (see ClusterRoutes).
package zstrawberries.cluster

import zio.*
import zstrawberries.engine.*
import zstrawberries.store.*

final class LeaderEngine(current: Ref[Option[LeaderEngine.Active]]):
  /** The engine, if this node is the project's leader right now. */
  def engine: UIO[Option[Engine]] = current.get.map(_.map(_.engine))

object LeaderEngine:
  final case class Active(engine: Engine, setup: Setup, scope: Scope.Closeable)

  /** `setup` is read on every check: None means the project is gone. */
  def make(
      name: String,
      node: RaftNode,
      setup: UIO[Option[Setup]],
      tools: Tools,
      batchSize: Int,
      batchWait: Duration
  ): URIO[Scope, LeaderEngine] =
    for
      current <- Ref.make(Option.empty[Active])
      _       <- ZIO.addFinalizer(stop(current))
      _       <- check(name, node, current, setup, tools, batchSize, batchWait)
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
      batchWait: Duration
  ): UIO[Unit] =
    for
      leading <- node.isLeaderReady
      wanted  <- setup
      active  <- current.get
      _       <- (leading, wanted, active) match
                   case (true, Some(s), None) => start(name, node, current, s, tools, batchSize, batchWait)
                   case (true, Some(s), Some(a)) if a.setup.queues != s.queues =>
                     ZIO.logInfo(s"project $name: queues changed, engine restarted") *> stop(current) *>
                       start(name, node, current, s, tools, batchSize, batchWait)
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
      batchWait: Duration
  ): UIO[Unit] =
    val run =
      for
        // An empty batch through Raft: when it is applied here, so is everything before it.
        _      <- node.submit(Chunk.empty)
        memory <- Ref.make(node.machine.current).map(InMemoryStore(_))
        scope  <- Scope.make
        engine <- scope.extend[Any] {
                    for
                      writer <- BatchWriter.make(batchSize, batchWait)(node.submit)
                      lock   <- Semaphore.make(1)
                      store   = LogStore(memory, writer, lock)
                      engine <- Engine.make(setup).provideSomeEnvironment[Scope](
                                  _ ++ ZEnvironment[JobStore, Tools](store, tools))
                    yield engine
                  }.onError(cause => scope.close(Exit.failCause(cause)))
        _      <- current.set(Some(Active(engine, setup, scope)))
        status <- node.status
        _      <- ZIO.logInfo(s"project $name: this node is the leader now (term ${status.term}), engine started")
      yield ()
    run.catchAllCause(cause => ZIO.logDebug(s"project $name: could not start the engine yet: ${cause.squash.getMessage}"))

  private def stop(current: Ref[Option[Active]]): UIO[Unit] =
    current.getAndSet(None).flatMap(ZIO.foreachDiscard(_)(_.scope.close(Exit.unit)))
