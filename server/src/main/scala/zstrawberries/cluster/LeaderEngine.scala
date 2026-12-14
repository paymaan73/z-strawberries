// Runs the engine on the leader only. Every node watches its own Raft role:
//   becomes leader -> wait until it has applied the whole log, then start an engine on a copy
//                     of the replicated state; recovery re-enqueues jobs that were running
//   stops leading  -> stop that engine (workers interrupted, nothing more is written)
// In between, the API on this node is forwarded to the leader (see ClusterRoutes).
package zstrawberries.cluster

import zio.*
import zstrawberries.engine.*
import zstrawberries.store.*

final class LeaderEngine(current: Ref[Option[LeaderEngine.Active]]):
  /** The engine, if this node is the leader right now. */
  def engine: UIO[Option[Engine]] = current.get.map(_.map(_.engine))

object LeaderEngine:
  final case class Active(engine: Engine, scope: Scope.Closeable)

  def make(
      node: RaftNode,
      setup: Setup,
      tools: Tools,
      batchSize: Int,
      batchWait: Duration
  ): URIO[Scope, LeaderEngine] =
    for
      current <- Ref.make(Option.empty[Active])
      _       <- ZIO.addFinalizer(stop(current))
      _       <- check(node, current, setup, tools, batchSize, batchWait)
                   .repeat(Schedule.spaced(250.millis))
                   .forkScoped
    yield LeaderEngine(current)

  private def check(
      node: RaftNode,
      current: Ref[Option[Active]],
      setup: Setup,
      tools: Tools,
      batchSize: Int,
      batchWait: Duration
  ): UIO[Unit] =
    for
      leading <- node.isLeaderReady
      active  <- current.get
      _       <- (leading, active) match
                   case (true, None)     => start(node, current, setup, tools, batchSize, batchWait)
                   case (false, Some(_)) => ZIO.logWarning("no longer the leader: engine stopped") *> stop(current)
                   case _                => ZIO.unit
    yield ()

  private def start(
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
        _      <- current.set(Some(Active(engine, scope)))
        status <- node.status
        _      <- ZIO.logInfo(s"this node is the leader now (term ${status.term}): engine started")
      yield ()
    run.catchAllCause(cause => ZIO.logDebug(s"could not start the engine yet: ${cause.squash.getMessage}"))

  private def stop(current: Ref[Option[Active]]): UIO[Unit] =
    current.getAndSet(None).flatMap(ZIO.foreachDiscard(_)(_.scope.close(Exit.unit)))
