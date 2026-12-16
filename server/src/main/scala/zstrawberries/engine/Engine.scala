// Builds the whole engine from its parts, recovers old jobs, and starts the workers.
package zstrawberries.engine

import zio.*
import zstrawberries.store.JobStore
import zstrawberries.model.QueueConfig

/** What a z-strawberries server knows: its queues, its handlers and its hub topics. */
final case class Setup(queues: List[QueueConfig], handlers: List[JobHandler], topics: List[Topic])

final case class Engine(
    jobs: Jobs,
    queues: QueueManager,
    topics: Topics,
    races: Races,
    flows: Flows,
    recorder: Recorder,
    running: RunningJobs,
    store: JobStore,
    handlers: Handlers,
    backups: Backups,
    scripts: ScriptWorkers,
    batches: Batches
):
  def handlerNames: List[String] = handlers.names
  def jobsRetryable: List[zstrawberries.model.JobStatus] = Jobs.retryable

object Engine:
  def make(setup: Setup): ZIO[Scope & JobStore & Tools, Nothing, Engine] =
    for
      store       <- ZIO.service[JobStore]
      tools       <- ZIO.service[Tools]
      handlers     = Handlers(setup.handlers)
      scripts     <- ScriptWorkers.make(store, handlers, tools.scripts)
      recorder    <- Recorder.make(store)
      running     <- RunningJobs.make(tools.work)
      completions <- Completions.make
      jobsLater   <- Promise.make[Nothing, Jobs]
      runner       = Runner(store, recorder, running, completions, handlers, tools, jobsLater)
      queues      <- QueueManager.make(setup.queues, store, recorder, runner, running, completions, tools.work)
      scheduler   <- JobScheduler.make(store, recorder, queues)
      once        <- Semaphore.make(1)
      jobs         = Jobs(store, queues, scheduler, running, recorder, handlers, completions, once)
      _           <- jobsLater.succeed(jobs)
      batches     <- Batches.make(store, jobs, completions)
      _           <- ZIO.foreachDiscard(setup.queues)(q =>
                       ZIO.fromEither(RetryPolicy.check(q.retry, q.name, n => setup.queues.exists(_.name == n),
                         handlers.get(_).isDefined)).orDieWith(e => IllegalArgumentException(s"queue ${q.name}: $e")))
      flows        = Flows(jobs, queues, store, recorder, running, completions)
      races        = Races(jobs, queues, runner, running, store, recorder, tools.work)
      topics      <- Topics.make(setup.topics, store, jobs, queues, () => handlers.names.toSet)
      restoring   <- Semaphore.make(1)
      backups      = Backups(store, queues, scheduler, running, flows, recorder, topics, setup.queues,
                       () => handlers.names.toSet, restoring, scripts)
      _           <- queues.startWorkers
      _           <- Recovery.run(store, queues, scheduler, flows, recorder)
    yield Engine(jobs, queues, topics, races, flows, recorder, running, store, handlers, backups, scripts, batches)

  def layer(setup: Setup): ZLayer[JobStore & Tools, Nothing, Engine] = ZLayer.scoped(make(setup))
