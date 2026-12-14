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
    handlerNames: List[String]
)

object Engine:
  def make(setup: Setup): ZIO[Scope & JobStore & Tools, Nothing, Engine] =
    for
      store       <- ZIO.service[JobStore]
      tools       <- ZIO.service[Tools]
      handlers     = Handlers(setup.handlers)
      recorder    <- Recorder.make(store)
      running     <- RunningJobs.make
      completions <- Completions.make
      runner       = Runner(store, recorder, running, completions, handlers, tools)
      queues      <- QueueManager.make(setup.queues, store, recorder, runner, running)
      scheduler   <- JobScheduler.make(store, recorder, queues)
      jobs         = Jobs(store, queues, scheduler, running, recorder, handlers)
      flows        = Flows(jobs, queues, store, recorder, running, completions)
      races        = Races(jobs, queues, runner, running, store, recorder)
      topics      <- Topics.make(setup.topics, store, jobs, queues, handlers.names.toSet)
      _           <- queues.startWorkers
      _           <- Recovery.run(store, queues, scheduler, flows, recorder)
    yield Engine(jobs, queues, topics, races, flows, recorder, running, store, handlers.names)

  def layer(setup: Setup): ZLayer[JobStore & Tools, Nothing, Engine] = ZLayer.scoped(make(setup))
