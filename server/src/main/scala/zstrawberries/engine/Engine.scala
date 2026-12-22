// Builds the whole engine from its parts, recovers old jobs, and starts the workers.
package zstrawberries.engine

import zio.*
import zstrawberries.store.JobStore
import zstrawberries.model.QueueConfig

/** What a z-strawberries server knows: its queues, its handlers and its hub topics. */
final case class Setup(queues: List[QueueConfig], handlers: List[JobHandler], topics: List[Topic])

final case class Engine(
    project: String, // the project's name, and the node that runs this engine
    node: String,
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
    batches: Batches,
    circuits: Circuits,
    rehearsals: Rehearsals, // replays of finished jobs (docs/replay.md)
    schemas: zstrawberries.schemas.PayloadSchemas,
    errors: ErrorGroups,    // failed attempts by error group (docs/errors.md)
    webhooks: WebhookKeys,  // webhook signing secrets (docs/rails.md)
    leases: Leases          // jobs of external queues, leased by pull workers (docs/workers.md)
):
  def handlerNames: List[String] = handlers.names
  def jobsRetryable: List[zstrawberries.model.JobStatus] = Jobs.retryable

object Engine:
  /** How often the saturation of every queue is sampled (gauges and hints). */
  val sampleEvery: Duration = 5.seconds

  def make(setup: Setup): ZIO[Scope & JobStore & Tools, Nothing, Engine] =
    for
      store       <- ZIO.service[JobStore]
      tools       <- ZIO.service[Tools]
      handlers     = Handlers(setup.handlers)
      scripts     <- ScriptWorkers.make(store, handlers, tools.scripts)
      running     <- RunningJobs.make(tools.work)
      recorder    <- Recorder.make(store, running.touch)
      completions <- Completions.make
      jobsLater   <- Promise.make[Nothing, Jobs]
      schemas     <- zstrawberries.schemas.PayloadSchemas.make(tools.project, store,
                       handlers.get(_).isDefined, tools.clusterVersion, tools.schemas)
      circuits    <- Circuits.make(store, recorder, tools.labels, tools.clusterVersion)
      errors       = ErrorGroups(store, tools.project, tools.clusterVersion)
      webhooks     = WebhookKeys(store, tools.project, tools.clusterVersion, tools.webhookSecret)
      leases      <- Leases.make(store, recorder, running, handlers, tools.labels)
      runner       = Runner(store, recorder, running, completions, handlers, tools, jobsLater,
                       circuits, errors)
      queues      <- QueueManager.make(setup.queues, store, recorder, runner, running, completions,
                       tools.work, tools.labels, tools.clusterVersion, circuits, leases)
      _           <- circuits.attach(queues.push)
      uniques     <- UniqueKeys.make(store)
      scheduler   <- JobScheduler.make(store, recorder, queues, uniques)
      once        <- Semaphore.make(1)
      jobs         = Jobs(store, queues, scheduler, running, recorder, handlers, completions, once,
                       tools.clusterVersion, uniques, tools.telemetry, tools.project, schemas)
      _           <- jobsLater.succeed(jobs)
      batches     <- Batches.make(store, jobs, completions)
      rehearsals  <- Rehearsals.make(store, handlers, queues, jobs, tools)
      _           <- ZIO.foreachDiscard(setup.queues)(q =>
                       ZIO.fromEither(RetryPolicy.check(q.retry, q.name, n => setup.queues.exists(_.name == n),
                         handlers.get(_).isDefined, n => setup.queues.exists(c => c.name == n && c.external))).orDieWith(e => IllegalArgumentException(s"queue ${q.name}: $e")))
      flows        = Flows(jobs, queues, store, recorder, running, completions)
      races        = Races(jobs, queues, runner, running, store, recorder, tools.work)
      topics      <- Topics.make(setup.topics, store, jobs, queues, () => handlers.names.toSet)
      restoring   <- Semaphore.make(1)
      backups      = Backups(store, queues, scheduler, running, flows, recorder, topics,
                       () => queues.configs, () => handlers.names.toSet, restoring, scripts)
      _           <- queues.startWorkers
      _           <- Recovery.run(store, queues, scheduler, flows, recorder)
      // Gauges go to 0 when the engine stops (added before the sampler, so it stops first).
      _           <- ZIO.addFinalizer(queues.zeroGauges *> circuits.zeroGauges *>
                       leases.zeroGauges *> JobMetrics.leading(tools.labels, on = false))
      _           <- JobMetrics.leading(tools.labels, on = true)
      _           <- (queues.sample *> circuits.gauges *> leases.gauges)
                       .repeat(Schedule.spaced(sampleEvery)).forkScoped
      _           <- circuits.tick.repeat(Schedule.spaced(Circuits.tickEvery)).forkScoped
      _           <- StuckWatch.check(queues, running, recorder, tools)
                       .repeat(Schedule.spaced(StuckWatch.every)).forkScoped
      _           <- schemas.run
      engine       = Engine(tools.project, tools.node, jobs, queues, topics, races, flows, recorder,
                       running, store, handlers, backups, scripts, batches, circuits, rehearsals,
                       schemas, errors, webhooks, leases)
      _           <- tools.started(engine)
    yield engine

  def layer(setup: Setup): ZLayer[JobStore & Tools, Nothing, Engine] = ZLayer.scoped(make(setup))
