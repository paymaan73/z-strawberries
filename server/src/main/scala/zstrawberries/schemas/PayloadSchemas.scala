// Learned payload schemas of one project (docs/schemas.md), next to its engine (so, in a
// cluster, on the project's leader only):
//   on enqueue: read the payload's shape, compare it with the handler's current schema,
//               record the drift, refuse it in mode Enforce, and learn from it;
//   every few seconds: promote and deprecate fields, and store a new version when the
//               learned fields changed (unless the schema is pinned);
//   the API:    views, history, pin, edit, import, export and settings.
// Versions, pins and settings go to the project's log, from cluster version 10 on (before
// that, learning and checking still work, but nothing is stored).
package zstrawberries.schemas

import zio.*
import zio.json.ast.Json
import zstrawberries.cluster.Protocol
import zstrawberries.engine.Time
import zstrawberries.model.*
import zstrawberries.model.ApiError.*
import zstrawberries.store.JobStore

/** The server's limits for learning (the same for every project). */
final case class SchemaConfig(
    every: Duration = 5.seconds,   // how often fields are promoted
    maxPerSecond: Int = 200,       // payloads learned from per handler and second (0: all)
    limits: Shape.Limits = Shape.Limits())

object SchemaConfig:
  def fromEnv(env: String => Option[String]): SchemaConfig =
    def int(name: String) = env(name).flatMap(_.trim.toIntOption)
    val d = SchemaConfig()
    SchemaConfig(
      every = int("ZSTRAWBERRIES_SCHEMA_EVERY_SECONDS").filter(_ > 0).fold(d.every)(_.seconds),
      maxPerSecond = int("ZSTRAWBERRIES_SCHEMA_MAX_PER_SECOND").filter(_ >= 0)
        .getOrElse(d.maxPerSecond),
      limits = Shape.Limits(
        maxDepth = int("ZSTRAWBERRIES_SCHEMA_MAX_DEPTH").filter(_ > 0).getOrElse(d.limits.maxDepth),
        maxPaths =
          int("ZSTRAWBERRIES_SCHEMA_MAX_PATHS").filter(_ > 0).getOrElse(d.limits.maxPaths)))

final class PayloadSchemas(
    project: String,
    store: JobStore,
    exists: String => Boolean, // is there a handler of this name
    clusterVersion: () => Int,
    config: SchemaConfig,
    learners: Ref[Map[String, Learner]],
    lock: Semaphore // one writer of schema state at a time
):
  /** Schema changes are written only once every cluster node knows them (Protocol). */
  def mayWrite: Boolean = clusterVersion() >= Protocol.schemas

  // ---- on enqueue ----

  /** Checks a payload against its handler's schema. `record`: count the check and learn
    * from the payload (false for a check before a bulk enqueue: each row is recorded when
    * it is enqueued). Fails with 422 in mode Enforce when a schema exists and is broken. */
  def admit(handler: String, payload: Map[String, String], record: Boolean = true)
      : IO[ApiError, Unit] =
    store.schemas.flatMap { state =>
      val s = state.settingsOf(handler)
      if s.mode == SchemaMode.Off then ZIO.unit
      else
        val shape    = Shape.of(payload, config.limits)
        val current  = state.current(handler)
        val problems = current.fold(List.empty[SchemaProblem])(Drift.check(shape, _))
        val refuse   = s.mode == SchemaMode.Enforce && problems.exists(Drift.blocking)
        val recorded =
          if !record then ZIO.unit
          else
            for
              now <- Time.now
              l   <- learner(handler, s)
              _   <- ZIO.succeed {
                       if current.isDefined then l.checked(now, problems, refuse)
                       if !refuse then l.observe(shape, now)
                     }
            yield ()
        recorded *> ZIO.when(refuse)(ZIO.fail(Invalid(
          Drift.refusal(handler, current.get, problems.filter(Drift.blocking)),
          problems.filter(Drift.blocking)))).unit
    }

  private def learner(handler: String, s: SchemaSettings): UIO[Learner] =
    Time.now.flatMap(now => learners.modify { all =>
      all.get(handler).filter(_.window == s.window) match
        case Some(l) => (l, all)
        case None =>
          val l = Learner(s.window, config.limits.maxPaths, now, config.maxPerSecond)
          (l, all.updated(handler, l))
    })

  // ---- learning ----

  /** Promotes and deprecates fields every `config.every`, until the engine stops. */
  def run: URIO[Scope, Unit] =
    (tick.catchAllCause(c => ZIO.logWarningCause(s"schemas of project $project", c)) *>
      ZIO.sleep(config.every)).forever.forkScoped.unit

  /** One round: a new version for every handler whose learned fields changed. */
  def tick: Task[Unit] =
    lock.withPermit {
      for
        state <- store.schemas
        all   <- learners.get
        now   <- Time.now
        _     <- ZIO.foreachDiscard(all.toList.sortBy(_._1)) { (handler, l) =>
                   val s = state.settingsOf(handler)
                   val current = state.current(handler)
                   val stats = l.stats
                   val next = Promotion.fields(stats, current.fold(Nil)(_.fields), s)
                   val changed = next.nonEmpty && !current.map(_.fields).contains(next)
                   ZIO.when(changed && mayWrite && s.mode != SchemaMode.Off &&
                       !state.isPinned(handler)) {
                     val v = PayloadSchema(handler, current.fold(1)(_.version + 1), next,
                       SchemaSource.Learned, now, payloads = stats.seq,
                       note = if current.isEmpty then s"learned from ${stats.seq} payloads"
                              else "")
                     store.saveSchema(SchemaChange.VersionSaved(v)) *>
                       ZIO.logInfo(s"schemas of project $project: $handler version ${v.version}: " +
                         Promotion.changes(current.fold(Nil)(_.fields), next).mkString("; "))
                   }
                 }
      yield ()
    }

  // ---- what the API shows ----

  def summaries: UIO[List[SchemaSummary]] =
    for
      state <- store.schemas
      all   <- learners.get
    yield (state.handlers ++ all.keySet).toList.sorted.map { h =>
      val l = all.get(h)
      val drift = l.toList.flatMap(_.driftEvents).filter(e => Drift.blocking(asProblem(e)))
      val recent = l.fold(Vector.empty[DriftCheck])(_.recentChecks.takeRight(200))
      SchemaSummary(h, state.settingsOf(h).mode, state.isPinned(h), state.current(h).map(_.version),
        state.current(h).fold(0)(_.fields.size), l.fold(0L)(_.stats.seq),
        recent.flatMap(_.problems).filter(_._1 != DriftKind.Unexpected).map(_._2).distinct.size,
        drift.map(_.lastAt).maxOption)
    }

  private def asProblem(e: DriftEvent) = SchemaProblem(e.kind, e.path)

  def view(handler: String): IO[ApiError, SchemaView] =
    for
      state <- known(handler)
      l     <- learners.get.map(_.get(handler))
    yield
      val s = state.settingsOf(handler)
      val current = state.current(handler)
      val stats = l.fold(LearnedStats(0, 0, Nil, 0, 0, 0))(_.stats)
      val inSchema =
        current.fold(Map.empty[String, SchemaField])(_.fields.map(f => f.path -> f).toMap)
      val seen = stats.paths.map { p =>
        val values = p.windowTypes.values.sum
        FieldView(p.path, Promotion.stage(stats, p, s, inSchema.get(p.path)), stats.presence(p),
          p.seen, p.types, if values == 0 then 0 else p.nulls.toDouble / values,
          Some(p.firstSeen), Some(p.lastSeen), inSchema.get(p.path))
      }
      val unseen = inSchema.values.filterNot(f => stats.paths.exists(_.path == f.path)).map(f =>
        FieldView(f.path, if f.deprecated then FieldStage.Deprecated else FieldStage.Learned, 0, 0,
          schema = Some(f)))
      val pinned = state.isPinned(handler)
      val enforcing = s.mode == SchemaMode.Enforce && current.isDefined
      val note =
        if s.mode == SchemaMode.Off then "Off: payloads of this handler are not learned or checked."
        else if !mayWrite then s"The cluster is being upgraded: schemas are stored once every " +
          s"node runs cluster version ${Protocol.schemas}."
        else if s.mode == SchemaMode.Enforce && current.isEmpty then "Enforce starts once a " +
          "schema is learned or pinned; until then payloads are only observed."
        else if pinned then "Pinned: the schema does not change by itself."
        else ""
      SchemaView(handler, s, state.settings.contains(handler), pinned, enforcing, current,
        (seen ++ unseen).sortBy(_.path), stats.seq, stats.inWindow, stats.sampledOut,
        stats.droppedPaths, l.fold(Nil)(_.driftEvents), state.versions.get(handler).fold(0)(_.size),
        note)

  def history(handler: String): IO[ApiError, List[SchemaVersionView]] =
    known(handler).map { state =>
      val all = state.versions.getOrElse(handler, Vector.empty).toList
      all.zip(Nil :: all.map(_.fields)).map((v, before) =>
        SchemaVersionView(v, Promotion.changes(before, v.fields))).reverse
    }

  def exported(handler: String, version: Option[Int]): IO[ApiError, Json] =
    known(handler).flatMap { state =>
      val all = state.versions.getOrElse(handler, Vector.empty)
      val pick = version.fold(all.lastOption)(n => all.find(_.version == n))
      ZIO.fromOption(pick).mapBoth(_ => NotFound(version.fold(
        s"$handler has no schema yet")(n => s"$handler has no schema version $n")),
        JsonSchemas.toJsonSchema)
    }

  /** Drift checks of every handler lately (for the SchemaDrift alert rules). */
  def recent: UIO[Map[String, Vector[DriftCheck]]] =
    learners.get.map(_.map((h, l) => h -> l.recentChecks).filter(_._2.nonEmpty))

  // ---- changes ----

  def pin(handler: String, req: SchemaPin): IO[ApiError, SchemaView] =
    change(handler) { state =>
      state.current(handler) match
        case Some(_) => save(SchemaChange.Pinned(handler, pinned = true, 0L))
        case None =>
          learners.get.map(_.get(handler)).flatMap { l =>
            val s = state.settingsOf(handler)
            val fields = l.fold(Nil)(x => Promotion.candidates(x.stats, s))
            if fields.isEmpty then ZIO.fail(Conflict(s"nothing to pin: no field of $handler is " +
              "seen often enough with one type yet; edit or import a schema instead"))
            else version(state, handler, fields, SchemaSource.Pinned, req.note)
          }
    }

  def unpin(handler: String): IO[ApiError, SchemaView] =
    change(handler)(state =>
      ZIO.when(state.isPinned(handler))(save(SchemaChange.Pinned(handler, pinned = false, 0L)))
        .unit)

  def edit(handler: String, req: SchemaEdit): IO[ApiError, SchemaView] =
    change(handler) { state =>
      ZIO.fromEither(JsonSchemas.check(req.fields)).mapError(BadRequest(_))
        .flatMap(fields => version(state, handler, fields, SchemaSource.Edited, req.note))
    }

  def imported(handler: String, doc: Json): IO[ApiError, SchemaView] =
    change(handler) { state =>
      ZIO.fromEither(JsonSchemas.fields(doc).flatMap(JsonSchemas.check)).mapError(BadRequest(_))
        .flatMap(fields => version(state, handler, fields, SchemaSource.Imported, "imported"))
    }

  def saveSettings(handler: String, s: SchemaSettings): IO[ApiError, SchemaSettings] =
    for
      _  <- ZIO.when(handler != SchemaState.project)(known(handler))
      ok <- ZIO.fromEither(PayloadSchemas.check(s)).mapError(BadRequest(_))
      _  <- lock.withPermit(gate *> save(SchemaChange.SettingsSaved(handler, ok)))
      _  <- ZIO.logInfo(
              s"schemas of project $project: settings of $handler saved (mode ${ok.mode})")
    yield ok

  def removeSettings(handler: String): IO[ApiError, SchemaSettings] =
    lock.withPermit(gate *> store.schemas.flatMap(state =>
      ZIO.when(state.settings.contains(handler))(save(SchemaChange.SettingsRemoved(handler)))
        *> store.schemas.map(_.settingsOf(handler))))

  // A pinned version: stored, and the schema pinned (so learning does not move it).
  private def version(state: SchemaState, handler: String, fields: List[SchemaField],
      source: SchemaSource, note: String): IO[ApiError, Unit] =
    for
      now <- Time.now
      n    = state.current(handler).fold(1)(_.version + 1)
      seen <- learners.get.map(_.get(handler).fold(0L)(_.stats.seq))
      _   <- save(SchemaChange.VersionSaved(PayloadSchema(handler, n, fields, source, now,
               note.trim.take(500), if source == SchemaSource.Pinned then seen else 0)))
      _   <- ZIO.when(!state.isPinned(handler))(save(SchemaChange.Pinned(handler, true, now)))
      _   <- ZIO.logInfo(s"schemas of project $project: $handler version $n ($source)")
    yield ()

  private def change(handler: String)(f: SchemaState => IO[ApiError, Unit])
      : IO[ApiError, SchemaView] =
    known(handler) *> lock.withPermit(gate *> store.schemas.flatMap(f)) *> view(handler)

  private def gate: IO[ApiError, Unit] =
    ZIO.when(!mayWrite)(ZIO.fail(Conflict("the cluster is being upgraded: schemas can be " +
      s"changed once every node runs a build with cluster version ${Protocol.schemas} or newer")))
      .unit

  private def save(c: SchemaChange): IO[ApiError, Unit] =
    (c match
      case SchemaChange.Pinned(h, on, 0L) => Time.now.map(SchemaChange.Pinned(h, on, _))
      case other                          => ZIO.succeed(other)
    ).flatMap(store.saveSchema(_).mapError(e => Conflict(s"the change was not stored: " +
      s"${e.getMessage}; retry")))

  private def known(handler: String): IO[ApiError, SchemaState] =
    store.schemas.flatMap(state =>
      if exists(handler) || state.handlers(handler) then ZIO.succeed(state)
      else ZIO.fail(NotFound(s"no handler named '$handler'")))

object PayloadSchemas:
  def make(project: String, store: JobStore, exists: String => Boolean,
      clusterVersion: () => Int, config: SchemaConfig): UIO[PayloadSchemas] =
    for
      learners <- Ref.make(Map.empty[String, Learner])
      lock     <- Semaphore.make(1)
    yield PayloadSchemas(project, store, exists, clusterVersion, config, learners, lock)

  /** Settings with values that make sense, or what is wrong. */
  def check(s: SchemaSettings): Either[String, SchemaSettings] =
    if !(s.minPresence > 0 && s.minPresence <= 1) then
      Left("minPresence must be above 0 and at most 1")
    else if !(s.requiredPresence >= s.minPresence && s.requiredPresence <= 1) then
      Left("requiredPresence must be from minPresence to 1")
    else if !(s.typeStability > 0.5 && s.typeStability <= 1) then
      Left("typeStability must be above 0.5 and at most 1")
    else if s.window < 10 || s.window > 100000 then Left("window must be 10 to 100000")
    else if s.minPayloads < 1 || s.minPayloads > s.window then
      Left("minPayloads must be 1 to window")
    else if s.deprecateAfter < 1 then Left("deprecateAfter must be at least 1")
    else Right(s)
