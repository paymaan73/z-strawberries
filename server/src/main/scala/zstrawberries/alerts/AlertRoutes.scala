// The alert API of one project, answered by the engine that runs it (in a cluster: the
// project's leader; other nodes forward the call there). Changes go to the project's log.
package zstrawberries.alerts

import zio.*
import zio.http.*
import zstrawberries.engine.{Engine, Time}
import zstrawberries.model.*
import zstrawberries.model.ApiError.*

object AlertRoutes:
  def routes(engine: Engine, alerting: Alerting): Routes[Any, Response] =
    val store = engine.store
    val E = AlertEndpoints
    // Older cluster nodes would skip the new log entries: refuse until every node knows them.
    val gate: IO[ApiError, Unit] =
      ZIO.unlessZIO(alerting.mayWrite)(ZIO.fail(Conflict("the cluster is being upgraded: " +
        s"alerts can be changed once every node runs a build with cluster version " +
        s"${zstrawberries.cluster.Protocol.alerts} or newer"))).unit
    def save(change: AlertChange): IO[ApiError, Unit] =
      store.saveAlert(change).mapError(e => Conflict(s"the change was not stored: ${e.getMessage}"))
    def queues = engine.queues.infos.map(_.map(_.config.name).toSet)

    def saveRule(r: AlertRule): IO[ApiError, AlertRule] =
      val circuits = zstrawberries.cluster.Protocol.circuits
      for
        _     <- gate
        // A new alert kind is a new value in the log: only once every node knows it.
        _     <- ZIO.when(r.kind == AlertKind.CircuitOpen)(
                   ZIO.unlessZIO(alerting.reached(circuits))(ZIO.fail(Conflict(
                     "the cluster is being upgraded: CircuitOpen rules can be saved once every " +
                       s"node runs a build with cluster version $circuits or newer"))))
        _     <- ZIO.when(r.kind == AlertKind.SchemaDrift && !engine.schemas.mayWrite)(
                   ZIO.fail(Conflict("the cluster is being upgraded: SchemaDrift rules work " +
                     "once every node runs a build with cluster version " +
                     s"${zstrawberries.cluster.Protocol.schemas} or newer")))
        state <- store.alerts
        names <- queues
        ok    <- ZIO.fromEither(Validate.rule(r, names, state.channels.keySet))
                   .mapError(BadRequest(_))
        id     = if ok.id.trim.isEmpty then java.util.UUID.randomUUID.toString.take(8)
                 else ok.id.trim
        out    = ok.copy(id = id)
        _     <- save(AlertChange.RuleSaved(out))
        _     <- ZIO.logInfo(s"alerts of project ${engine.project}: rule ${out.name} ($id) saved")
      yield out

    Routes(
      E.overview.implement(_ =>
        for
          state   <- store.alerts
          cluster <- alerting.isCluster
        yield AlertOverview(state.rules.values.toList.sortBy(r => (r.name, r.id)),
          state.channels.values.toList.sortBy(_.name).map(Secrets.masked), state.sorted.take(100),
          alerting.config.smtp.isDefined, alerting.config.slackInteractive, cluster)),
      E.incidents.implement { (open, limit) =>
        val n = limit.getOrElse(100)
        if n < 1 then ZIO.fail(BadRequest("limit must be at least 1"))
        else store.alerts.map(_.sorted.filter(i => !open.contains(true) || i.open).take(n))
      },
      E.incident.implement(id =>
        store.alerts.flatMap(s => ZIO.fromOption(s.incidents.get(id))
          .orElseFail(NotFound(s"no incident '$id'")))),
      E.ack.implement { (id, req) =>
        val by = req.by.map(_.trim).filter(_.nonEmpty).getOrElse("someone").take(100)
        gate *> alerting.runner(engine.project).flatMap {
          case Some(runner) => runner.ack(id, by)
          case None         => ProjectAlerts.ack(store, id, by)
        }.tap(_ => ZIO.logInfo(s"alerts of project ${engine.project}: incident ${id.take(8)} " +
          s"acknowledged by $by"))
      },
      E.createRule.implement(saveRule),
      E.updateRule.implement((id, r) =>
        store.alerts.flatMap(s => ZIO.when(!s.rules.contains(id))(
          ZIO.fail(NotFound(s"no rule '$id'")))) *> saveRule(r.copy(id = id))),
      E.deleteRule.implement(id =>
        for
          _     <- gate
          state <- store.alerts
          _     <- ZIO.when(!state.rules.contains(id))(ZIO.fail(NotFound(s"no rule '$id'")))
          _     <- save(AlertChange.RuleDeleted(id))
        yield Ack(s"rule $id removed")),
      E.saveChannel.implement { (name, c) =>
        for
          _     <- gate
          state <- store.alerts
          merged = Secrets.merge(c.copy(name = name), state.channels.get(name.trim))
          ok    <- ZIO.fromEither(Validate.channel(merged)).mapError(BadRequest(_))
          _     <- save(AlertChange.ChannelSaved(ok))
          _     <- ZIO.logInfo(s"alerts of project ${engine.project}: channel ${ok.name} " +
                     s"(${ok.kind}) saved")
        yield Secrets.masked(ok)
      },
      E.deleteChannel.implement(name =>
        for
          _     <- gate
          state <- store.alerts
          _     <- ZIO.when(!state.channels.contains(name))(
                     ZIO.fail(NotFound(s"no channel '$name'")))
          users  = state.rules.values.filter(_.channels.contains(name)).map(_.name).toList.sorted
          _     <- ZIO.when(users.nonEmpty)(ZIO.fail(Conflict(
                     s"rules ${users.mkString(", ")} send to $name; change them first")))
          _     <- save(AlertChange.ChannelDeleted(name))
        yield Ack(s"channel $name removed")),
      E.testChannel.implement(name =>
        for
          state <- store.alerts
          c     <- ZIO.fromOption(state.channels.get(name))
                     .orElseFail(NotFound(s"no channel '$name'"))
          now   <- Time.now
          out    = Messages.test(engine.project, name, alerting.config.publicUrl, now)
          sent  <- alerting.senders.send(c, out, interactive = false).either
        yield sent match
          case Right(_) => AlertTestResult(ok = true, s"sent to $name")
          case Left(e)  => AlertTestResult(ok = false, e.message))
    )
