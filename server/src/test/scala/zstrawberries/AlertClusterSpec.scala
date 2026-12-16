// Alerting in a 3-node cluster: only the project's leader runs the rules; when it goes
// away with an open incident and a message it could not deliver, the next leader delivers
// that message once and opens no second incident; the Resolved message comes once. Alert
// changes wait for every node to know them (cluster version 5).
package zstrawberries

import java.nio.file.{Files, Path}
import zio.*
import zio.http.Client
import zio.test.*
import zstrawberries.AlertTestKit.*
import zstrawberries.ClusterSpec.{TestNode, freePort, leaderOf, gateOpen, probe, controls,
  settings}
import zstrawberries.alerts.*
import zstrawberries.cluster.*
import zstrawberries.engine.*
import zstrawberries.model.*

object AlertClusterSpec extends ZIOSpecDefault:
  val setup = Setup(List(TestKit.queue("q")), List(JobHandler("noop", _ => ZIO.unit)), Nil)

  def start(config: ClusterConfig, dir: Path, version: Int = Protocol.version)
      : ZIO[Client, Throwable, (TestNode, Alerting)] =
    for
      client <- ZIO.service[Client]
      scope  <- Scope.make
      calls  <- Ref.make(Vector.empty[String])
      db     <- AppDb.make(s"alerts-${config.self.id}-${java.util.UUID.randomUUID}")
      a      <- Alerting.make(AlertTestKit.config, client)
      work    = WorkSwitch()
      tools   = Tools(FakeHttp(calls), db, "http://fake", work = work, started = a.attach)
      server <- scope.extend[Any](ClusterServer.make(config, dir.resolve(config.self.id).toString,
                  10000))
      _      <- a.useCluster(ZIO.none, () => server.registry.current.clusterVersion)
      ps     <- scope.extend[Any](ClusterProjects.make("acme", "Acme", server, setup, tools, 100,
                  5.millis, (_, _) => (_ => ZIO.succeed(zio.http.Response.ok)), settings))
      ctl    <- scope.extend[Any](NodeControl.make(ps, probe, version))
      _      <- ZIO.succeed(controls.put(config.self.raftAddress, ctl))
      _      <- scope.addFinalizer(ZIO.succeed(controls.remove(config.self.raftAddress)))
      member <- ps.member("default").someOrFail(RuntimeException("no default project"))
    yield (TestNode(config.self.id, member.node, member.leader, scope, server, ps, work, ctl), a)

  def cluster(dir: Path, old: Set[String] = Set.empty)
      : ZIO[Client, Throwable, List[(TestNode, Alerting)]] =
    for
      ports   <- ZIO.foreach(List(1, 2, 3))(_ => freePort)
      members  = List("n1", "n2", "n3").zip(ports).map((id, p) => s"$id=127.0.0.1:$p:0")
                   .mkString(",")
      configs <- ZIO.foreach(List("n1", "n2", "n3"))(id =>
                   ZIO.fromEither(ClusterConfig.parse(id, members)).mapError(RuntimeException(_)))
      nodes   <- ZIO.foreach(configs)(c =>
                   start(c, dir, if old(c.self.id) then 0 else Protocol.version))
    yield nodes

  def pause(e: Engine, on: Boolean) =
    e.queues.pause("q", on).mapError(err => RuntimeException(err.message))

  def spec = suite("alerting in a cluster")(
    test("a failover delivers the stored message once and sends no duplicate") {
      for
        dir     <- ZIO.attempt(Files.createTempDirectory("zs-alerts-cluster"))
        fake    <- fakeHttp
        _       <- fake.codes.set(List.fill(100000)(503)) // the receiver is down at first
        all     <- cluster(dir)
        nodes    = all.map(_._1)
        _       <- gateOpen(nodes)
        first   <- leaderOf(nodes)
        (old, e1) = first
        _       <- save(e1.store,
                     AlertChange.ChannelSaved(webhook(fake)),
                     AlertChange.RuleSaved(AlertRule("p", "Paused", AlertKind.QueuePaused,
                       seconds = Some(1), resolveAfterMinutes = 0)))
        _       <- pause(e1, on = true)
        _       <- fake.waitFor(2)                     // the leader tries and fails
        held    <- ZIO.succeed(old.raft.machine.current.alerts.open)
        // Only the leader ran the rules: every node has the one incident in its copy.
        copies  <- ZIO.foreach(nodes)(n => retrying(s"${n.id}: no incident")(
                     ZIO.succeed(Option.when(n.raft.machine.current.alerts.open.size == 1)(()))))
        _       <- old.scope.close(Exit.unit)          // the leader goes away
        tried   <- fake.seen.get.map(_.size)
        _       <- fake.codes.set(Nil)                 // the receiver is back
        others   = nodes.filterNot(_ == old)
        next    <- leaderOf(others)
        (_, e2)  = next
        _       <- incidents(e2.store)(_.forall(_.pending.isEmpty))
        _       <- ZIO.sleep(1.second)                 // rounds on the new leader: nothing new
        mid     <- fake.seen.get.map(_.drop(tried))
        _       <- pause(e2, on = false)
        done    <- incidents(e2.store)(is => is.forall(i => !i.open && i.pending.isEmpty))
        _       <- ZIO.sleep(500.millis)
        sent    <- fake.seen.get.map(_.drop(tried))
        _       <- ZIO.foreachDiscard(others)(_.scope.close(Exit.unit))
      yield assertTrue(
        held.size == 1, held.head.pending.nonEmpty, copies.size == 3,
        mid.size == 1, mid.head.headers("x-zs-delivery") == s"${held.head.id}:1",
        mid.head.body.contains("incident.opened"),
        sent.size == 2, sent(1).body.contains("incident.resolved"),
        done.size == 1, done.head.id == held.head.id
      )
    },
    test("until every node knows alerts (cluster version 5), changing them answers 409") {
      for
        dir    <- ZIO.attempt(Files.createTempDirectory("zs-alerts-gate"))
        all    <- cluster(dir, old = Set("n3"))
        nodes   = all.map(_._1)
        found  <- leaderOf(nodes)
        (n, e)  = found
        a       = all.find(_._1 == n).get._2
        routes  = AlertRoutes.routes(e, a)
        _      <- ZIO.sleep(2.seconds)
        res    <- AlertEngineSpec.call(routes, zio.http.Method.POST, "/alerts/rules",
                    zio.json.EncoderOps(AlertRule("", "x", AlertKind.JobFailed)).toJson)
        _      <- ZIO.foreachDiscard(nodes)(_.scope.close(Exit.unit))
      yield assertTrue(res._1 == 409, res._2.contains("upgraded"))
    }
  ).provideSome[Scope](Client.default) @@ TestKit.aspects @@ TestAspect.sequential @@
    TestAspect.timeout(180.seconds)

  def retrying[A](what: String)(get: Task[Option[A]]): Task[A] = ClusterSpec.retrying(what)(get)
