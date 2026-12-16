// Gives projects back to their preferred node, gently. Every project prefers one node (by
// its name, see ClusterServer.preferredNode). After that node was down, its projects are led
// by the others; when it is back and ready, each leader hands such projects back with a
// graceful handover (LeaderEngine.handOver), which never interrupts a job:
//   - an idle project (no running job) moves at once, in about a second;
//   - a busy one waits for an idle moment; after `patience` it goes quiet for up to the
//     shutdown timeout so its running jobs can end, and moves if they did. If they did not,
//     it resumes and tries again after another `patience`.
// Every node does this for the projects it leads, one project at a time, at most one per
// `rebalanceEvery`. It moves a project only to a node that has been ready (GET /readyz) for
// `settle`, and only after leading it here for `settle`, so a node that flaps does not drag
// leaders back and forth. Nothing moves until every node runs 0.8.0 (cluster version 1).
//
// Before 0.8.0 the preferred node had a higher Raft priority and Ratis was supposed to hand
// leadership back by itself, abruptly (the old leader's running jobs were cut off). With
// Ratis 3.2.2 that hand-back did not happen in practice, so projects stayed on the nodes that
// took them over. Priorities are now equal and this is the only way leaders move back.
package zstrawberries.cluster

import zio.*
import zstrawberries.engine.Projects.builtInName

final class Rebalancer(settings: ClusterSettings, lastStep: Ref[Option[Long]], busySince: Ref[Map[String, Long]]):
  import Rebalancer.*

  /** One step, if it is time for one: at most one project moves. */
  def maybeStep(projects: ClusterProjects, peers: Ref[Map[String, NodeControl.PeerSeen]]): UIO[Unit] =
    ZIO.when(settings.rebalance && projects.cluster.registry.current.clusterVersion >= Protocol.leaseMarker) {
      for
        now  <- Clock.nanoTime
        last <- lastStep.get
        _    <- ZIO.when(last.forall(now - _ >= settings.rebalanceEvery.toNanos))(
                  lastStep.set(Some(now)) *> step(projects, peers, now))
      yield ()
    }.unit

  private def step(projects: ClusterProjects, peers: Ref[Map[String, NodeControl.PeerSeen]], now: Long): UIO[Unit] =
    val config = projects.cluster.config
    for
      seen  <- peers.get
      ready  = seen.collect { case (id, s) if s.readySince.exists(t => now - t >= settings.settle.toNanos) &&
                 s.last.exists(r => r.ready && r.version >= Protocol.leaseMarker) => id }.toSet
      all   <- projects.all
      led   <- ZIO.foreach(all.toList.filterNot(_._1 == builtInName)) { (name, m) =>
                 for
                   at      <- m.leader.startedAt
                   running <- m.leader.running
                   over    <- m.leader.isHandingOver
                 yield at.filter(_ => !over).map(t => Led(name, ClusterServer.preferredNode(config, name), running, now - t))
               }.map(_.flatten)
      busy  <- busySince.get
      pick   = choose(config.self.id, led, ready, busy, now, settings)
      _     <- busySince.update(_.filter((name, _) => led.exists(l => l.name == name && l.running > 0)))
      _     <- ZIO.foreachDiscard(pick)(move(projects, _, now))
    yield ()

  private def move(projects: ClusterProjects, pick: Pick, now: Long): UIO[Unit] =
    pick match
      case Pick.Wait(name) => busySince.update(m => if m.contains(name) then m else m + (name -> now))
      case Pick.Move(name, to, busy) =>
        projects.member(name).someOrElseZIO(ZIO.fail(())).flatMap { m =>
          val wait = if busy then settings.handoverWait else 2.seconds
          ZIO.logInfo(s"rebalance: project $name goes back to its preferred node $to" +
            (if busy then s" (waiting up to ${wait.toSeconds} s for its running jobs)" else "")) *>
            m.leader.handOver(List(to), wait, interrupt = false, marker = true).flatMap {
              case LeaderEngine.Handover.Busy(n) =>
                ZIO.logInfo(s"rebalance: project $name still runs $n job(s); it stays here for now") *>
                  Clock.nanoTime.flatMap(t => busySince.update(_ + (name -> t)))
              case _ => busySince.update(_ - name)
            }
        }.ignore

object Rebalancer:
  /** A project this node leads: its preferred node, its running jobs, how long it led it. */
  final case class Led(name: String, home: String, running: Int, ledForNanos: Long)

  enum Pick:
    case Move(name: String, to: String, busy: Boolean)
    case Wait(name: String) // its node is ready but it is busy: start counting its patience

  /** Which project to move now, if any. Idle projects first, then the one that has waited
    * longest for an idle moment, once it has waited `patience`. Pure, for the tests. */
  def choose(self: String, led: List[Led], ready: Set[String], busySince: Map[String, Long], now: Long,
      settings: ClusterSettings): Option[Pick] =
    val wanted = led.filter(l => l.home != self && ready(l.home) && l.ledForNanos >= settings.settle.toNanos)
    val idle   = wanted.filter(_.running == 0).sortBy(_.name)
    val busy   = wanted.filter(_.running > 0)
    idle.headOption.map(l => Pick.Move(l.name, l.home, busy = false)).orElse {
      val waited = busy.flatMap(l => busySince.get(l.name).map(l -> _)).sortBy(_._2)
      waited.find((_, since) => now - since >= settings.patience.toNanos).map((l, _) => Pick.Move(l.name, l.home, busy = true))
        .orElse(busy.find(l => !busySince.contains(l.name)).map(l => Pick.Wait(l.name)))
    }

  def make(settings: ClusterSettings): UIO[Rebalancer] =
    Ref.make(Option.empty[Long]).zipWith(Ref.make(Map.empty[String, Long]))(Rebalancer(settings, _, _))
