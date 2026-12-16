// The pieces of rolling updates that need no cluster: reading logs written by newer or older
// nodes, the lease release rule, the cluster version, the rebalancer's choice, the per-engine
// quiet switch and the health probes.
package zstrawberries

import zio.*
import zio.http.*
import zio.json.*
import zio.test.*
import zstrawberries.api.{HealthRoutes, Readiness}
import zstrawberries.cluster.*
import zstrawberries.cluster.JobStateMachine.Release
import zstrawberries.engine.Projects.{Saved, SavedProject}
import zstrawberries.engine.WorkSwitch
import zstrawberries.store.LogEntry

object RollingSpec extends ZIOSpecDefault:
  private val marker = LogEntry.LeaseReleased("n1", 3)
  private val deleted = LogEntry.JobDeleted("j1")

  def spec = suite("rolling updates")(
    suite("reading Raft logs")(
      test("a batch with a change this version does not know keeps the changes it knows") {
        val batch = s"""[${(deleted: LogEntry).toJson},{"QueuePaused":{"queue":"emails"}},${(deleted: LogEntry).toJson}]"""
        val (read, bad) = JobStateMachine.decode(batch)
        assertTrue(read == List(deleted, deleted), bad == 1)
      },
      test("a known batch is read in one go, and an empty batch is fine") {
        assertTrue(
          JobStateMachine.decode(List[LogEntry](deleted, marker).toJson) == (List(deleted, marker), 0),
          JobStateMachine.decode("[]") == (Nil, 0),
          JobStateMachine.decode("not json") == (Nil, 1)
        )
      },
      test("the project list of 0.7.0 (no cluster version) still reads, and changes apply") {
        val old   = """{"projects":[{"name":"shop","title":"Shop","createdAt":1,"queues":[]}]}"""
        val saved = old.fromJson[Saved]
        val up    = saved.map(RegistryMachine.applyTo(_, RegistryMachine.Change.SetClusterVersion(1)))
        val down  = up.map(RegistryMachine.applyTo(_, RegistryMachine.Change.SetClusterVersion(0)))
        assertTrue(
          saved.map(_.clusterVersion) == Right(0),
          saved.map(_.projects.map(_.name)) == Right(List("shop")),
          up.map(_.clusterVersion) == Right(1),
          down.map(_.clusterVersion) == Right(1) // never lowered
        )
      },
      test("an old node reading the new project list ignores the cluster version") {
        final case class OldSaved(projects: List[SavedProject]) derives JsonCodec
        val written = Saved(Nil, clusterVersion = 1).toJson
        assertTrue(written.fromJson[OldSaved] == Right(OldSaved(Nil)))
      },
      test("a node older than the cluster version refuses to run") {
        assertTrue(
          Protocol.tooOld(Protocol.version).isEmpty,
          Protocol.tooOld(0).isEmpty,
          Protocol.tooOld(Protocol.version + 1).isDefined
        )
      }
    ),
    suite("lease release marker")(
      test("the next leader may start at once only if nothing from another term came after the marker") {
        val afterMarker = Release.next(None, term = 3, index = 10, List(marker))
        val ownBatch    = Release.next(afterMarker, term = 4, index = 11, Nil)
        val otherTerm   = Release.next(ownBatch, term = 5, index = 12, Nil)
        assertTrue(
          afterMarker.exists(_.cleanFor(4)),
          ownBatch.exists(_.cleanFor(4)),
          !ownBatch.exists(_.cleanFor(5)), // a leader of term 4 committed in between: wait the lease
          !otherTerm.exists(_.cleanFor(5)),
          !otherTerm.exists(_.cleanFor(4)),
          Release.next(None, 3, 10, List(deleted)).isEmpty // no marker, nothing to skip
        )
      },
      test("a leader that failed to hand over may start again at once in its own term") {
        val afterMarker = Release.next(None, term = 3, index = 10, List(marker))
        val restart     = Release.next(afterMarker, term = 3, index = 11, Nil)
        assertTrue(restart.exists(_.cleanFor(3)), !restart.exists(_.cleanFor(4)))
      },
      test("a new marker starts over") {
        val mixed = Release.next(Release.next(Release.next(None, 3, 10, List(marker)), 4, 11, Nil), 5, 12, Nil)
        val fresh = Release.next(mixed, 5, 13, List(LogEntry.LeaseReleased("n2", 5)))
        assertTrue(!mixed.exists(_.cleanFor(6)), fresh.exists(_.cleanFor(6)))
      }
    ),
    suite("rebalancer")(
      test("idle projects move first, only to ready nodes, only after the project settled here") {
        val s   = ClusterSettings(settle = 2.seconds, patience = 10.seconds)
        val sec = 1000000000L
        val led = List(
          Rebalancer.Led("busy", "n2", running = 1, ledForNanos = 5 * sec),
          Rebalancer.Led("idle", "n2", running = 0, ledForNanos = 5 * sec),
          Rebalancer.Led("fresh", "n2", running = 0, ledForNanos = 1 * sec),
          Rebalancer.Led("mine", "n1", running = 0, ledForNanos = 5 * sec),
          Rebalancer.Led("down", "n3", running = 0, ledForNanos = 5 * sec)
        )
        val pick     = Rebalancer.choose("n1", led, Set("n2"), Map.empty, 100 * sec, s)
        val noIdle   = led.filterNot(_.name == "idle")
        val waitPick = Rebalancer.choose("n1", noIdle, Set("n2"), Map.empty, 100 * sec, s)
        val early    = Rebalancer.choose("n1", noIdle, Set("n2"), Map("busy" -> 95 * sec), 100 * sec, s)
        val patient  = Rebalancer.choose("n1", noIdle, Set("n2"), Map("busy" -> 80 * sec), 100 * sec, s)
        assertTrue(
          pick == Some(Rebalancer.Pick.Move("idle", "n2", busy = false)),
          waitPick == Some(Rebalancer.Pick.Wait("busy")),
          early.isEmpty,
          patient == Some(Rebalancer.Pick.Move("busy", "n2", busy = true)),
          Rebalancer.choose("n1", led, Set.empty, Map.empty, 100 * sec, s).isEmpty
        )
      }
    ),
    suite("quiet switches")(
      test("a project's own switch is quiet alone; its jobs count for the server too") {
        val server  = WorkSwitch()
        val project = server.child
        val other   = server.child
        for
          _          <- project.quiet
          projQuiet  <- project.isQuiet
          otherQuiet <- other.isQuiet
          _          <- ZIO.succeed(other.started())
          counts     <- server.running.zip(other.running).zip(project.running)
          _          <- server.quiet
          all        <- other.isQuiet
          _          <- ZIO.succeed(other.ended())
          left       <- server.running
        yield assertTrue(projQuiet, !otherQuiet, counts == (1, 1, 0), all, left == 0)
      }
    ),
    suite("health probes")(
      test("livez is always 200; readyz is 503 with its reason when not ready") {
        val ready    = Readiness("single", 1, ready = true, "ready")
        val stopping = Readiness("single", 1, ready = false, "stopping", stopping = true)
        for
          live  <- HealthRoutes.routes(ZIO.succeed(stopping)).runZIO(Request.get(URL.root / "livez"))
          ok    <- HealthRoutes.routes(ZIO.succeed(ready)).runZIO(Request.get(URL.root / "readyz"))
          not   <- HealthRoutes.routes(ZIO.succeed(stopping)).runZIO(Request.get(URL.root / "readyz"))
          body  <- not.body.asString
        yield assertTrue(
          live.status == Status.Ok,
          ok.status == Status.Ok,
          not.status == Status.ServiceUnavailable,
          body.fromJson[Readiness] == Right(stopping)
        )
      }
    )
  ) @@ TestKit.aspects
