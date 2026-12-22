// z-strawberries tail against a real HTTP server on a free port: lines appended to a file are
// enqueued once, also across a restart and --from-start; CSV rows are named by the header;
// a rotated or truncated file is read again from its start.
package zstrawberries

import java.nio.file.{Files, Path, StandardOpenOption}
import zio.*
import zio.http.*
import zio.test.*
import zstrawberries.TestKit.*
import zstrawberries.api.ApiRoutes
import zstrawberries.cli.{Cli, Tail}
import zstrawberries.engine.*
import zstrawberries.model.*

object TailSpec extends ZIOSpecDefault:
  val setup = Setup(List(queue("q")), List(JobHandler("noop", _ => ZIO.unit)), Nil)

  def append(file: Path, text: String): Task[Unit] =
    ZIO.attemptBlocking(Files.writeString(file, text, StandardOpenOption.CREATE,
      StandardOpenOption.APPEND)).unit

  def jobs(engine: Engine): UIO[List[Job]] = engine.jobs.list(JobFilter(Some("q")), 10000, 0)

  def count(engine: Engine, n: Int): Task[List[Job]] =
    jobs(engine).filterOrFail(_.size == n)(RuntimeException(s"not $n jobs"))
      .retry(Schedule.spaced(50.millis) && Schedule.recurs(200))

  /** Runs the tail command in the background until the scope ends. */
  def tail(url: String, file: Path, more: String*): ZIO[Scope & Client, Nothing, Fiber[Nothing, Int]] =
    Cli.run(List("tail", file.toString, "--queue", "q", "--handler", "noop") ++ more, url).forkScoped

  def dir: ZIO[Scope, Throwable, Path] =
    ZIO.acquireRelease(ZIO.attempt(Files.createTempDirectory("zs-tail")))(d =>
      ZIO.attempt {
        val all = Files.walk(d)
        try all.sorted(java.util.Comparator.reverseOrder()).forEach(p => Files.deleteIfExists(p))
        finally all.close()
      }.ignore)

  def spec = suite("tail")(
    test("appended lines are enqueued once, across a restart and --from-start") {
      for
        engine <- TestKit.engine(setup)
        port   <- Server.install(ApiRoutes.routes(engine))
        url     = s"http://localhost:$port"
        d      <- dir
        file    = d.resolve("events.jsonl")
        _      <- append(file, "{\"n\":1}\n{\"n\":2}\n\n{\"n\":3}\n{\"n\":")
        one    <- tail(url, file)
        _      <- count(engine, 3)
        _      <- ZIO.sleep(300.millis) // the offset is saved right after the batch
        _      <- one.interrupt
        saved  <- ZIO.attempt(Files.readString(Tail.offsetFile(file)))
        _      <- append(file, "4}\n{\"n\":5}\nnot json\n")
        two    <- tail(url, file)
        _      <- count(engine, 5)
        _      <- ZIO.sleep(1500.millis)
        still  <- jobs(engine)
        _      <- two.interrupt
        three  <- tail(url, file, "--from-start")
        _      <- ZIO.sleep(2500.millis)
        after  <- jobs(engine)
        _      <- three.interrupt
      yield assertTrue(
        saved.contains("\"offset\":25"), still.size == 5, after.size == 5,
        still.map(_.payload("n")).sorted == List("1", "2", "3", "4", "5"),
        still.forall(_.idempotencyKey.exists(_.startsWith("tail:"))))
    },
    test("CSV rows are named by the header; rotation and truncation start over at 0") {
      for
        engine <- TestKit.engine(setup)
        port   <- Server.install(ApiRoutes.routes(engine))
        url     = s"http://localhost:$port"
        d      <- dir
        file    = d.resolve("users.csv")
        _      <- append(file, "id,name\n1,\"Doe, Jane\"\n2,b\n")
        run    <- tail(url, file)
        _      <- count(engine, 2)
        // Rotation: the file is moved away and a new one takes its name.
        _      <- ZIO.attemptBlocking(Files.move(file, d.resolve("users.csv.1")))
        _      <- append(file, "id,name\n3,ccccccc\n")
        _      <- count(engine, 3)
        // Truncation: the same file, shorter than the offset.
        _      <- ZIO.attemptBlocking(Files.writeString(file, "id,name\n4,d\n",
                    StandardOpenOption.TRUNCATE_EXISTING))
        _      <- count(engine, 4)
        _      <- append(file, "5,e\n")
        all    <- count(engine, 5)
        _      <- run.interrupt
      yield assertTrue(
        all.find(_.payload.get("id").contains("1")).exists(_.payload.get("name").contains("Doe, Jane")),
        all.map(_.payload("id")).sorted == List("1", "2", "3", "4", "5"),
        all.flatMap(_.idempotencyKey).distinct.size == 5)
    }
  ).provideSome[Scope](Client.default, Server.defaultWith(_.onAnyOpenPort)) @@ TestKit.aspects @@
    TestAspect.sequential
