// Helpers for the AI tests: a job system over TestKit engines (no network), and a fake
// Claude that answers from a script and remembers every request.
package zstrawberries

import zio.*
import zio.http.*
import zio.json.ast.Json
import zstrawberries.ai.*
import zstrawberries.api.{ApiRoutes, BusyRoutes, LiveRoutes, ProjectRoutes, SystemMonitor}
import zstrawberries.api.ProjectRoutes.Answer
import zstrawberries.engine.*
import zstrawberries.model.*

object AiTestKit:
  /** ok succeeds, boom fails with card_declined, wait runs until stopped. */
  val setup = Setup(
    List(TestKit.queue("payments"), TestKit.queue("emails")),
    List(
      JobHandler("ok", _ => ZIO.unit),
      JobHandler("boom", ctx => ctx.fail("card_declined", "card 4242 was declined")),
      JobHandler("wait", _ => ZIO.never)
    ),
    Nil
  )

  /** Projects backed by these engines, answered by their real API routes. */
  def directory(engines: Map[String, Engine]): ProjectDirectory[Answer] =
    new ProjectDirectory[Answer]:
      def org: UIO[OrgInfo] =
        ZIO.foreach(engines.toList.sortBy(_._1)) { (name, e) =>
          e.queues.infos.map(qs =>
            ProjectInfo(name, name, 0L, name == "default", qs.map(_.config), 0, 0, 0))
        }.map(OrgInfo("test", "Test org", cluster = false, _))
      def project(name: String): IO[ApiError, ProjectInfo] =
        org.map(_.projects.find(_.name == name))
          .someOrFail(ApiError.NotFound(name))
      def add(req: NewProject): IO[ApiError, ProjectInfo] = ZIO.fail(ApiError.Conflict("no"))
      def change(name: String, c: ProjectChange): IO[ApiError, ProjectInfo] =
        ZIO.fail(ApiError.Conflict("no"))
      def remove(name: String): IO[ApiError, Ack] = ZIO.fail(ApiError.Conflict("no"))
      def find(name: String): UIO[Option[Answer]] =
        ZIO.succeed(engines.get(name).map(e => ProjectRoutes.answer(ApiRoutes.routes(e))))

  /** This server's own routes: system, quiet and busy. */
  def serverRoutes(work: WorkSwitch, engines: List[(String, Engine)] = Nil)
      : ZIO[Scope, Throwable, Routes[Any, Response]] =
    for
      dir <- ZIO.attempt(java.nio.file.Files.createTempDirectory("zs-ai"))
      monitor <- SystemMonitor.make(ZIO.succeed("single server"), dir.toString)
      busy = BusyRoutes.routes(BusyRoutes.Local("single", ZIO.succeed(engines), ZIO.succeed(Nil)))
    yield LiveRoutes.system(monitor) ++ LiveRoutes.quiet(work) ++ busy

  def system(engine: Engine, work: WorkSwitch = WorkSwitch()): ZIO[Scope, Throwable, JobSystem] =
    serverRoutes(work, List("default" -> engine))
      .map(JobSystem(directory(Map("default" -> engine)), _, None))

  def args(pairs: (String, Json)*): Json.Obj = Json.Obj(pairs*)

  /** A Claude that answers from a script: each step sees the request and gives the reply. */
  final class FakeClaude(
      script: Ref[List[ClaudeRequest => ClaudeReply]],
      val seen: Ref[Vector[ClaudeRequest]])
      extends Claude:
    def model = "fake-model"
    def send(request: ClaudeRequest): IO[ClaudeError, ClaudeReply] =
      seen.update(_ :+ request) *> script.modify {
        case step :: rest => (step(request), rest)
        case Nil          => (ClaudeReply(List(Block.Text("no more script")), "end_turn"), Nil)
      }

  def fake(steps: (ClaudeRequest => ClaudeReply)*): UIO[FakeClaude] =
    for
      script <- Ref.make(steps.toList)
      seen <- Ref.make(Vector.empty[ClaudeRequest])
    yield FakeClaude(script, seen)

  def toolUse(id: String, name: String, input: (String, Json)*): ClaudeReply =
    ClaudeReply(
      List(Block.Text(s"Looking at $name."), Block.ToolUse(id, name, Json.Obj(input*))),
      "tool_use")

  def text(answer: String, stop: String = "end_turn"): ClaudeReply =
    ClaudeReply(List(Block.Text(answer)), stop)

  /** A context store in memory. */
  def memoryContext: UIO[ContextStore] =
    Ref.make(Option.empty[AssistantContext]).map { ref =>
      new ContextStore:
        def get = ref.get
        def save(c: AssistantContext) = ref.set(Option.when(c.text.nonEmpty)(c))
    }

  /** Enqueues and waits until the job has the status. */
  def ran(
      engine: Engine,
      queue: String,
      handler: String,
      status: JobStatus,
      payload: (String, String)*): Task[Job] =
    TestKit.enqueue(engine, TestKit.request(queue, handler, payload*))
      .flatMap(j => TestKit.waitForStatus(engine, j.id, status))
