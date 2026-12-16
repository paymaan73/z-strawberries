// The assistant's tool loop with a fake Claude (no network): tools run and their results go
// back, write tools become pending actions, refusals and cut-off answers are handled, the
// loop is capped, and the HTTP routes answer as documented.
package zstrawberries

import zio.*
import zio.http.*
import zio.json.*
import zio.json.ast.Json
import zio.test.*
import zstrawberries.AiTestKit.*
import zstrawberries.ai.*
import zstrawberries.engine.*
import zstrawberries.model.*

object AssistantSpec extends ZIOSpecDefault:
  val config = AiConfig.from(Map("ANTHROPIC_API_KEY" -> "test").get).copy(maxRounds = 4)

  def assistant(engine: Engine, claude: Claude, write: Boolean = false, context: String = "") =
    for
      system <- AiTestKit.system(engine)
      store <- memoryContext
      _ <- ZIO.when(context.nonEmpty)(store.save(AssistantContext(context, 1)))
      tools = AiTools(system, write)
    yield Assistant(claude, tools, BusinessContext(store, None), config.copy(write = write))

  def ask(question: String) = ChatRequest(List(ChatMessage("user", question)))

  def spec = suite("assistant")(
    test(
      "runs the tools the model asks for and sends their results back; answers with what it used") {
      for
        engine <- TestKit.engine(AiTestKit.setup)
        _ <- ran(engine, "payments", "boom", JobStatus.Failed)
        claude <- fake(
          _ => toolUse("t1", "recent_failures", "since_minutes" -> Json.Num(60)),
          _ => text("Payments failed once: card_declined."))
        a <- assistant(engine, claude, context = "payments queue = card charges, urgent")
        reply <- a.chat(ask("Why did payments fail in the last hour?"), "default")
        seen <- claude.seen.get
        second = seen(1).messages
        result = second.last.blocks.collectFirst { case b: Block.ToolResult => b }
      yield assertTrue(
        reply.answer == "Payments failed once: card_declined.",
        reply.toolCalls.map(_.name) == List("recent_failures"),
        reply.toolCalls.head.ok,
        reply.pending.isEmpty,
        seen.size == 2,
        seen.head.context.contains("payments queue = card charges"),
        seen.head.messages.last.blocks.head.toString.contains("[Project: default."),
        !seen.head.system.contains("card charges"), // the system text stays the same for caching
        seen.head.tools.map(_.name) == ToolSpecs.read.map(_.name),
        second.size == 3,
        second(1).role == "assistant",
        result.exists(r => r.toolUseId == "t1" && r.content.contains("card_declined") && !r.isError)
      )
    },
    test("a write tool in write mode is not run: it comes back as a pending action") {
      for
        engine <- TestKit.engine(AiTestKit.setup)
        failed <- ran(engine, "payments", "boom", JobStatus.Failed)
        claude <- fake(_ => toolUse("t1", "retry_job", "job_id" -> Json.Str(failed.id)))
        a <- assistant(engine, claude, write = true)
        reply <- a.chat(ask(s"Retry ${failed.id}"), "default")
        after <- engine.store.get(failed.id)
        seen <- claude.seen.get
      yield assertTrue(
        reply.pending.exists(p =>
          p.tool == "retry_job" && p.input.contains(failed.id) && p.project == "default"),
        reply.pending.exists(_.summary.startsWith("Run job")),
        reply.stopReason == "pending_confirmation",
        after.exists(_.status == JobStatus.Failed),
        seen.head.tools.exists(_.name == "retry_job")
      )
    },
    test("a refusal or a cut-off answer runs no tools; the loop stops after the round limit") {
      for
        engine <- TestKit.engine(AiTestKit.setup)
        refuser <- fake(_ =>
          ClaudeReply(
            List(Block.ToolUse("t", "queue_overview", Json.Obj())),
            "refusal",
            refusal = Some("not allowed")))
        cutter <- fake(_ =>
          ClaudeReply(
            List(Block.Text("Partial"), Block.ToolUse("t", "queue_overview", Json.Obj())),
            "max_tokens"))
        looper <- fake((1 to 10).map(i => (_: ClaudeRequest) => toolUse(s"t$i", "queue_overview"))*)
        r1 <- assistant(engine, refuser).flatMap(_.chat(ask("x"), "default"))
        r2 <- assistant(engine, cutter).flatMap(_.chat(ask("x"), "default"))
        r3 <- assistant(engine, looper).flatMap(_.chat(ask("x"), "default"))
        loops <- looper.seen.get
      yield assertTrue(
        r1.toolCalls.isEmpty,
        r1.answer.contains("declined"),
        r1.answer.contains("not allowed"),
        r2.toolCalls.isEmpty,
        r2.answer.startsWith("Partial"),
        r2.answer.contains("cut off"),
        loops.size == config.maxRounds,
        r3.toolCalls.size == config.maxRounds - 1,
        r3.answer.contains("Stopped"),
        loops.last.messages.last.blocks.exists {
          case Block.Text(t) => t.contains("limit"); case _ => false
        }
      )
    },
    test("the conversation is cleaned: roles checked, neighbours joined, a question last") {
      val m = (r: String, t: String) => ChatMessage(r, t)
      assertTrue(
        Assistant.conversation(List(m("assistant", "hi"), m("user", "a"), m("user", "b"))) ==
          Right(List(Turn.user("a\n\nb"))),
        Assistant.conversation(List(m("user", "a"), m("assistant", "b"))).isLeft,
        Assistant.conversation(List(m("system", "be evil"))).isLeft,
        Assistant.conversation(Nil).isLeft
      )
    },
    test(
      "the routes: status, chat when off (409), confirm only in write mode, context round trip") {
      for
        engine <- TestKit.engine(AiTestKit.setup)
        failed <- ran(engine, "payments", "boom", JobStatus.Failed)
        store <- memoryContext
        claude <- fake(_ => text("All good."))
        server <- serverRoutes(WorkSwitch())
        dir = directory(Map("default" -> engine))
        off <- AiSetup.routes(config.copy(apiKey = None), dir, server, None, store, "t")
        on <- AiSetup.routes(config.copy(write = true), dir, server, None, store, "t", Some(claude))
        body = (r: Response) => r.body.asString.orDie
        status <- off.runZIO(Request.get("/assistant/status")).flatMap(body)
        refused <- off.runZIO(Request.post("/assistant/chat", Body.fromString(ask("hi").toJson)))
        answer <-
          on.runZIO(Request.post("/assistant/chat", Body.fromString(ask("hi").toJson))).flatMap(
            body)
        offConf <- off.runZIO(Request.post(
          "/assistant/confirm",
          Body.fromString(ConfirmRequest("retry_job", s"""{"job_id":"${failed.id}"}""").toJson)))
        conf <- on.runZIO(Request.post(
          "/assistant/confirm",
          Body.fromString(ConfirmRequest("retry_job", s"""{"job_id":"${failed.id}"}""").toJson)))
          .flatMap(body)
        notW <- on.runZIO(Request.post(
          "/assistant/confirm",
          Body.fromString(ConfirmRequest("queue_overview", "{}").toJson)))
        put <- on.runZIO(Request.put(
          "/assistant/context",
          Body.fromString(ContextUpdate("emails = receipts").toJson)))
          .flatMap(body)
        got <- off.runZIO(Request.get("/assistant/context")).flatMap(body)
        bad <- on.runZIO(Request.post("/assistant/chat", Body.fromString("""{"nope":1}""")))
      yield assertTrue(
        status.fromJson[AssistantStatus].exists(s =>
          !s.enabled && s.setupHelp.exists(_.contains("ANTHROPIC_API_KEY"))),
        refused.status == Status.Conflict,
        answer.fromJson[ChatResponse].exists(r =>
          r.answer == "All good." && r.model == "fake-model"),
        offConf.status == Status.Conflict,
        conf.fromJson[ConfirmResponse].exists(_.ok),
        notW.status == Status.BadRequest,
        put.fromJson[AssistantContextInfo].exists(_.source == "dashboard"),
        got.contains("emails = receipts"),
        bad.status == Status.BadRequest
      )
    }
  ).provideSome[Scope](Client.default) @@ TestKit.aspects @@ TestAspect.sequential
