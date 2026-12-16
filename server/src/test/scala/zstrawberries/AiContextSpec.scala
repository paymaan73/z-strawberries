// The business context: stored in the log, so a restart (replay) and a snapshot keep it,
// empty text removes it, an old log without it still replays, and the file is the fallback.
package zstrawberries

import java.nio.file.{Files, Path}
import zio.*
import zio.json.*
import zio.test.*
import zstrawberries.ai.{BusinessContext, ContextStore}
import zstrawberries.model.*
import zstrawberries.store.*

object AiContextSpec extends ZIOSpecDefault:
  val tempDir: Task[Path] = ZIO.attempt(Files.createTempDirectory("zs-ai-context"))

  def spec = suite("business context")(
    test("a saved context comes back after a restart, and empty text removes it") {
      for
        dir <- tempDir
        config = LogStoreConfig.default(dir.toString)
        _ <- ZIO.scoped(LogStore.make(config).flatMap(_.saveAiContext(AssistantContext(
          "payments = card charges",
          5))))
        again <- ZIO.scoped(LogStore.make(config).flatMap(_.aiContext))
        _ <- ZIO.scoped(LogStore.make(config).flatMap(_.saveAiContext(AssistantContext("", 6))))
        gone <- ZIO.scoped(LogStore.make(config).flatMap(_.aiContext))
      yield assertTrue(again.contains(AssistantContext("payments = card charges", 5)), gone.isEmpty)
    },
    test("a snapshot keeps the context; a log line written before it existed still replays") {
      val state =
        LogEntry.applyTo(MemoryState.empty(10), LogEntry.AiContextSaved(AssistantContext("ctx", 1)))
      val lines = LogEntry.fromState(state).map(_.toJson).toList
      val back = lines.flatMap(_.fromJson[LogEntry].toOption).foldLeft(MemoryState.empty(10))(
        LogEntry.applyTo)
      val old = """{"ScriptDeleted":{"name":"x"}}""".fromJson[LogEntry]
      assertTrue(
        back.aiContext.map(_.text).contains("ctx"),
        old.isRight,
        MemoryState.empty(1).aiContext.isEmpty)
    },
    test("the dashboard's text wins over the file; without it the file is used, read every time") {
      for
        dir <- tempDir
        file = dir.resolve("context.md")
        _ <- ZIO.attempt(Files.writeString(file, "# Shop\nemails queue = receipts"))
        store <- InMemoryStore.make()
        ctx = BusinessContext(ContextStore.of(store), Some(file.toString))
        first <- ctx.info
        _ <- ZIO.attempt(Files.writeString(file, "# Shop v2"))
        later <- ctx.info
        saved <- ctx.update("payments = urgent")
        reset <- ctx.update("")
        none <- BusinessContext(ContextStore.of(store), None).info
        big <- ctx.update("x" * (BusinessContext.maxChars + 1)).either
      yield assertTrue(
        first.source == "file",
        first.text.contains("receipts"),
        later.text == "# Shop v2",
        saved.source == "dashboard",
        saved.text == "payments = urgent",
        saved.fileText == "# Shop v2",
        reset.source == "file",
        none.source == "none",
        big.isLeft
      )
    }
  ) @@ TestKit.aspects
