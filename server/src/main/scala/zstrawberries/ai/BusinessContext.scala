// The business context: what the projects, queues, handlers and jobs mean to the business
// ("payments = card charges, failures here are urgent"), owners and runbooks, in Markdown.
// It comes from the dashboard (stored in the default project's log, so a restart keeps it
// and a cluster shares it) or else from the file ZSTRAWBERRIES_AI_CONTEXT_FILE, read on
// every question, so an edit to the file needs no restart.
package zstrawberries.ai

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import zio.*
import zstrawberries.model.*
import zstrawberries.store.JobStore

/** Where the stored context lives: a store in one server, the replicated log in a cluster. */
trait ContextStore:
  def get: UIO[Option[AssistantContext]]
  def save(context: AssistantContext): IO[ApiError, Unit]

object ContextStore:
  def of(store: JobStore): ContextStore = new ContextStore:
    def get: UIO[Option[AssistantContext]] = store.aiContext
    def save(c: AssistantContext): IO[ApiError, Unit] =
      store.saveAiContext(c).mapError(e =>
        ApiError.BadRequest(s"could not store the context: ${e.getMessage}"))

final class BusinessContext(store: ContextStore, file: Option[String]):
  import BusinessContext.*

  /** The context in use now, and where it comes from. */
  def info: UIO[AssistantContextInfo] =
    for
      saved <- store.get
      fromFile <- readFile
    yield saved match
      case Some(c) if c.text.trim.nonEmpty =>
        AssistantContextInfo(c.text, "dashboard", Some(c.updatedAt), file, fromFile)
      case _ if fromFile.trim.nonEmpty =>
        AssistantContextInfo(fromFile, "file", None, file, fromFile)
      case _ => AssistantContextInfo("", "none", None, file, "")

  def text: UIO[String] = info.map(_.text)

  /** Stores a new context; empty text removes it, so the file is used again. */
  def update(text: String): IO[ApiError, AssistantContextInfo] =
    for
      _ <- ZIO.when(text.length > maxChars)(ZIO.fail(ApiError.BadRequest(
        s"the business context is ${text.length} characters; at most $maxChars")))
      now <- Clock.currentTime(java.util.concurrent.TimeUnit.MILLISECONDS)
      _ <- store.save(AssistantContext(text.trim, now))
      out <- info
    yield out

  private def readFile: UIO[String] =
    ZIO.foreach(file)(f =>
      ZIO.attemptBlocking {
        val path = Path.of(f)
        if Files.isRegularFile(path) then Files.readString(path, UTF_8).take(maxChars) else ""
      }.tapError(e => ZIO.logWarning(s"ZSTRAWBERRIES_AI_CONTEXT_FILE $f: ${e.getMessage}"))
        .orElseSucceed(""))
      .map(_.getOrElse(""))

object BusinessContext:
  /** Long enough for runbooks; it is sent with every question, so it costs tokens. */
  val maxChars = 64000
