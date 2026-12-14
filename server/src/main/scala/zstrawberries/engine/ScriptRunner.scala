// Runs a script worker as a child process: node, python3 or ruby. The script gets the job's
// payload as JSON on stdin (and in $ZS_PAYLOAD) and talks back with lines on stdout:
//
//   progress: 40              the job's progress in percent
//   checkpoint: row=120       saved with the job; a retry gets them back in $ZS_CHECKPOINTS
//   error_code: card_declined the code retry rules match, when the script then exits non-zero
//
// Every other line is written to the job's timeline. Exit code 0 means success. When the job
// is stopped, interrupted or takes too long, the process and its children are killed.
package zstrawberries.engine

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import scala.jdk.CollectionConverters.*
import zio.*
import zio.json.*
import zio.stream.*
import zstrawberries.model.*

/** Whether this server runs scripts, and the program for each language. */
final case class ScriptConfig(enabled: Boolean, commands: Map[ScriptLanguage, String]):
  def command(language: ScriptLanguage): String = commands.getOrElse(language, ScriptConfig.defaults(language))

object ScriptConfig:
  val defaults: Map[ScriptLanguage, String] = Map(
    ScriptLanguage.JavaScript -> "node",
    ScriptLanguage.Python     -> "python3",
    ScriptLanguage.Ruby       -> "ruby"
  )
  val off: ScriptConfig = ScriptConfig(false, defaults)

object ScriptRunner:
  /** One line the script wrote. */
  enum Line:
    case Out(text: String)
    case Err(text: String)

  final case class Outcome(exitCode: Option[Int], timedOut: Boolean, stderr: List[String])

  private def extension(language: ScriptLanguage): String = language match
    case ScriptLanguage.JavaScript => ".js"
    case ScriptLanguage.Python     => ".py"
    case ScriptLanguage.Ruby       => ".rb"

  /** The program's version, or None if it can not be started. */
  def version(command: String): UIO[Option[String]] =
    ZIO.attemptBlocking {
      val p = ProcessBuilder(command, "--version").redirectErrorStream(true).start()
      val text = String(p.getInputStream.readAllBytes(), UTF_8).trim
      if p.waitFor() == 0 then text.linesIterator.toList.headOption else None
    }.timeout(5.seconds).map(_.flatten).orElseSucceed(None)

  def runtimes(config: ScriptConfig): UIO[List[ScriptRuntime]] =
    ZIO.foreachPar(ScriptLanguage.values.toList)(l =>
      version(config.command(l)).map(ScriptRuntime(l, config.command(l), _)))

  /** Runs the code once. `onLine` sees every line as it comes; the last stderr lines are
    * returned to explain a failure. */
  def run(
      config: ScriptConfig,
      language: ScriptLanguage,
      code: String,
      timeoutSeconds: Long,
      env: Map[String, String],
      stdin: String,
      onLine: Line => UIO[Unit]
  ): Task[Outcome] =
    ZIO.scoped {
      for
        file    <- ZIO.acquireRelease(ZIO.attemptBlocking {
                     val f = Files.createTempFile("zs-script-", extension(language))
                     Files.writeString(f, code, UTF_8)
                     f
                   })(f => ZIO.attemptBlocking(Files.deleteIfExists(f)).ignore)
        process <- ZIO.acquireRelease(ZIO.attemptBlocking(start(config.command(language), file, env)))(kill)
        errors  <- Ref.make(Vector.empty[String])
        _       <- ZIO.attemptBlocking {
                     val in = process.getOutputStream
                     try in.write(stdin.getBytes(UTF_8)) finally in.close()
                   }.ignore // a script that does not read stdin closes it early
        out     <- lines(process.getInputStream).foreach(t => onLine(Line.Out(t))).fork
        err     <- lines(process.getErrorStream).foreach(t =>
                     errors.update(v => (v :+ t).takeRight(20)) *> onLine(Line.Err(t))).fork
        exit    <- ZIO.fromCompletionStage(process.onExit()).map(_.exitValue())
                     .timeout(timeoutSeconds.seconds)
        _       <- ZIO.when(exit.isEmpty)(kill(process))
        _       <- out.join.ignore *> err.join.ignore
        stderr  <- errors.get
      yield Outcome(exit, exit.isEmpty, stderr.toList)
    }

  private def start(command: String, file: Path, env: Map[String, String]): Process =
    val builder = ProcessBuilder(command, file.toString)
    builder.environment().putAll(env.asJava)
    builder.directory(file.getParent.toFile)
    builder.start()

  private def kill(p: Process): UIO[Unit] =
    ZIO.succeed {
      p.descendants().forEach(c => { c.destroyForcibly(); () })
      p.destroyForcibly()
      ()
    }

  private def lines(in: java.io.InputStream): ZStream[Any, Throwable, String] =
    ZStream.fromInputStream(in).via(ZPipeline.utf8Decode >>> ZPipeline.splitLines)

  // ---- the line protocol ------------------------------------------------------------------

  /** A line that tells the server something, or None for a plain output line. */
  enum Signal:
    case Progress(percent: Int)
    case Checkpoint(key: String, value: String)
    case ErrorCode(code: String)

  def signal(line: String): Option[Signal] =
    val t = line.trim
    def after(prefix: String) =
      Option.when(t.toLowerCase.startsWith(prefix))(t.drop(prefix.length).trim)
    after("progress:").flatMap(_.stripSuffix("%").trim.toIntOption).map(p => Signal.Progress(p.max(0).min(100)))
      .orElse(after("checkpoint:").flatMap { kv =>
        kv.split("=", 2) match
          case Array(k, v) if k.trim.nonEmpty => Some(Signal.Checkpoint(k.trim, v.trim))
          case _                              => None
      })
      .orElse(after("error_code:").filter(_.nonEmpty).map(c => Signal.ErrorCode(c.takeWhile(!_.isWhitespace))))

  /** What the script gets in its environment besides the server's own. */
  def environment(job: Option[Job], payload: Map[String, String], checkpoints: Map[String, String],
      attempt: Int): Map[String, String] =
    Map(
      "ZS_PAYLOAD"     -> payload.toJson,
      "ZS_CHECKPOINTS" -> checkpoints.toJson,
      "ZS_ATTEMPT"     -> attempt.toString
    ) ++ job.toList.flatMap(j => List("ZS_JOB_ID" -> j.id, "ZS_QUEUE" -> j.queue, "ZS_HANDLER" -> j.handler))
