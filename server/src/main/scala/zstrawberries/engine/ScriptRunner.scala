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

  /** How a run ended, with the highest memory and the CPU time its processes used. */
  final case class Outcome(exitCode: Option[Int], timedOut: Boolean, stderr: List[String],
      overMemory: Boolean = false, peakRssBytes: Long = 0, cpuNanos: Long = 0)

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
      onLine: Line => UIO[Unit],
      memoryMb: Option[Int] = None
  ): Task[Outcome] =
    ZIO.scoped {
      for
        file    <- ZIO.acquireRelease(ZIO.attemptBlocking {
                     val f = Files.createTempFile("zs-script-", extension(language))
                     Files.writeString(f, code, UTF_8)
                     f
                   })(f => ZIO.attemptBlocking(Files.deleteIfExists(f)).ignore)
        unbuf   <- unbuffered(language)
        process <- ZIO.acquireRelease(ZIO.attemptBlocking(start(config.command(language), file, env ++ unbuf)))(kill)
        errors  <- Ref.make(Vector.empty[String])
        over    <- Ref.make(false)
        used    <- Ref.make(Sample(None, 0))
        job     <- ResourceUse.currentJob.get
        _       <- watch(process, memoryMb, job, over, used).forkScoped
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
        killed  <- over.get
        last    <- used.get
      yield Outcome(if killed then None else exit, exit.isEmpty, stderr.toList, killed,
        last.residentKb.getOrElse(0L) * 1024, last.cpuNanos)
    }

  // Python and Ruby keep stdout in a buffer when it is a pipe, so "progress: 40" would only
  // arrive when the script ends (and be lost when it is killed). Make them write each line
  // at once. Node writes to a pipe without such a buffer.
  private def unbuffered(language: ScriptLanguage): ZIO[Scope, Throwable, Map[String, String]] =
    language match
      case ScriptLanguage.Python => ZIO.succeed(Map("PYTHONUNBUFFERED" -> "1"))
      case ScriptLanguage.Ruby =>
        ZIO.acquireRelease(ZIO.attemptBlocking {
          val f = Files.createTempFile("zs-sync-", ".rb")
          Files.writeString(f, "$stdout.sync = true\n$stderr.sync = true\n", UTF_8)
          f
        })(f => ZIO.attemptBlocking(Files.deleteIfExists(f)).ignore).map { f =>
          val before = sys.env.get("RUBYOPT").filter(_.nonEmpty).fold("")(_ + " ")
          Map("RUBYOPT" -> s"$before-r$f")
        }
      case ScriptLanguage.JavaScript => ZIO.succeed(Map.empty)

  private def start(command: String, file: Path, env: Map[String, String]): Process =
    val builder = ProcessBuilder(command, file.toString)
    builder.environment().putAll(env.asJava)
    builder.directory(file.getParent.toFile)
    builder.start()

  // Looks at the memory the script (with the programs it started) uses, five times a second,
  // and kills it when it is over the limit. This works the same on Linux and macOS, and for
  // every language, where an OS limit (ulimit) would not. For a job it also writes down the
  // process's CPU time and highest memory (see ResourceUse); every run keeps them in `used`
  // (a test run shows them).
  private def watch(p: Process, memoryMb: Option[Int], job: Option[String], over: Ref[Boolean],
      used: Ref[Sample]): UIO[Unit] =
    (sample(p).flatMap { case Sample(kb, cpu) =>
      used.update(u => Sample((u.residentKb ++ kb).maxOption, u.cpuNanos.max(cpu))) *>
        ZIO.foreachDiscard(job)(id => ResourceUse.process(id, cpu, kb.getOrElse(0L) * 1024)) *>
        ZIO.when(kb.zip(memoryMb).exists((k, mb) => k > mb.toLong * 1024))(over.set(true) *> kill(p))
    } *> ZIO.sleep(200.millis)).repeatWhileZIO(_ => over.get.map(o => !o && p.isAlive))

  /** Resident memory in KB (None if unknown) and CPU time in nanos of a process tree. */
  final case class Sample(residentKb: Option[Long], cpuNanos: Long)

  /** The resident memory of the process and its children, in KB (None if unknown). */
  def residentKb(p: Process): UIO[Option[Long]] = sample(p).map(_.residentKb)

  // Linux: /proc/<pid>/status (VmRSS) and /proc/<pid>/stat (utime and stime, in ticks of
  // 1/100 s). Elsewhere (macOS): one `ps` for all the processes.
  def sample(p: Process): UIO[Sample] =
    ZIO.attemptBlocking {
      val pids = p.pid() :: p.descendants().toList.asScala.map(_.pid()).toList
      val proc = java.nio.file.Paths.get("/proc")
      if Files.isDirectory(proc) then
        val rss = pids.flatMap { pid =>
          val status = proc.resolve(pid.toString).resolve("status")
          scala.util.Try(Files.readAllLines(status).asScala.find(_.startsWith("VmRSS:"))
            .flatMap(_.split("\\s+").lift(1)).flatMap(_.toLongOption)).toOption.flatten
        }
        val ticks = pids.flatMap { pid =>
          scala.util.Try {
            val stat = Files.readString(proc.resolve(pid.toString).resolve("stat"))
            val f    = stat.substring(stat.lastIndexOf(')') + 2).split(" ")
            f(11).toLong + f(12).toLong // utime and stime: fields 14 and 15 of the line
          }.toOption
        }
        Sample(Option.when(rss.nonEmpty)(rss.sum), ticks.sum * 10000000L)
      else
        val ps = ProcessBuilder("ps", "-o", "rss=,time=", "-p", pids.mkString(",")).redirectErrorStream(true).start()
        val text = String(ps.getInputStream.readAllBytes(), UTF_8)
        ps.waitFor()
        val rows = text.linesIterator.map(_.trim.split("\\s+")).filter(_.length == 2).toList
        val kbs  = rows.flatMap(_(0).toLongOption)
        Sample(Option.when(kbs.nonEmpty)(kbs.sum), rows.map(r => cpuTime(r(1))).sum)
    }.orElseSucceed(Sample(None, 0))

  /** ps's CPU time, "[[dd-]hh:]mm:ss[.ss]", in nanos (0 if it can not be read). */
  def cpuTime(text: String): Long =
    val (days, rest) = text.split("-", 2) match
      case Array(d, r) => (d.toLongOption.getOrElse(0L), r)
      case _           => (0L, text)
    val parts   = rest.split(":").map(_.toDoubleOption.getOrElse(0.0)).reverse
    val seconds = parts.zipWithIndex.map((v, i) => v * math.pow(60, i)).sum + days * 86400
    (seconds * 1e9).toLong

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
