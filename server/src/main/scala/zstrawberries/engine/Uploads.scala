// Files sent with POST /files, for stream_import jobs (docs/stream-imports.md). A file is
// written to disk as it arrives, never held in memory, under <data dir>/files/<id> with a
// small JSON sidecar (<id>.json: name, size, SHA-256, time, project). A file belongs to the
// project it was sent to and lives on the node that received it: in a cluster a job should
// read a URL instead (a presigned object storage URL). Files are deleted some days after
// they were sent, whatever jobs still name them.
package zstrawberries.engine

import java.nio.file.{Files, Path, StandardCopyOption}
import java.security.MessageDigest
import zio.*
import zio.json.*
import zio.stream.*
import zstrawberries.model.UploadedFile

/** What the sidecar holds: the file as the API shows it, and its project. */
final case class UploadMeta(id: String, name: String, bytes: Long, sha256: String, createdAt: Long,
    project: String) derives JsonCodec:
  def info: UploadedFile = UploadedFile(id, name, bytes, sha256, createdAt)

enum UploadProblem:
  case TooLarge(maxBytes: Long)
  case Failed(message: String)

final class Uploads(val dir: Path, val maxBytes: Long, val keepDays: Int):
  /** Writes `body` to disk as it arrives; stops with TooLarge as soon as it passes the limit
    * (nothing is kept then). */
  def save(project: String, name: String, body: ZStream[Any, Throwable, Byte])
      : IO[UploadProblem, UploadedFile] =
    for
      id     <- Random.nextUUID.map(_.toString)
      now    <- Clock.currentTime(java.util.concurrent.TimeUnit.MILLISECONDS)
      _      <- ZIO.attemptBlocking(Files.createDirectories(dir)).mapError(failed)
      part    = dir.resolve(s"$id.part")
      digest  = MessageDigest.getInstance("SHA-256")
      size   <- Ref.make(0L)
      counted = body.mapChunksZIO { bytes =>
                  size.updateAndGet(_ + bytes.size).flatMap(total =>
                    if total > maxBytes then ZIO.fail(Uploads.Over)
                    else ZIO.succeed { digest.update(bytes.toArray); bytes })
                }
      _      <- counted.run(ZSink.fromPath(part)).mapError {
                  case Uploads.Over => UploadProblem.TooLarge(maxBytes)
                  case other        => failed(other)
                }.tapError(_ => ZIO.attemptBlocking(Files.deleteIfExists(part)).ignore)
      bytes  <- size.get
      meta    = UploadMeta(id, Uploads.cleanName(name), bytes,
                  digest.digest().map(b => f"${b & 0xff}%02x").mkString, now, project)
      _      <- ZIO.attemptBlocking {
                  Files.writeString(dir.resolve(s"$id.json"), meta.toJson)
                  Files.move(part, dir.resolve(id), StandardCopyOption.ATOMIC_MOVE)
                }.mapError(failed)
    yield meta.info

  /** The project's files, newest first. */
  def list(project: String): UIO[List[UploadedFile]] =
    all.map(_.filter(_.project == project).sortBy(m => (-m.createdAt, m.id)).map(_.info))

  /** The file and its description, when the project has it. */
  def find(project: String, id: String): UIO[Option[(Path, UploadedFile)]] =
    meta(id).map(_.filter(_.project == project).flatMap { m =>
      val file = dir.resolve(m.id)
      Option.when(Files.isRegularFile(file))(file -> m.info)
    })

  /** Removes the project's file; false when it has none by that id. */
  def delete(project: String, id: String): UIO[Boolean] =
    meta(id).flatMap {
      case Some(m) if m.project == project => remove(m.id).as(true)
      case _                               => ZIO.succeed(false)
    }

  /** Deletes the files older than keepDays; returns how many. Unfinished uploads (.part)
    * older than a day go too: a server that stopped during an upload left them. */
  def clean: UIO[Int] =
    for
      now   <- Clock.currentTime(java.util.concurrent.TimeUnit.MILLISECONDS)
      cut    = now - keepDays.toLong * 24 * 3600 * 1000
      old   <- all.map(_.filter(_.createdAt < cut))
      _     <- ZIO.foreachDiscard(old)(m => remove(m.id))
      _     <- ZIO.attemptBlocking {
                 if Files.isDirectory(dir) then
                   val parts = Files.list(dir)
                   try parts.filter(_.getFileName.toString.endsWith(".part"))
                     .filter(p => Files.getLastModifiedTime(p).toMillis < now - 24 * 3600 * 1000)
                     .forEach(p => Files.deleteIfExists(p))
                   finally parts.close()
               }.ignore
    yield old.size

  /** Runs `clean` every hour, for as long as the server runs. */
  def cleanHourly: UIO[Nothing] =
    (clean.flatMap(n => ZIO.when(n > 0)(ZIO.logInfo(s"deleted $n uploaded file(s) older than " +
      s"$keepDays days"))) *> ZIO.sleep(1.hour)).forever

  private def remove(id: String): UIO[Unit] =
    ZIO.attemptBlocking {
      Files.deleteIfExists(dir.resolve(id))
      Files.deleteIfExists(dir.resolve(s"$id.json"))
    }.ignore

  private def meta(id: String): UIO[Option[UploadMeta]] =
    if !Uploads.validId(id) then ZIO.none
    else
      ZIO.attemptBlocking {
        val file = dir.resolve(s"$id.json")
        if Files.isRegularFile(file) then Files.readString(file).fromJson[UploadMeta].toOption else None
      }.orElseSucceed(None)

  private def all: UIO[List[UploadMeta]] =
    ZIO.attemptBlocking {
      if !Files.isDirectory(dir) then Nil
      else
        val files = Files.list(dir)
        try
          files.toArray.toList.map(_.asInstanceOf[Path])
            .filter(_.getFileName.toString.endsWith(".json"))
            .flatMap(p => Files.readString(p).fromJson[UploadMeta].toOption)
        finally files.close()
    }.orElseSucceed(Nil)

  private def failed(e: Throwable) = UploadProblem.Failed(Option(e.getMessage).getOrElse(e.toString))

object Uploads:
  private object Over extends Exception("over the upload limit", null, false, false)

  /** An upload id: a UUID, so a path can never be made of one. */
  def validId(id: String): Boolean = id.matches("[0-9a-f-]{36}")

  /** The name as given, without a path, cut to 200 characters; "upload" when empty. */
  def cleanName(name: String): String =
    val base = name.replace('\\', '/').split('/').lastOption.getOrElse("").trim
      .filterNot(_.isControl).take(200)
    if base.isEmpty then "upload" else base

  /** From the environment: <ZSTRAWBERRIES_DATA_DIR>/files, ZSTRAWBERRIES_UPLOAD_MAX_MB (2048)
    * and ZSTRAWBERRIES_UPLOAD_KEEP_DAYS (7). */
  def fromEnv(env: String => Option[String]): Uploads =
    def number(name: String, default: Long) =
      env(name).flatMap(_.trim.toLongOption).filter(_ > 0).getOrElse(default)
    Uploads(Path.of(env("ZSTRAWBERRIES_DATA_DIR").getOrElse("./data"), "files"),
      number("ZSTRAWBERRIES_UPLOAD_MAX_MB", 2048) * 1024 * 1024,
      number("ZSTRAWBERRIES_UPLOAD_KEEP_DAYS", 7).toInt)
