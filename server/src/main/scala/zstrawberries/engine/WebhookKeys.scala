// The webhook signing secrets of one project as the API manages them (docs/rails.md,
// "Signing secrets"): list (the last 4 characters only), add (at most two, for a rotation)
// and remove. Kept in the project's log (WebhookBook).
package zstrawberries.engine

import java.security.SecureRandom
import zio.*
import zstrawberries.cluster.Protocol
import zstrawberries.model.*
import zstrawberries.model.ApiError.*
import zstrawberries.store.JobStore

final class WebhookKeys(store: JobStore, project: String, clusterVersion: () => Int,
    fallback: Option[String]):
  def view: UIO[WebhookSecrets] =
    store.webhooks.map { book =>
      val active = book.active
      WebhookSecrets(active.zipWithIndex.map((s, i) => WebhookBook.info(s, i == 0)),
        active.isEmpty && fallback.isDefined, WebhookBook.max)
    }

  /** Adds a secret (given, or random): the newest is the primary. A project with two
    * secrets must remove one first. */
  def add(req: NewWebhookSecret): IO[ApiError, CreatedWebhookSecret] =
    for
      _      <- gate
      secret <- req.secret.map(_.trim).filter(_.nonEmpty) match
                  case Some(s) if s.length < WebhookBook.minLength || s.length > 256 =>
                    ZIO.fail(BadRequest(s"a webhook secret has ${WebhookBook.minLength} to 256 " +
                      "characters"))
                  case Some(s) if s.exists(c => c < 0x21 || c > 0x7e) =>
                    ZIO.fail(BadRequest("a webhook secret is printable ASCII without spaces"))
                  case Some(s) => ZIO.succeed(s)
                  case None    => ZIO.succeed(WebhookKeys.random())
      book   <- store.webhooks
      _      <- ZIO.when(book.secrets.size >= WebhookBook.max)(ZIO.fail(Conflict(
                  s"the project has ${WebhookBook.max} webhook secrets already: remove the old " +
                    "one before you add another (a rotation holds two at most)")))
      _      <- ZIO.when(book.secrets.exists(_.secret == secret))(ZIO.fail(Conflict(
                  "the project has this webhook secret already")))
      now    <- Time.now
      id     <- Random.nextUUID.map(_.toString.take(8))
      kept    = WebhookSecret(id, secret, now.max(book.secrets.map(_.createdAt + 1).maxOption.getOrElse(0L)))
      _      <- save(WebhookChange.SecretAdded(kept))
      _      <- ZIO.logInfo(s"webhook secret $id (...${secret.takeRight(4)}) added to project $project")
    yield CreatedWebhookSecret(WebhookBook.info(kept, primary = true), secret)

  def remove(id: String): IO[ApiError, WebhookSecrets] =
    for
      _    <- gate
      book <- store.webhooks
      _    <- ZIO.when(!book.secrets.exists(_.id == id))(ZIO.fail(NotFound(
                s"no webhook secret '$id'")))
      now  <- Time.now
      _    <- save(WebhookChange.SecretRemoved(id, now))
      _    <- ZIO.logInfo(s"webhook secret $id removed from project $project")
      out  <- view
    yield out

  private def save(change: WebhookChange): IO[ApiError, Unit] =
    store.saveWebhook(change)
      .mapError(e => Conflict(s"the change was not stored: ${e.getMessage}; retry"))

  private def gate: IO[ApiError, Unit] =
    val reached = clusterVersion()
    ZIO.when(reached < Protocol.errorGroups)(ZIO.fail(Conflict(
      "the cluster is being upgraded: webhook secrets can be set once every node runs 0.15.0 " +
        s"or newer (cluster version ${Protocol.errorGroups}, now $reached)"))).unit

object WebhookKeys:
  private val rng = SecureRandom()

  /** A random secret: 32 bytes, hex, with a prefix that says what it is. */
  def random(): String =
    val bytes = new Array[Byte](32)
    rng.nextBytes(bytes)
    "zsw_" + bytes.map(b => f"${b & 0xff}%02x").mkString
