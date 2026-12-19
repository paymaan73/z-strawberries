// Off-site backups on the Backup page: where they go, the schedule and retention, the last
// result, this node's backups in the bucket, and a Back up now button (docs/backups.md).
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zstrawberries.model.*

object OffsiteSection:
  def view: HtmlElement =
    val reloads = EventBus[Unit]()
    val working = Var(false)
    val clicks  = EventBus[Unit]()
    val status =
      EventStream.merge(EventStream.unit(), reloads.events, EventStream.periodic(30000).mapToUnit)
        .flatMapSwitch(_ => Http.get[OffsiteStatus]("/backups"))
    sectionTag(
      cls := "card bk-card",
      div(
        cls := "bk-section-head",
        div(
          h2("Off-site backups (S3)"),
          p(
            cls := "muted small",
            "Copies of the data directory (snapshots and log segments) in an S3 bucket, ",
            "with a SHA-256 checksum for every file. Restore one with ",
            code("z-strawberries backups restore ID --to DIR"),
            "."
          )
        )
      ),
      child <-- status.map {
        case Left(error) => p(cls := "muted", s"Could not read the backup settings: $error")
        case Right(s) if !s.enabled =>
          p(
            cls := "muted",
            "Not configured. Set ",
            code("ZSTRAWBERRIES_BACKUP_S3_BUCKET"),
            " and the S3 credentials to back up to AWS S3, MinIO or Cloudflare R2 ",
            "(see docs/backups.md)."
          )
        case Right(s) => details(s, working, clicks)
      },
      clicks.events.filter(_ => !working.now()).tapEach(_ => working.set(true))
        .flatMapSwitch(_ => Http.post[OffsiteBackup]("/backups", "")) --> { reply =>
        working.set(false)
        reply match
          case Right(b) => Toast.ok(
              s"Backup ${b.id} uploaded: ${Format.plural(b.files, "file")}, " +
                Format.bytes(b.bytes)
            )
          case Left(error) => Toast.error(error)
        reloads.emit(())
      }
    )

  private def details(
      s: OffsiteStatus,
      working: Var[Boolean],
      clicks: EventBus[Unit]
  ): HtmlElement =
    val schedule = if s.everyMinutes > 0 then s"every ${s.everyMinutes} min" else "on demand only"
    val keep =
      s"newest ${s.keep}" + (if s.keepDays > 0 then s", at most ${s.keepDays} days old" else "")
    div(
      table(
        tbody(
          tr(th("Target"), td(code(s.target.getOrElse("")))),
          tr(th("Schedule"), td(schedule)),
          tr(th("Kept"), td(keep)),
          tr(th("Encrypted"), td(if s.encrypted then "yes (encryption at rest is on)" else "no")),
          tr(
            th("Last success"),
            td(s.lastSuccess.fold("not since this server started")(Format.stamp))
          ),
          s.lastError.fold(emptyNode)(e => tr(th("Last error"), td(cls := "status-failed", e)))
        )
      ),
      button(
        cls := "button primary",
        disabled <-- working.signal,
        child.text <-- working.signal.map(w =>
          if w || s.running then "Backing up..." else "Back up now"
        ),
        onClick.mapToUnit --> clicks
      ),
      div(
        cls := "bk-history",
        h3("In the bucket"),
        if s.backups.isEmpty then p(cls := "muted small", "No backups yet.")
        else
          table(
            thead(tr(th("ID"), th("When"), th("Files"), th("Size"), th("State"))),
            tbody(s.backups.map(b =>
              tr(
                td(code(b.id)),
                td(Format.stamp(b.createdAt)),
                td(b.files.toString),
                td(Format.bytes(b.bytes)),
                td(if b.complete then "complete" else "incomplete")
              )
            ))
          )
      )
    )
