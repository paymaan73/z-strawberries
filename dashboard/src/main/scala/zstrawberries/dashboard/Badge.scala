// Small colored labels for job statuses and undo states. The colors live in dashboard.css
// (classes like "status-running"), so every page shows a status in the same color.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zstrawberries.model.*

object Badge:
  def status(s: JobStatus): HtmlElement = named(s.toString)

  /** A status given by name, as in the counts of GET /queues. */
  def named(statusName: String): HtmlElement =
    span(cls := s"badge status-${statusName.toLowerCase}", statusName)

  /** The undo state of a side effect. "Pending" means it was not undone (yet): on a running
    * job it can still be undone by Stop; on a finished job it simply stays. */
  def undo(u: UndoStatus, running: Boolean): HtmlElement =
    val (text, css, tip) = u match
      case UndoStatus.NotNeeded  => ("nothing to undo", "notneeded", "This side effect has no undo step.")
      case UndoStatus.Pending if running =>
        ("can be undone", "notneeded", "Stop and revert would undo it; Interrupt would keep it.")
      case UndoStatus.Pending    => ("not undone", "notneeded", "It was kept; nothing is waiting to undo it.")
      case UndoStatus.Undone     => ("undone", "undone", "It was undone when the job was stopped.")
      case UndoStatus.UndoFailed => ("undo failed", "undofailed", "Undoing it failed; check it by hand.")
    span(cls := s"badge undo-$css", title := tip, text)

  /** ok / failed for one side effect. */
  def result(ok: Boolean): HtmlElement =
    if ok then span(cls := "badge status-succeeded", "ok")
    else span(cls := "badge status-failed", "failed")
