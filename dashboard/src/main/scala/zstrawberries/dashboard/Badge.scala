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

  def undo(u: UndoStatus): HtmlElement =
    val text = u match
      case UndoStatus.NotNeeded  => "nothing to undo"
      case UndoStatus.Pending    => "undo pending"
      case UndoStatus.Undone     => "undone"
      case UndoStatus.UndoFailed => "undo failed"
    span(cls := s"badge undo-${u.toString.toLowerCase}", text)

  /** ok / failed for one side effect. */
  def result(ok: Boolean): HtmlElement =
    if ok then span(cls := "badge status-succeeded", "ok")
    else span(cls := "badge status-failed", "failed")
