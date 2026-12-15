// A progress bar for ctx.progress(pct): 0 to 100 percent.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*

object ProgressBar:
  /** The big bar on a job's page. */
  def view(percent: Int): HtmlElement =
    div(
      cls := "progress-row",
      span(cls := "muted", "Progress"),
      div(cls := "progress", div(cls := "progress-fill", width := s"$percent%")),
      strong(s"$percent%")
    )

  /** The big bar, following the percent in place (a live page keeps its focus). */
  def view(percent: Signal[Int]): HtmlElement =
    div(
      cls := "progress-row",
      span(cls := "muted", "Progress"),
      div(cls := "progress", div(cls := "progress-fill", width <-- percent.map(p => s"$p%"))),
      strong(text <-- percent.map(p => s"$p%"))
    )

  /** A thin bar for a table cell. */
  def small(percent: Int): HtmlElement =
    div(
      cls := "progress thin",
      title := s"$percent%",
      div(cls := "progress-fill", width := s"$percent%")
    )
