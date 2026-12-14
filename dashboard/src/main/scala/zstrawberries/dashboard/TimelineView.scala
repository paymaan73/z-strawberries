// A job's timeline from start to finish: time, time since the first event, kind, message.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zstrawberries.model.*
import zstrawberries.model.EventKind.*

object TimelineView:
  def view(events: List[TimelineEvent]): HtmlElement =
    val start = events.headOption.fold(0L)(_.at)
    if events.isEmpty then p(cls := "muted", "No events yet.")
    else ol(cls := "timeline", events.map(event => item(event, start)))

  private def item(event: TimelineEvent, start: Long): HtmlElement =
    li(
      cls := s"kind-${group(event.kind)}",
      span(cls := "when", Format.clockMillis(event.at)),
      span(cls := "since", s"+${Format.duration(event.at - start)}"),
      span(cls := "kind", Format.words(event.kind.toString)),
      span(cls := "what", linked(event.message))
    )

  // Job ids in a message ("child 2fe73f5b-...", "to fix ...: job e00737e1-...") open that job.
  private val idPattern = "\\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\\b".r

  private def linked(text: String): List[Node] =
    var at    = 0
    val parts = List.newBuilder[Node]
    idPattern.findAllMatchIn(text).foreach { m =>
      if m.start > at then parts += span(text.substring(at, m.start))
      parts += Router.link(Page.JobDetail(m.matched), title := s"Open job ${m.matched}", code(Format.shortId(m.matched)))
      at = m.end
    }
    if at < text.length then parts += span(text.substring(at))
    parts.result()

  // Events are colored by what they mean (the colors are in dashboard.css).
  private def group(kind: EventKind): String =
    kind match
      case Succeeded                        => "good"
      case Failed | TimedOut | Dropped      => "bad"
      case Stopped | Reverted | Interrupted => "revert"
      case Cancelled | Deleted              => "revert"
      case SideEffectStarted                => "effect"
      case SideEffectFinished               => "effect"
      case Retrying | Recovered             => "warn"
      case _                                => "info"
