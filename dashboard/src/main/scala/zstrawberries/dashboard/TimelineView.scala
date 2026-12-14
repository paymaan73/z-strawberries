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
      span(cls := "what", event.message)
    )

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
