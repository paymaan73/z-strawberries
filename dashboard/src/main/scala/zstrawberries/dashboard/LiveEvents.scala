// Live timeline events from the server's /events endpoint (Server-Sent Events).
// The browser's EventSource keeps one HTTP connection open and gets a message per event.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import org.scalajs.dom
import zio.json.*
import zstrawberries.model.TimelineEvent

object LiveEvents:
  /** Whether the header's live connection works: None before it opened, Some(false)
    * while the browser tries to reconnect. */
  val connected: Var[Option[Boolean]] = Var(None)

  /** Every event of every job. */
  def all: EventStream[TimelineEvent] = from("/events", report = false)

  /** Only the events of one job. */
  def ofJob(id: String): EventStream[TimelineEvent] = from(s"/events?job=$id", report = false)

  /** Every event, and its connection's state goes to `connected` (used by the header). */
  def watched: EventStream[TimelineEvent] = from("/events", report = true)

  // The connection is open only while somebody listens to the stream: Laminar starts the
  // stream when the element that uses it is shown, and stops it when the element goes away.
  private def from(url: String, report: Boolean): EventStream[TimelineEvent] =
    var source: Option[dom.EventSource] = None

    def open(emit: TimelineEvent => Unit): Unit =
      val events = new dom.EventSource(url)
      if report then
        events.onopen = _ => connected.set(Some(true))
        events.onerror = _ => connected.set(Some(false)) // the browser retries by itself
      events.onmessage = message =>
        message.data.toString.fromJson[TimelineEvent].foreach(emit)
      source = Some(events)

    def close(): Unit =
      source.foreach(_.close())
      source = None
      if report then connected.set(None)

    EventStream.fromCustomSource[TimelineEvent](
      start = (emit, _, _, _) => open(emit),
      stop = _ => close()
    )
