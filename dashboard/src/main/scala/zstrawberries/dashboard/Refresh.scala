// When to load data again: once at the start, then each time the server reports news.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zstrawberries.model.TimelineEvent

object Refresh:
  /** Fires at once, then after live events, but at most once per `ms` milliseconds
    * (a busy server sends thousands of events per second; we do not reload that often). */
  def onEvents(events: EventStream[TimelineEvent], ms: Int): EventStream[Unit] =
    EventStream.merge(EventStream.unit(), events.throttle(ms).mapToUnit)

  /** Reload whenever any job changes. */
  def onAnyChange: EventStream[Unit] = onEvents(LiveEvents.all, 1000)

  /** Calls the server on every refresh. None until the first answer arrives. */
  def load[A](refresh: EventStream[Unit])(call: => EventStream[Reply[A]])
      : Signal[Option[Reply[A]]] =
    refresh.flatMapSwitch(_ => call).startWithNone
