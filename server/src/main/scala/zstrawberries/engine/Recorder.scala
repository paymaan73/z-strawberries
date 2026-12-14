// Writes timeline events: into the store, to the live stream (SSE) and to the log output.
package zstrawberries.engine

import java.util.concurrent.TimeUnit.MILLISECONDS
import zio.*
import zio.stream.*
import zstrawberries.model.*
import zstrawberries.store.JobStore

final class Recorder(store: JobStore, live: Hub[TimelineEvent]):
  def event(jobId: String, kind: EventKind, message: String): UIO[Unit] =
    for
      now  <- Clock.currentTime(MILLISECONDS)
      event = TimelineEvent(jobId, now, kind, message)
      _    <- store.addEvent(event)
      _    <- live.publish(event)
      _    <- ZIO.logInfo(s"$kind: $message") @@ ZIOAspect.annotated("job_id", jobId)
    yield ()

  /** Every new event, as a stream (the dashboard reads it with Server-Sent Events). */
  def liveEvents: ZStream[Any, Nothing, TimelineEvent] = ZStream.fromHub(live)

object Recorder:
  // A sliding hub: a slow browser never slows the jobs down; it just misses old events.
  def make(store: JobStore): UIO[Recorder] =
    Hub.sliding[TimelineEvent](4096).map(Recorder(store, _))
