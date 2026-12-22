// Writes timeline events: into the store, to the live stream (SSE) and to the log output.
// Every event of a running job is also its activity (see StuckWatch), as is a heartbeat.
// Messages are redacted first (Redact): no secret from a URL reaches the timeline or the log.
package zstrawberries.engine

import java.util.concurrent.TimeUnit.MILLISECONDS
import zio.*
import zio.stream.*
import zstrawberries.model.*
import zstrawberries.store.JobStore

final class Recorder(store: JobStore, live: Hub[TimelineEvent], touch: (String, Long) => UIO[Unit]):
  def event(jobId: String, kind: EventKind, message: String): UIO[Unit] =
    write(jobId, kind, message).flatMap(at => touch(jobId, at))

  /** An event that is not activity of the job (the server's own remark, like "stuck"). */
  def note(jobId: String, kind: EventKind, message: String): UIO[Unit] =
    write(jobId, kind, message).unit

  /** The job is alive, without a timeline line. */
  def heartbeat(jobId: String): UIO[Unit] =
    Clock.currentTime(MILLISECONDS).flatMap(touch(jobId, _))

  private def write(jobId: String, kind: EventKind, message: String): UIO[Long] =
    for
      now  <- Clock.currentTime(MILLISECONDS)
      event = TimelineEvent(jobId, now, kind, Redact.text(message))
      _    <- store.addEvent(event)
      _    <- live.publish(event)
      _    <- ZIO.logInfo(s"$kind: ${event.message}") @@ ZIOAspect.annotated("job_id", jobId)
    yield now

  /** Every new event, as a stream (the dashboard reads it with Server-Sent Events). */
  def liveEvents: ZStream[Any, Nothing, TimelineEvent] = ZStream.fromHub(live)

object Recorder:
  // A sliding hub: a slow browser never slows the jobs down; it just misses old events.
  def make(store: JobStore, touch: (String, Long) => UIO[Unit] = (_, _) => ZIO.unit)
      : UIO[Recorder] =
    Hub.sliding[TimelineEvent](4096).map(Recorder(store, _, touch))
