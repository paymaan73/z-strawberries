// Appends batches to the current segment, rolls to a new one when full, and compacts.
package zstrawberries.store

import zio.*
import zio.json.*

final class SegmentAppender(
    files: SegmentFiles,
    config: LogStoreConfig,
    memory: InMemoryStore,
    current: Ref[OpenSegment]
):
  /** Called by the batch writer: one write and ONE fsync for the whole batch. */
  def appendBatch(entries: Chunk[LogEntry]): Task[Unit] =
    for
      segment <- current.get
      text     = entries.map(e => config.cipher.seal(e.toJson)).mkString("", "\n", "\n")
      _       <- ZIO.attemptBlocking(segment.appendAndSync(text))
      _       <- ZIO.when(segment.size > config.segmentBytes)(roll(segment))
    yield ()

  // Close the full segment, open the next one, and compact when there are enough.
  private def roll(full: OpenSegment): Task[Unit] =
    for
      _      <- ZIO.attemptBlocking(full.close())
      next   <- files.open(full.number + 1)
      _      <- current.set(next)
      closed <- files.segmentNumbers.map(_.filter(_ <= full.number))
      _      <- ZIO.when(closed.size >= config.compactAfter)(compact(full.number))
    yield ()

  /**
   * Compaction: write the whole state from memory as a snapshot that covers every
   * segment up to `upTo`, then delete those segments and older snapshots.
   * Changes that are in memory but not yet in a segment are written again into the
   * next segment; replaying them twice is safe (see MemoryState).
   */
  def compact(upTo: Int): Task[Unit] =
    for
      state    <- memory.snapshot
      lines     = LogEntry.fromState(state).map(e => config.cipher.seal(e.toJson))
      _        <- files.writeAtomically(files.snapshot(upTo), lines)
      segments <- files.segmentNumbers
      snaps    <- files.snapshotNumbers
      oldSegs   = segments.filter(_ <= upTo).map(files.segment)
      oldSnaps  = snaps.filter(_ < upTo).map(files.snapshot)
      _        <- ZIO.foreachDiscard(oldSegs ++ oldSnaps)(files.deleteFile)
      _        <- ZIO.logInfo(s"compacted: snapshot-$upTo has ${state.jobs.size} jobs")
    yield ()
