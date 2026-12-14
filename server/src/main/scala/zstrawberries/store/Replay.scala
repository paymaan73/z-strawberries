// Start-up: rebuild the state in memory from the newest snapshot plus the newer segments.
package zstrawberries.store

import zio.*
import zio.json.*

object Replay:
  final case class Result(state: MemoryState, lastFile: Int, goodLines: Long, badLines: Long)

  def run(files: SegmentFiles, keepFinished: Int): Task[Result] =
    for
      snapshots <- files.snapshotNumbers
      segments  <- files.segmentNumbers
      snapshot   = snapshots.lastOption // covers every segment with a number <= it
      newer      = segments.filter(n => snapshot.forall(n > _))
      paths      = snapshot.map(files.snapshot).toList ++ newer.map(files.segment)
      lastFile   = (segments ++ snapshots).maxOption.getOrElse(0)
      result    <- ZIO.attemptBlocking {
                     // Plain loop with local variables: it runs once, at start-up.
                     var state = MemoryState.empty(keepFinished)
                     var good  = 0L
                     var bad   = 0L
                     paths.foreach { path =>
                       files.readLines(path) { line =>
                         line.fromJson[LogEntry] match
                           case Right(entry) =>
                             state = LogEntry.applyTo(state, entry)
                             good += 1
                           case Left(_) => bad += 1 // e.g. a half-written last line
                       }
                     }
                     Result(state, lastFile, good, bad)
                   }
    yield result
