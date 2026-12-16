// Settings of the log store: where the files live, how big they get, what we keep.
package zstrawberries.store

import java.nio.file.{Path, Paths}
import zio.*

final case class LogStoreConfig(
    dir: Path,
    segmentBytes: Long,     // start a new segment file after this many bytes
    compactAfter: Int,      // write a snapshot after this many full segments
    keepFinished: Int,      // retention: finished jobs we remember
    batchSize: Int,         // group commit: at most this many changes per fsync
    batchWait: Duration,    // group commit: or whatever arrived within this time
    cipher: LineCipher = LineCipher.off // encryption at rest of every line (docs/encryption.md)
)

object LogStoreConfig:
  def default(dir: String): LogStoreConfig =
    LogStoreConfig(Paths.get(dir), 64L * 1024 * 1024, 2, 10000, 2000, 5.millis)
