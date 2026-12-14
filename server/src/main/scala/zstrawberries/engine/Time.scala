// Small time helpers. We use the ZIO Clock, so tests can move time with TestClock.
package zstrawberries.engine

import java.util.concurrent.TimeUnit.MILLISECONDS
import zio.*

object Time:
  /** Now, in epoch milliseconds. */
  def now: UIO[Long] = Clock.currentTime(MILLISECONDS)

  /** Sleeps until the given epoch millis (returns at once if that time has passed). */
  def sleepUntil(at: Long): UIO[Unit] =
    now.flatMap(n => ZIO.sleep(Duration.fromMillis((at - n).max(0))))
