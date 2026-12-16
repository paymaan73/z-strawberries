// Quiet mode for the whole server, like Sidekiq's quiet: no new job (and no new attempt of
// a job) starts, the running ones go on until they end. Every engine of this server (every
// project, and in a cluster every project this node leads) shares one switch, so engines
// that start while the server is quiet are quiet too.
//
// A graceful stop uses it: quiet, wait for the running jobs, then stop. A job still running
// after the wait is interrupted and runs again on the next start, from its last saved step.
package zstrawberries.engine

import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import zio.*

final class WorkSwitch:
  private val quietFlag = AtomicBoolean(false)
  private val runningNow = AtomicInteger(0)

  def quiet: UIO[Unit]       = ZIO.succeed(quietFlag.set(true))
  def resume: UIO[Unit]      = ZIO.succeed(quietFlag.set(false))
  def isQuiet: UIO[Boolean]  = ZIO.succeed(quietFlag.get)
  def running: UIO[Int]      = ZIO.succeed(runningNow.get)

  /** Returns at once while the server works; while it is quiet, waits until it works again.
    * Called before a job or a new attempt starts. */
  def awake: UIO[Unit] =
    ZIO.succeed(quietFlag.get).flatMap(quiet => if quiet then ZIO.sleep(100.millis) *> awake else ZIO.unit)

  private[engine] def started(): Unit = runningNow.incrementAndGet()
  private[engine] def ended(): Unit   = runningNow.decrementAndGet()

  /** Quiet, then wait until no job runs or `timeout` has passed. Returns how many jobs are
    * still running (0 when all ended in time). */
  def drain(timeout: Duration): UIO[Int] =
    def wait: UIO[Unit] =
      ZIO.succeed(runningNow.get).flatMap(n => if n <= 0 then ZIO.unit else ZIO.sleep(50.millis) *> wait)
    quiet *> wait.timeout(timeout) *> running
