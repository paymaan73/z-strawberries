// Back pressure at the door: when the store's write line is full (the disk is slower than
// the jobs coming in), requests that would create jobs get 503 at once, with Retry-After,
// instead of waiting in memory. Reads, stops and cancels still go through, so an operator
// can look and act while the disk catches up.
package zstrawberries.api

import zio.*
import zio.http.*
import zstrawberries.store.JobStore

object WriteGate:
  /** Seconds a client is told to wait before it tries again. */
  val retryAfterSeconds = 1

  def guard(store: JobStore)(answer: ProjectRoutes.Answer): ProjectRoutes.Answer =
    guardWhen(store.writesFull)(answer)

  /** The same gate with any "is it full" check (tests use a fixed answer). */
  def guardWhen(full: => Boolean)(answer: ProjectRoutes.Answer): ProjectRoutes.Answer =
    req =>
      if createsJobs(req) && full then
        ZIO.succeed(
          ProjectRoutes
            .error(Status.ServiceUnavailable,
              "the server is writing more than its disk keeps up with; try again in a moment")
            .addHeader("Retry-After", retryAfterSeconds.toString))
      else answer(req)

  /** The requests that add jobs: enqueue, bulk, publish, flows, races, retries, run now. */
  def createsJobs(req: Request): Boolean =
    req.method == Method.POST && (req.path.segments.toList match
      case "jobs" :: Nil                         => true
      case "jobs" :: "bulk" :: Nil               => true
      case "jobs" :: "retry" :: Nil              => true
      case "jobs" :: _ :: ("retry" | "run-now") :: Nil => true
      case "batches" :: _ :: "retry" :: Nil      => true
      case "topics" :: _ :: "publish" :: Nil     => true
      case ("flows" | "races" | "migrate") :: Nil => true
      case _                                     => false)
