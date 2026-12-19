// Flows: a parent job with children. The parent runs after ALL children succeeded;
// if one child fails, the parent fails and the running siblings are stopped (reverted).
package zstrawberries.engine

import zio.*
import zstrawberries.model.*
import zstrawberries.store.JobStore

final class Flows(
    jobs: Jobs,
    queues: QueueManager,
    store: JobStore,
    recorder: Recorder,
    running: RunningJobs,
    completions: Completions
):
  def start(req: FlowRequest): IO[ApiError, FlowResponse] =
    for
      first    <- jobs.buildPart(req.parent)
      parent    = first.copy(status = JobStatus.Waiting, runAt = None)
      built    <- ZIO.foreach(req.children)(jobs.buildPart)
      children  = built.map(_.copy(parentId = Some(parent.id), runAt = None))
      _        <- store.save(parent).orDie
      // Watch the children BEFORE they are enqueued, so no result is missed.
      promises <- ZIO.foreach(children)(child => completions.watch(child.id))
      _        <- waitForChildren(parent.id, children.map(_.id), promises).forkDaemon
      enqueued <- ZIO.foreach(children) { child =>
                    recorder.event(parent.id, EventKind.ChildAdded, s"child ${child.id}") *>
                      queues.enqueue(child).orDie
                  }
    yield FlowResponse(parent, enqueued)

  /** After a restart: wait again for the children of a parent that was Waiting. */
  def resume(parent: Job): UIO[Unit] =
    for
      children <- store.children(parent.id)
      promises <- ZIO.foreach(children) { child =>
                    completions.watch(child.id).tap { _ =>
                      ZIO.when(child.status.isFinished)(completions.finished(child))
                    }
                  }
      _        <- waitForChildren(parent.id, children.map(_.id), promises).forkDaemon
    yield ()

  // foreachPar stops waiting at the FIRST failed child.
  private def waitForChildren(
      parentId: String,
      ids: List[String],
      promises: List[Promise[String, Unit]]
  ): UIO[Unit] =
    ZIO.foreachParDiscard(promises)(_.await).foldZIO(
      reason => stopSiblings(ids) *> failParent(parentId, s"child failed: $reason"),
      _ => startParent(parentId)
    )

  private def startParent(parentId: String): UIO[Unit] =
    // Only a parent that still waits: after a restore an old watcher may still fire.
    store.get(parentId).map(_.filter(_.status == JobStatus.Waiting)).flatMap(ZIO.foreachDiscard(_) { parent =>
      recorder.event(parentId, EventKind.Log, "all children succeeded") *>
        queues.enqueue(parent).ignoreLogged
    })

  private def failParent(parentId: String, why: String): UIO[Unit] =
    for
      now <- Time.now
      job <- store.get(parentId).map(_.filter(_.status == JobStatus.Waiting))
      _   <- ZIO.foreachDiscard(job) { parent =>
               val failed =
                 parent.copy(status = JobStatus.Failed, error = Some(why), updatedAt = now)
               store.update(failed) *> recorder.event(parentId, EventKind.Failed, why) *>
                 completions.finished(failed)
             }
    yield ()

  // Running siblings are stopped (reverted); waiting ones are cancelled before they start.
  private def stopSiblings(ids: List[String]): UIO[Unit] =
    ZIO.foreachDiscard(ids) { id =>
      running.stop(id, StopMode.Stop).flatMap { stopped =>
        ZIO.unless(stopped)(cancelIfWaiting(id)).unit
      }
    }

  private def cancelIfWaiting(id: String): UIO[Unit] =
    store.get(id).flatMap(ZIO.foreachDiscard(_) { job =>
      val waiting = job.status == JobStatus.Enqueued || job.status == JobStatus.Scheduled
      val cancelled = job.copy(status = JobStatus.Cancelled, error = Some("a sibling failed"))
      ZIO.when(waiting)(
        store.update(cancelled) *> recorder.event(id, EventKind.Cancelled, "a sibling failed") *>
          completions.finished(cancelled)
      ).unit
    })
