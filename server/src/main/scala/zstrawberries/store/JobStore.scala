// Where jobs, their timelines and their side effects are kept.
package zstrawberries.store

import zio.*
import zstrawberries.model.*

trait JobStore:
  /** Saves a job and WAITS until it is safely stored (used for new jobs). */
  def save(job: Job): Task[Unit]

  /** Saves a changed job in the background, in order (used for status changes). */
  def update(job: Job): UIO[Unit]

  /** Deletes a job and waits until the delete is stored. */
  def delete(id: String): Task[Unit]

  def addEvent(event: TimelineEvent): UIO[Unit]
  def saveSideEffect(effect: SideEffect): UIO[Unit]

  def get(id: String): UIO[Option[Job]]
  def list(queue: Option[String], status: Option[JobStatus], limit: Int): UIO[List[Job]]
  def children(parentId: String): UIO[List[Job]]
  def timeline(id: String): UIO[List[TimelineEvent]]
  def sideEffects(id: String): UIO[List[SideEffect]]

  /** Jobs that still have work to do: used for crash recovery on start. */
  def unfinished: UIO[List[Job]]
