// Who holds a unique key now, and one lock per key (striped) so that checking a key and
// storing the job that takes it is one step: two enqueues of a key never both get in.
package zstrawberries.engine

import zio.*
import zstrawberries.model.*
import zstrawberries.store.JobStore

final class UniqueKeys(store: JobStore, locks: Vector[Semaphore]):
  /** The oldest job, other than those in `except`, that holds this key now. */
  def holder(key: String, except: Set[String] = Set.empty): UIO[Option[Job]] =
    for
      now   <- Time.now
      found <- store.byUniqueKey(key)
    yield found.filter(j => !except(j.id) && Unique.holds(j, now)).sortBy(_.createdAt).headOption

  /** Runs `f` while no other enqueue of this key runs. */
  def locked[E, A](key: String)(f: IO[E, A]): IO[E, A] =
    locks(Math.floorMod(key.hashCode, locks.size)).withPermit(f)

object UniqueKeys:
  def make(store: JobStore): UIO[UniqueKeys] =
    ZIO.foreach(Vector.fill(64)(()))(_ => Semaphore.make(1)).map(UniqueKeys(store, _))
