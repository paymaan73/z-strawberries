// A named piece of job logic. The worker finds the handler by the job's `handler` name.
package zstrawberries.engine

import zio.*

final case class JobHandler(name: String, run: JobContext => Task[Unit])

/** All handlers the server knows, by name. */
final class Handlers(all: List[JobHandler]):
  private val byName                        = all.map(h => h.name -> h).toMap
  def get(name: String): Option[JobHandler] = byName.get(name)
  def names: List[String]                   = byName.keys.toList.sorted
