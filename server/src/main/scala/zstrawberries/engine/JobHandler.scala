// A named piece of job logic. The worker finds the handler by the job's `handler` name.
package zstrawberries.engine

import java.util.concurrent.atomic.AtomicReference
import zio.*

final case class JobHandler(name: String, run: JobContext => Task[Unit])

/** All handlers the server knows, by name: those in the server's code, and the script
  * workers of the project, which change while the server runs. */
final class Handlers(all: List[JobHandler]):
  private val code    = all.map(h => h.name -> h).toMap
  private val scripts = AtomicReference(Map.empty[String, JobHandler])

  def get(name: String): Option[JobHandler] = code.get(name).orElse(scripts.get.get(name))
  def names: List[String]                   = (code.keySet ++ scripts.get.keySet).toList.sorted
  def inCode(name: String): Boolean         = code.contains(name)

  private[engine] def setScripts(handlers: List[JobHandler]): Unit =
    scripts.set(handlers.map(h => h.name -> h).toMap)
