// The circuit breaker settings and the states set by hand of one project, kept in the
// project's own log (one CircuitChanged entry per change, from cluster version 8), so a
// restart and, in a cluster, the next leader keep them. The automatic state of each
// circuit (closed, open, half-open) lives only in the engine that runs the project.
package zstrawberries.engine

import zio.json.*
import zstrawberries.model.*

enum CircuitChange derives JsonCodec:
  case DefaultsSaved(settings: CircuitSettings)
  // A host's own settings; None removes them (the project's defaults apply again).
  case HostSaved(host: String, settings: Option[CircuitSettings])
  // A state set by hand (Open or Closed); None is a reset back to automatic.
  case Forced(host: String, force: Option[CircuitForce], at: Long)

final case class CircuitForced(force: CircuitForce, at: Long) derives JsonCodec

final case class CircuitBook(
    defaults: Option[CircuitSettings] = None,
    hosts: Map[String, CircuitSettings] = Map.empty,
    forced: Map[String, CircuitForced] = Map.empty
):
  def applied(change: CircuitChange): CircuitBook = change match
    case CircuitChange.DefaultsSaved(s)       => copy(defaults = Some(s))
    case CircuitChange.HostSaved(h, Some(s))  => copy(hosts = hosts.updated(h, s))
    case CircuitChange.HostSaved(h, None)     => copy(hosts = hosts - h)
    case CircuitChange.Forced(h, Some(f), at) =>
      copy(forced = forced.updated(h, CircuitForced(f, at)))
    case CircuitChange.Forced(h, None, _)     => copy(forced = forced - h)

  def defaultSettings: CircuitSettings = defaults.getOrElse(CircuitSettings())

  def settingsOf(host: String): CircuitSettings = hosts.getOrElse(host, defaultSettings)

  /** The state as changes, for a snapshot file. */
  def changes: Iterator[CircuitChange] =
    defaults.iterator.map(CircuitChange.DefaultsSaved(_)) ++
      hosts.iterator.map((h, s) => CircuitChange.HostSaved(h, Some(s))) ++
      forced.iterator.map((h, f) => CircuitChange.Forced(h, Some(f.force), f.at))

  def isEmpty: Boolean = defaults.isEmpty && hosts.isEmpty && forced.isEmpty
