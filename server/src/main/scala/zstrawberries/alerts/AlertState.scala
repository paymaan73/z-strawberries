// The alert settings and incidents of one project, kept in the project's own log (one
// AlertChanged entry per change), so a restart and, in a cluster, every node and the next
// leader see the same rules, channels and incidents. Channel secrets are stored here as
// given; answers mask them (see Secrets).
package zstrawberries.alerts

import zio.json.*
import zstrawberries.model.*

enum AlertChange derives JsonCodec:
  case RuleSaved(rule: AlertRule)
  case RuleDeleted(id: String)
  case ChannelSaved(channel: AlertChannel)
  case ChannelDeleted(name: String)
  // `cursor`: failures up to this time were counted for the incident's rule, so the next
  // leader does not count them again (see ProjectAlerts).
  case IncidentSaved(incident: Incident, cursor: Long = 0)
  case CursorSaved(ruleId: String, at: Long) // in snapshots: a cursor without its incidents

final case class AlertState(
    rules: Map[String, AlertRule] = Map.empty,
    channels: Map[String, AlertChannel] = Map.empty,
    incidents: Map[String, Incident] = Map.empty,
    cursors: Map[String, Long] = Map.empty // rule id -> failures counted up to (epoch millis)
):
  def applied(change: AlertChange): AlertState = change match
    case AlertChange.RuleSaved(r)      => copy(rules = rules.updated(r.id, r))
    case AlertChange.RuleDeleted(id)   => copy(rules = rules - id, cursors = cursors - id)
    case AlertChange.ChannelSaved(c)   => copy(channels = channels.updated(c.name, c))
    case AlertChange.ChannelDeleted(n) => copy(channels = channels - n)
    case AlertChange.IncidentSaved(i, cursor) =>
      val moved = if cursor > cursors.getOrElse(i.ruleId, 0L) then cursors.updated(i.ruleId, cursor)
                  else cursors
      copy(incidents = AlertState.trim(incidents.updated(i.id, i)), cursors = moved)
    case AlertChange.CursorSaved(id, at) =>
      copy(cursors = cursors.updated(id, at.max(cursors.getOrElse(id, 0L))))

  def open: List[Incident] = incidents.values.filter(_.open).toList.sortBy(-_.openedAt)

  /** Open incidents first, then resolved ones, newest first. */
  def sorted: List[Incident] =
    incidents.values.toList.sortBy(i => (i.resolvedAt.isDefined, -i.openedAt, i.id))

  /** The state as changes, for a snapshot file. */
  def changes: Iterator[AlertChange] =
    rules.valuesIterator.map(AlertChange.RuleSaved(_)) ++
      channels.valuesIterator.map(AlertChange.ChannelSaved(_)) ++
      incidents.valuesIterator.toList.sortBy(_.openedAt).iterator
        .map(AlertChange.IncidentSaved(_)) ++
      cursors.iterator.map((id, at) => AlertChange.CursorSaved(id, at))

  def isEmpty: Boolean = rules.isEmpty && channels.isEmpty && incidents.isEmpty

object AlertState:
  /** Resolved incidents kept for the history; open ones are always kept. */
  val keepResolved = 200

  private def trim(all: Map[String, Incident]): Map[String, Incident] =
    val resolved = all.values.filter(!_.open)
    if resolved.size <= keepResolved then all
    else
      val old = resolved.toList.sortBy(i => (i.resolvedAt.getOrElse(0L), i.id))
        .take(resolved.size - keepResolved).map(_.id)
      all -- old
