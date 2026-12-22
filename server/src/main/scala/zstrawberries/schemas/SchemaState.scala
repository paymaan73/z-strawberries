// The schema settings, pins and versions of one project, kept in the project's own log (one
// SchemaChanged entry per change), so a restart and, in a cluster, the next leader keep the
// learned schemas, the pins and the modes. The learner's numbers are not in the log (see
// Learner). Nothing here holds a payload value.
package zstrawberries.schemas

import zio.json.*
import zstrawberries.model.*

enum SchemaChange derives JsonCodec:
  case SettingsSaved(handler: String, settings: SchemaSettings) // handler "*": the project's
  case SettingsRemoved(handler: String)                         // back to the defaults
  case Pinned(handler: String, pinned: Boolean, at: Long)
  case VersionSaved(schema: PayloadSchema)

final case class SchemaState(
    settings: Map[String, SchemaSettings] = Map.empty,
    pinned: Map[String, Long] = Map.empty, // handler -> pinned since
    versions: Map[String, Vector[PayloadSchema]] = Map.empty // oldest first
):
  def applied(change: SchemaChange): SchemaState = change match
    case SchemaChange.SettingsSaved(h, s) => copy(settings = settings.updated(h, s))
    case SchemaChange.SettingsRemoved(h)  => copy(settings = settings - h)
    case SchemaChange.Pinned(h, on, at)   =>
      copy(pinned = if on then pinned.updated(h, at) else pinned - h)
    case SchemaChange.VersionSaved(v) =>
      val old = versions.getOrElse(v.handler, Vector.empty).filterNot(_.version == v.version)
      copy(versions = versions.updated(v.handler, (old :+ v).sortBy(_.version)
        .takeRight(SchemaState.keepVersions)))

  /** The settings that apply to a handler: its own, else the project's, else the defaults. */
  def settingsOf(handler: String): SchemaSettings =
    settings.get(handler).orElse(settings.get(SchemaState.project)).getOrElse(SchemaSettings())

  def current(handler: String): Option[PayloadSchema] = versions.get(handler).flatMap(_.lastOption)

  def isPinned(handler: String): Boolean = pinned.contains(handler)

  def handlers: Set[String] =
    settings.keySet - SchemaState.project ++ pinned.keySet ++ versions.keySet

  /** The state as changes, for a snapshot file. */
  def changes: Iterator[SchemaChange] =
    settings.iterator.map(SchemaChange.SettingsSaved(_, _)) ++
      pinned.iterator.map((h, at) => SchemaChange.Pinned(h, pinned = true, at)) ++
      versions.valuesIterator.flatten.map(SchemaChange.VersionSaved(_))

  def isEmpty: Boolean = settings.isEmpty && pinned.isEmpty && versions.isEmpty

object SchemaState:
  /** The settings name of the whole project. */
  val project = "*"
  /** Versions kept per handler (the oldest are forgotten). */
  val keepVersions = 100
