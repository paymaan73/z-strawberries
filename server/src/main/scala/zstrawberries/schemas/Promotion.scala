// Turns what the learner saw into schema fields (pure). A path is learned when it is in at
// least `minPresence` of the window, at least `minPayloads` payloads came in, and one type
// (number counting integers) makes up `typeStability` of its values. A learned field is
// required at `requiredPresence`. It is deprecated after `deprecateAfter` payloads without
// it, and learned again if it comes back. When a learned field's values settle on another
// type, the schema follows: the drift alert tells about the change in between.
package zstrawberries.schemas

import zstrawberries.model.*

object Promotion:
  /** The type a path's values settle on in the window, with nullable, if it is stable.
    * None: not stable. Some(Nil): only nulls. */
  def stableTypes(p: PathStats, s: SchemaSettings): Option[(List[String], Boolean)] =
    val values = p.windowTypes - Shape.Null
    val merged =
      if values.contains("number") && values.contains("integer") then
        values - "integer" + ("number" -> (values("number") + values("integer")))
      else values
    val total = merged.values.sum
    val nullable = p.nulls > 0
    if total == 0 then Some(Nil -> nullable)
    else
      val (t, n) = merged.maxBy((t, n) => (n, t))
      Option.when(n.toDouble / total >= s.typeStability)(List(t) -> nullable)

  /** May this path be learned now? (Enough payloads, often enough, one type.) */
  def learnable(stats: LearnedStats, p: PathStats, s: SchemaSettings): Boolean =
    stats.inWindow >= s.minPayloads && often(stats, p, s) && stableTypes(p, s).isDefined

  private def often(stats: LearnedStats, p: PathStats, s: SchemaSettings): Boolean =
    stats.presence(p) >= s.minPresence

  /** A path that has not been seen in the newest `deprecateAfter` payloads. */
  def gone(stats: LearnedStats, p: Option[PathStats], s: SchemaSettings): Boolean =
    stats.seq - p.fold(0L)(_.lastSeq) >= s.deprecateAfter

  def stage(stats: LearnedStats, p: PathStats, s: SchemaSettings,
      field: Option[SchemaField]): FieldStage =
    field match
      case Some(f) if f.deprecated => FieldStage.Deprecated
      case Some(_)                 => FieldStage.Learned
      case None if often(stats, p, s) && stableTypes(p, s).isDefined => FieldStage.Candidate
      case None                    => FieldStage.Observed

  /** The fields the schema should have now, given the current ones (empty: none yet). */
  def fields(stats: LearnedStats, current: List[SchemaField], s: SchemaSettings)
      : List[SchemaField] =
    val byPath = stats.paths.map(p => p.path -> p).toMap
    def learned(p: PathStats): SchemaField =
      val (types, nullable) = stableTypes(p, s).getOrElse(Nil -> false)
      SchemaField(p.path, types, required = stats.presence(p) >= s.requiredPresence, nullable)
    val kept = current.map { f =>
      val p = byPath.get(f.path)
      p.filter(learnable(stats, _, s)) match
        case Some(now) if f.deprecated => learned(now) // came back
        case Some(now) =>
          val fresh = learned(now)
          val types = if fresh.types.forall(t => Shape.accepts(f.types, t)) then f.types
                      else fresh.types // the values settled on another type
          f.copy(types = types, required = f.required || fresh.required,
            nullable = f.nullable || (fresh.nullable && types != f.types))
        case None if !f.deprecated && gone(stats, p, s) =>
          f.copy(required = false, deprecated = true)
        case None => f
    }
    val known = current.map(_.path).toSet
    val added = stats.paths.filter(p => !known(p.path) && learnable(stats, p, s)).map(learned)
    (kept ++ added).sortBy(_.path)

  /** Fields for a pin when nothing is learned yet: every candidate, whatever the count. */
  def candidates(stats: LearnedStats, s: SchemaSettings): List[SchemaField] =
    stats.paths.filter(p => stage(stats, p, s, None) == FieldStage.Candidate).map { p =>
      val (types, nullable) = stableTypes(p, s).getOrElse(Nil -> false)
      SchemaField(p.path, types, required = stats.presence(p) >= s.requiredPresence, nullable)
    }.sortBy(_.path)

  /** What changed from one version's fields to the next, in words. */
  def changes(before: List[SchemaField], after: List[SchemaField]): List[String] =
    val old = before.map(f => f.path -> f).toMap
    val now = after.map(f => f.path -> f).toMap
    def ts(f: SchemaField) = if f.types.isEmpty then "any" else f.types.mkString("|")
    val added = after.filterNot(f => old.contains(f.path)).map(f =>
      s"+ ${f.path} (${ts(f)}${if f.required then ", required" else ""})")
    val removed = before.filterNot(f => now.contains(f.path)).map(f => s"- ${f.path}")
    val changed = after.flatMap(f => old.get(f.path).filter(_ != f).map { o =>
      val what = List(
        Option.when(o.types != f.types)(s"type ${ts(o)} to ${ts(f)}"),
        Option.when(!o.deprecated && f.deprecated)("deprecated"),
        Option.when(o.deprecated && !f.deprecated)("seen again"),
        Option.when(o.required != f.required && !f.deprecated && !o.deprecated)(
          if f.required then "now required" else "now optional"),
        Option.when(o.nullable != f.nullable)(if f.nullable then "may be null" else "not null")
      ).flatten
      s"~ ${f.path}: ${if what.isEmpty then "changed" else what.mkString(", ")}"
    })
    added ++ changed ++ removed
