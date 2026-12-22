// Compares one payload's shape with a schema (pure): required fields that are missing, a
// type the schema does not take, null where it is not allowed, and fields it does not know
// (information only). A field under an object or array is only missed when its parent is
// there; of a whole unknown object only the top is reported.
package zstrawberries.schemas

import zstrawberries.model.*

object Drift:
  /** Problems that refuse an enqueue in mode Enforce (Unexpected never does). */
  def blocking(p: SchemaProblem): Boolean = p.kind != DriftKind.Unexpected

  def check(shape: Map[String, Set[String]], schema: PayloadSchema): List[SchemaProblem] =
    val fields = schema.fields.map(f => f.path -> f).toMap
    def present(path: Option[String]) = path.forall(shape.contains)
    // An array element ("items[]") is never missed: an empty array is fine.
    val missing = schema.fields.filter(f => f.required && !f.deprecated &&
      !f.path.endsWith("[]") && !shape.contains(f.path) && present(Paths.parent(f.path)))
      .map(f => SchemaProblem(DriftKind.Missing, f.path, f.types,
        message = s"field ${f.path} is missing"))
    val wrong = shape.toList.sortBy(_._1).flatMap { (path, found) =>
      fields.get(path) match
        case Some(f) if f.deprecated => Nil
        case Some(f) =>
          val values = found - Shape.Null
          val types = values.filterNot(Shape.accepts(f.types, _)).toList.sorted.map(t =>
            SchemaProblem(DriftKind.TypeChanged, path, f.types, Some(t),
              s"field $path is $t, the schema says ${f.types.mkString(" or ")}"))
          val nulls = Option.when(found(Shape.Null) && !f.nullable && f.types.nonEmpty)(
            SchemaProblem(DriftKind.NotNullable, path, f.types, Some(Shape.Null),
              s"field $path is null, the schema does not allow null"))
          types ++ nulls
        case None =>
          val parent = Paths.parent(path)
          // Only the top of something unknown, and nothing below a field that is known
          // but has no fields of its own in the schema (an object kept whole).
          val known = parent.forall(p => fields.contains(p) &&
            schema.fields.exists(f => Paths.parent(f.path).contains(p)))
          if known then List(SchemaProblem(DriftKind.Unexpected, path, got = found.headOption,
            message = s"field $path is not in the schema")) else Nil
    }
    missing ++ wrong

  /** The 422 message: which schema, and every problem that refused it. */
  def refusal(handler: String, schema: PayloadSchema, problems: List[SchemaProblem]): String =
    s"the payload does not match the schema of $handler (version ${schema.version}): " +
      problems.map(_.message).mkString("; ")
