// Schemas as JSON Schema (draft 2020-12), out and in. A payload's values are strings; the
// JSON Schema describes the payload with every value read as JSON (what the learner sees),
// which its description says. Import takes the common subset: type (a name or a list,
// "null" for nullable), properties, required, items, deprecated, and anyOf/oneOf of types.
// $ref and other keywords that change the shape are refused with a message.
package zstrawberries.schemas

import zio.json.ast.Json
import zstrawberries.model.*

object JsonSchemas:
  val dialect = "https://json-schema.org/draft/2020-12/schema"
  private val known = Shape.types.toSet

  // A tree of paths: the field at a node, its object keys and its array element.
  private final case class Node(field: Option[SchemaField] = None,
      keys: Map[String, Node] = Map.empty, element: Option[Node] = None):
    def put(steps: List[Either[String, Unit]], f: SchemaField): Node = steps match
      case Nil              => copy(field = Some(f))
      case Left(k) :: rest  => copy(keys = keys.updated(k, keys.getOrElse(k, Node()).put(rest, f)))
      case Right(_) :: rest => copy(element = Some(element.getOrElse(Node()).put(rest, f)))

  def toJsonSchema(schema: PayloadSchema): Json =
    val root = schema.fields.foldLeft(Node())((n, f) => n.put(Paths.steps(f.path), f))
    val body = node(root, top = true)
    Json.Obj((List(
      "$schema" -> Json.Str(dialect),
      "title" -> Json.Str(s"${schema.handler} payload, version ${schema.version}"),
      "description" -> Json.Str("The payload of z-strawberries jobs of handler " +
        s"${schema.handler}. Payload values are strings; this schema describes each value " +
        "read as JSON (\"42\" is an integer, \"{...}\" an object)."),
      "x-zs-handler" -> Json.Str(schema.handler),
      "x-zs-version" -> Json.Num(schema.version)
    ) ++ body.fields.toList)*)

  private def node(n: Node, top: Boolean = false): Json.Obj =
    val types = n.field.map(f => f.types ++ Option.when(f.nullable)(Shape.Null)).getOrElse(
      if top || n.keys.nonEmpty then List("object") else if n.element.isDefined then List("array")
      else Nil)
    val typeField = types match
      case Nil      => Nil
      case t :: Nil => List("type" -> Json.Str(t))
      case many     => List("type" -> Json.Arr(many.map(Json.Str(_))*))
    val props = Option.when(n.keys.nonEmpty)(
      "properties" -> Json.Obj(n.keys.toList.sortBy(_._1).map((k, c) => k -> node(c))*))
    val required = n.keys.toList.sortBy(_._1).collect {
      case (k, c) if c.field.exists(f => f.required && !f.deprecated) => Json.Str(k)
    }
    val req = Option.when(required.nonEmpty)("required" -> Json.Arr(required*))
    val items = n.element.map(e => "items" -> node(e))
    val old = Option.when(n.field.exists(_.deprecated))("deprecated" -> Json.Bool(true))
    Json.Obj((typeField ++ props ++ req ++ items ++ old)*)

  /** The fields of a JSON Schema document, or what is wrong with it. */
  def fields(doc: Json): Either[String, List[SchemaField]] =
    doc match
      case root: Json.Obj =>
        for
          ts  <- typesOf(root, "the schema")
          _   <- Either.cond(ts.isEmpty || ts == List("object"), (),
                   "the schema must describe an object (type: object)")
          out <- objectFields(root, Nil, 1)
          _   <- Either.cond(out.nonEmpty, (), "the schema has no properties")
        yield out.sortBy(_.path)
      case _ => Left("a JSON Schema is a JSON object")

  private val refused = List("$ref", "$dynamicRef", "patternProperties", "allOf", "if", "not")

  private def objectFields(o: Json.Obj, at: List[Either[String, Unit]], depth: Int)
      : Either[String, List[SchemaField]] =
    val required = o.get("required") match
      case Some(Json.Arr(names)) => names.collect { case Json.Str(s) => s }.toSet
      case _                     => Set.empty[String]
    o.get("properties") match
      case None => Right(Nil)
      case Some(Json.Obj(props)) =>
        props.toList.foldLeft[Either[String, List[SchemaField]]](Right(Nil)) {
          case (Left(e), _) => Left(e)
          case (Right(acc), (k, v)) =>
            fieldsAt(v, at :+ Left(k), required(k), depth).map(acc ++ _)
        }
      case Some(_) => Left(s"properties of ${where(at)} must be an object")

  private def fieldsAt(json: Json, at: List[Either[String, Unit]], required: Boolean,
      depth: Int): Either[String, List[SchemaField]] =
    val path = Paths.join(at)
    json match
      case Json.Bool(true) => Right(List(SchemaField(path, Nil, required)))
      case o: Json.Obj =>
        for
          _     <- refused.find(o.get(_).isDefined)
                     .fold(Right(()))(k => Left(s"$path: $k is not supported; inline it"))
          _     <- Either.cond(depth <= 10, (), s"$path: nested deeper than 10 levels")
          all   <- typesOf(o, path)
          types  = all.filterNot(_ == Shape.Null)
          own    = SchemaField(path, types, required, nullable = all.contains(Shape.Null),
                     deprecated = o.get("deprecated").contains(Json.Bool(true)))
          below <- objectFields(o, at, depth + 1)
          items <- o.get("items") match
                     case None       => Right(Nil)
                     case Some(item) => fieldsAt(item, at :+ Right(()), required = false, depth + 1)
        yield own :: below ++ items
      case _ => Left(s"$path: a property schema must be an object")

  private def typesOf(o: Json.Obj, where: String): Either[String, List[String]] =
    val direct = o.get("type") match
      case None                => Right(Nil)
      case Some(Json.Str(t))   => Right(List(t))
      case Some(Json.Arr(ts))  =>
        val names = ts.collect { case Json.Str(t) => t }.toList
        Either.cond(names.size == ts.size, names, s"$where: type must be names")
      case Some(_)             => Left(s"$where: type must be a name or a list of names")
    val alternatives = List("anyOf", "oneOf").flatMap(k => o.get(k).toList).flatMap {
      case Json.Arr(options) => options.toList.collect { case Json.Obj(fs) =>
        fs.collectFirst { case ("type", Json.Str(t)) => t } }.flatten
      case _ => Nil
    }
    direct.flatMap { ts =>
      val all = (ts ++ alternatives).distinct
      val bad = all.filterNot(known)
      Either.cond(bad.isEmpty, all, s"$where: unknown type ${bad.mkString(", ")}; use " +
        Shape.types.mkString(", "))
    }

  private def where(at: List[Either[String, Unit]]) =
    if at.isEmpty then "the schema" else Paths.join(at)

  /** Checks fields written by hand: known types, one entry per path, no empty path. */
  def check(fields: List[SchemaField]): Either[String, List[SchemaField]] =
    val paths = fields.map(_.path.trim)
    val twice = paths.diff(paths.distinct).distinct
    val bad = fields.flatMap(_.types).filterNot(t => known(t) && t != Shape.Null).distinct
    if fields.isEmpty then Left("a schema needs at least one field")
    else if paths.exists(_.isEmpty) then Left("every field needs a path")
    else if twice.nonEmpty then Left(s"fields given twice: ${twice.mkString(", ")}")
    else if bad.nonEmpty then
      Left(s"unknown type ${bad.mkString(", ")}; use ${Shape.types.filterNot(_ == "null")
        .mkString(", ")} (and nullable for null)")
    else Right(fields.map(f => f.copy(path = f.path.trim, types = f.types.distinct)).sortBy(_.path))
