// The shape of one payload: every path it has with the JSON type(s) found there, never a
// value. A payload is a map of strings; each string is read as JSON when it looks like JSON
// ("42" an integer, "true" a boolean, "{...}" an object), else it is a string. Objects and
// arrays are followed down to `maxDepth`; an object with more than `maxKeys` keys (a map
// keyed by data, like emails) is kept as one object, so keys that are data are not tracked.
package zstrawberries.schemas

import zio.json.*
import zio.json.ast.Json

object Shape:
  /** JSON Schema type names, in a fixed order (their index is used by the learner). */
  val types: Vector[String] =
    Vector("null", "boolean", "integer", "number", "string", "object", "array")
  val Null = "null"

  final case class Limits(maxDepth: Int = 4, maxPaths: Int = 200, maxKeys: Int = 50,
      maxKeyLength: Int = 64)

  private val integer = "-?(0|[1-9][0-9]*)".r
  private val number  = "-?(0|[1-9][0-9]*)(\\.[0-9]+)?([eE][+-]?[0-9]+)?".r

  /** path -> the types found there (more than one only under an array). */
  def of(payload: Map[String, String], limits: Limits = Limits()): Map[String, Set[String]] =
    val out = scala.collection.mutable.LinkedHashMap.empty[String, Set[String]]
    def add(path: String, t: String): Boolean =
      if out.contains(path) then { out(path) = out(path) + t; true }
      else if out.size >= limits.maxPaths then false
      else { out(path) = Set(t); true }
    def walk(path: String, json: Json, depth: Int): Unit =
      val t = typeOf(json)
      if add(path, t) && depth < limits.maxDepth then json match
        case Json.Obj(fields) if fields.size <= limits.maxKeys =>
          fields.foreach((k, v) =>
            if k.nonEmpty && k.length <= limits.maxKeyLength then
              walk(Paths.child(path, k), v, depth + 1))
        case Json.Arr(items) => items.foreach(walk(Paths.element(path), _, depth + 1))
        case _               => ()
    payload.toList.sortBy(_._1).foreach { (k, v) =>
      if k.nonEmpty && k.length <= limits.maxKeyLength then
        val path = Paths.escape(k)
        read(v) match
          case Some(json) => walk(path, json, 1)
          case None       => add(path, valueType(v))
    }
    out.toMap

  /** The type of one payload value (a string), without following objects and arrays. */
  def valueType(v: String): String =
    if v == "null" then "null"
    else if v == "true" || v == "false" then "boolean"
    else if v.nonEmpty && (v.head == '-' || v.head.isDigit) then
      if integer.matches(v) then "integer" else if number.matches(v) then "number" else "string"
    else if v.nonEmpty && (v.head == '{' || v.head == '[') then
      read(v).fold("string")(typeOf)
    else "string"

  // An object or array value, read as JSON; None for everything else.
  private def read(v: String): Option[Json] =
    if v.isEmpty || (v.head != '{' && v.head != '[') then None
    else v.fromJson[Json].toOption.filter(j => j.isInstanceOf[Json.Obj] || j.isInstanceOf[Json.Arr])

  def typeOf(json: Json): String = json match
    case Json.Null    => "null"
    case Json.Bool(_) => "boolean"
    case Json.Num(n)  => if n.scale == 0 then "integer" else "number"
    case Json.Str(_)  => "string"
    case Json.Obj(_)  => "object"
    case Json.Arr(_)  => "array"

  /** Does a schema type take a value of type `t`? (number takes integer too.) */
  def accepts(types: List[String], t: String): Boolean =
    types.isEmpty || types.contains(t) || (t == "integer" && types.contains("number"))

/** Paths: segments joined with ".", array elements as "[]". A key with ".", "[", "]" or "\"
  * in it has those escaped with "\", so every path splits back into its keys. */
object Paths:
  def escape(key: String): String =
    key.flatMap(c => if c == '.' || c == '[' || c == ']' || c == '\\' then s"\\$c" else c.toString)

  def child(parent: String, key: String): String = s"$parent.${escape(key)}"
  def element(parent: String): String = s"$parent[]"

  /** The path one level up, or None for a top-level field. */
  def parent(path: String): Option[String] =
    if path.endsWith("[]") && !path.endsWith("\\[]") then Some(path.dropRight(2))
    else
      var i = path.length - 1
      var found = -1
      while i >= 0 && found < 0 do
        if path(i) == '.' && !escaped(path, i) then found = i
        i -= 1
      Option.when(found >= 0)(path.take(found))

  private def escaped(s: String, at: Int): Boolean =
    var n = 0
    var i = at - 1
    while i >= 0 && s(i) == '\\' do { n += 1; i -= 1 }
    n % 2 == 1

  /** The steps of a path: Left(key) for an object key, Right(()) for "[]". */
  def steps(path: String): List[Either[String, Unit]] =
    val out = List.newBuilder[Either[String, Unit]]
    val key = StringBuilder()
    var started = false
    var i = 0
    def flush(): Unit = if started then { out += Left(key.result()); key.clear(); started = false }
    while i < path.length do
      val c = path(i)
      if c == '\\' && i + 1 < path.length then { key += path(i + 1); started = true; i += 2 }
      else if c == '.' then { flush(); i += 1 }
      else if c == '[' && path.startsWith("[]", i) then { flush(); out += Right(()); i += 2 }
      else { key += c; started = true; i += 1 }
    flush()
    out.result()

  /** A path from its steps (the inverse of `steps`). */
  def join(steps: List[Either[String, Unit]]): String =
    steps.foldLeft("") {
      case ("", Left(k))   => escape(k)
      case (p, Left(k))    => child(p, k)
      case (p, Right(_))   => element(p)
    }
