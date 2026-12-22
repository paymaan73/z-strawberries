// `z-strawberries schema ...`: the learned payload schemas of a project (docs/schemas.md):
// fields and drift, versions, pin, mode, and JSON Schema export and import.
package zstrawberries.cli

import zio.*
import zio.json.*
import zio.json.ast.Json
import zstrawberries.model.*

object SchemaCli:
  val usage: String =
    """|  schema                                      every handler's schema: mode, version, drift
       |  schema show HANDLER                         fields with stage, presence and types, and
       |                                              the drift seen
       |  schema history HANDLER                      versions, newest first, with what changed
       |  schema pin HANDLER [--note TEXT]            freeze the schema
       |  schema unpin HANDLER                        let it follow the payloads again
       |  schema mode HANDLER off|observe|enforce     what an enqueue does (HANDLER * for the
       |                                              whole project); enforce refuses (422) a
       |                                              payload that breaks a learned schema
       |  schema export HANDLER [--version N]         the schema as JSON Schema (draft 2020-12)
       |  schema import HANDLER FILE [--enforce]      a JSON Schema file as the new, pinned
       |                                              version (--enforce: and mode enforce)
       |  schema edit HANDLER FILE                    fields from a JSON file ({"fields": [...]})
       |                                              as the new, pinned version"""

  def run(api: CliApi, words: List[String], o: Map[String, String], json: Boolean,
      flags: Set[String], read: String => IO[CliError, String]): IO[CliError, String] =
    def raw(text: IO[CliError, String])(pretty: String => IO[CliError, String]) =
      if json then text else text.flatMap(pretty)
    def path(h: String) = s"/schemas/${enc(h)}"
    words match
      case Nil | "list" :: Nil =>
        raw(api.get("/schemas"))(t => api.as[List[SchemaSummary]](t).map(list))
      case "show" :: h :: Nil =>
        raw(api.get(path(h)))(t => api.as[SchemaView](t).map(show))
      case "history" :: h :: Nil =>
        raw(api.get(s"${path(h)}/history"))(t => api.as[List[SchemaVersionView]](t).map(history))
      case "pin" :: h :: Nil =>
        raw(api.post(s"${path(h)}/pin", SchemaPin(o.getOrElse("note", "")).toJson))(t =>
          api.as[SchemaView](t).map(v =>
            s"schema of $h pinned at version ${v.current.fold("?")(_.version.toString)}"))
      case "unpin" :: h :: Nil =>
        raw(api.post(s"${path(h)}/unpin"))(t => api.as[SchemaView](t).map(_ =>
          s"schema of $h unpinned: it follows the payloads again"))
      case "mode" :: h :: m :: Nil =>
        modeOf(m) match
          case None => ZIO.fail(CliError(s"mode is off, observe or enforce, not '$m'", 2))
          case Some(mode) =>
            for
              now <- if h == "*" then ZIO.succeed(SchemaSettings())
                     else api.get(path(h)).flatMap(api.as[SchemaView]).map(_.settings)
              out <- raw(api.put(s"${path(h)}/settings", now.copy(mode = mode).toJson))(t =>
                       api.as[SchemaSettings](t).map(s => s"schema mode of $h: ${s.mode}"))
            yield out
      case "export" :: h :: Nil =>
        val v = o.get("version").fold("")(n => s"?version=${enc(n)}")
        api.get(s"${path(h)}/export$v")
      case "import" :: h :: file :: Nil =>
        for
          text <- read(file)
          _    <- ZIO.fromEither(text.fromJson[Json])
                    .mapError(e => CliError(s"$file is not JSON: $e", 2))
          view <- api.post(s"${path(h)}/import", text)
          more <- ZIO.when(flags.contains("enforce") || o.contains("enforce"))(
                    api.as[SchemaView](view).flatMap(v => api.put(s"${path(h)}/settings",
                      v.settings.copy(mode = SchemaMode.Enforce).toJson)))
          out  <- if json then ZIO.succeed(view)
                  else api.as[SchemaView](view).map(v =>
                    s"schema of $h imported as version " +
                      s"${v.current.fold("?")(_.version.toString)} " +
                      s"(pinned)${if more.isDefined then "; mode Enforce" else ""}")
        yield out
      case "edit" :: h :: file :: Nil =>
        for
          text <- read(file)
          edit <- ZIO.fromEither(text.fromJson[SchemaEdit])
                    .mapError(e => CliError(s"$file is not a schema ({\"fields\": [...]}): $e", 2))
          out  <- raw(api.put(path(h), edit.toJson))(t => api.as[SchemaView](t).map(v =>
                    s"schema of $h saved as version ${v.current.fold("?")(_.version.toString)} " +
                      "(pinned)"))
        yield out
      case _ =>
        ZIO.fail(CliError(s"schema: missing or extra arguments; usage:\n$usage", 2))

  private def modeOf(s: String): Option[SchemaMode] =
    SchemaMode.values.find(_.toString.equalsIgnoreCase(s))

  def list(all: List[SchemaSummary]): String =
    if all.isEmpty then "no schemas yet: they are learned from the jobs that come in"
    else Table.render(
      List("HANDLER", "MODE", "VERSION", "FIELDS", "PAYLOADS", "DRIFTING", "PINNED"),
      all.map(s => List(s.handler, s.mode.toString, s.version.fold("-")(v => s"v$v"),
        s.fields.toString, s.payloads.toString, s.drifting.toString,
        if s.pinned then "yes" else "")))

  def show(v: SchemaView): String =
    val head = s"${v.handler}: mode ${v.settings.mode}" +
      v.current.fold(", nothing learned yet")(c => s", version ${c.version} (${c.source})") +
      (if v.pinned then ", pinned" else "") +
      s"; ${v.payloads} payloads learned from, ${v.inWindow} in the window"
    val fields = Table.render(List("PATH", "STAGE", "PRESENCE", "TYPES", "REQUIRED", "NULLABLE"),
      v.fields.map(f => List(f.path, f.stage.toString, f"${f.presence * 100}%.0f%%",
        f.schema.map(s => if s.types.isEmpty then "any" else s.types.mkString("|"))
          .getOrElse(f.types.toList.sortBy(-_._2).map(_._1).mkString("|")),
        f.schema.fold("")(s => if s.required then "yes" else "no"),
        f.schema.fold("")(s => if s.nullable then "yes" else "no"))))
    val drift =
      if v.drift.isEmpty then "No drift seen."
      else "Drift\n" + Table.render(List("KIND", "PATH", "COUNT", "REFUSED", "LAST"),
        v.drift.map(d => List(d.kind.toString, d.path, d.count.toString, d.rejected.toString,
          Table.date(d.lastAt))))
    List(head, Option.when(v.note.nonEmpty)(v.note).getOrElse(""), fields, "", drift)
      .filter(_.nonEmpty).mkString("\n")

  def history(all: List[SchemaVersionView]): String =
    if all.isEmpty then "no versions yet"
    else all.map { h =>
      val s = h.schema
      (s"v${s.version}  ${Table.date(s.createdAt)}  ${s.source}" +
        (if s.note.nonEmpty then s"  ${s.note}" else "")) +:
        h.changes.map("  " + _)
    }.map(_.mkString("\n")).mkString("\n\n")

  private def enc(s: String) = java.net.URLEncoder.encode(s, "UTF-8").replace("+", "%20")
