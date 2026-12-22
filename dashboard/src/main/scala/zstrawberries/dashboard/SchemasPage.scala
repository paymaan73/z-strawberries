// Payload schemas (docs/schemas.md): the list of handlers with their learned schema, and a
// page per handler with its fields (stage, presence, types), the drift seen, the version
// history, the mode, pin and unpin, and the schema as JSON Schema.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zio.json.*
import zstrawberries.model.*

object SchemasApi:
  private def enc(s: String) = scala.scalajs.js.URIUtils.encodeURIComponent(s)
  private def path(h: String) = s"/schemas/${enc(h)}"
  def list: EventStream[Reply[List[SchemaSummary]]] = Http.get("/schemas")
  def view(h: String): EventStream[Reply[SchemaView]] = Http.get(path(h))
  def history(h: String): EventStream[Reply[List[SchemaVersionView]]] =
    Http.get(s"${path(h)}/history")
  def exported(h: String): EventStream[Reply[String]] = Http.text(s"${path(h)}/export")
  def pin(h: String): EventStream[Reply[SchemaView]] =
    Http.post(s"${path(h)}/pin", SchemaPin("pinned on the dashboard").toJson)
  def unpin(h: String): EventStream[Reply[SchemaView]] = Http.post(s"${path(h)}/unpin", "{}")
  def settings(h: String, s: SchemaSettings): EventStream[Reply[SchemaSettings]] =
    Http.put(s"${path(h)}/settings", s.toJson)

object SchemasPage:
  def view: HtmlElement =
    val data = Refresh.load(EventStream.merge(EventStream.unit(),
      EventStream.periodic(5000).mapToUnit))(SchemasApi.list)
    div(
      h1("Payload schemas"),
      p(cls := "lead", "The shape of each handler's payload, learned from the jobs that come " +
        "in: which fields, of which type, how often. Drift (a field missing, a type changed) " +
        "is recorded and can raise a SchemaDrift alert; mode Enforce refuses such payloads. " +
        "Only paths, types and counts are kept, never a value."),
      child <-- Loaded.view(data) { all =>
        if all.isEmpty then p(cls := "empty", "Nothing learned yet: schemas are learned from " +
          "the jobs that are enqueued.")
        else
          table(cls := "jobs-table",
            thead(tr(th("Handler"), th("Mode"), th("Version"), th("Fields"), th("Payloads"),
              th("Drifting fields"), th("Last drift"))),
            tbody(all.map(s => tr(
              td(Router.link(Page.SchemaDetail(s.handler), strong(s.handler))),
              td(s.mode.toString, if s.pinned then span(cls := "pill", " pinned") else emptyNode),
              td(s.version.fold("-")(v => s"v$v")),
              td(s.fields.toString),
              td(s.payloads.toString),
              td(if s.drifting > 0 then strong(cls := "error", s.drifting.toString)
                 else span("0")),
              td(s.lastDriftAt.fold("-")(Format.stamp))
            ))))
      }
    )

  def detail(handler: String): HtmlElement =
    val again = EventBus[Unit]()
    val refresh = () => EventStream.merge(EventStream.unit(), EventStream.periodic(5000).mapToUnit,
      again.events)
    val data = Refresh.load(refresh())(SchemasApi.view(handler))
    val versions = Refresh.load(EventStream.merge(EventStream.unit(), again.events))(
      SchemasApi.history(handler))
    div(
      cls := "schema-page",
      div(cls := "page-head", h1(s"Schema of $handler"),
        Router.link(Page.Schemas, cls := "button", "All schemas")),
      child <-- Loaded.view(data)(v => summary(v, again.writer)),
      child <-- Loaded.view(data)(fields),
      child <-- Loaded.view(data)(drift),
      child <-- Loaded.view(versions)(history),
      exportCard(handler)
    )

  private def summary(v: SchemaView, reload: Observer[Unit]): HtmlElement =
    val mode = Var(v.settings.mode.toString)
    val saves = EventBus[Unit]()
    val pins = EventBus[Boolean]()
    htmlTag("section")(
      cls := "card wide",
      p(
        v.current.fold("Nothing learned yet.")(c =>
          s"Version ${c.version} (${c.source}, ${Format.stamp(c.createdAt)}), " +
            s"${Format.plural(c.fields.size, "field")}. "),
        s"${v.payloads} payloads learned from since the server started, ${v.inWindow} in the " +
          s"window of ${v.settings.window}." +
          (if v.sampledOut > 0 then s" ${v.sampledOut} not learned from (rate limit)." else "") +
          (if v.droppedPaths > 0 then s" ${v.droppedPaths} paths over the limit." else "")),
      Option.when(v.note.nonEmpty)(p(cls := "muted", v.note)).getOrElse(emptyNode),
      div(cls := "actions",
        Field("Mode", "Off, Observe (record and alert) or Enforce (refuse with 422)",
          Field.choice(mode, Val(SchemaMode.values.toList.map(_.toString)), "choose")),
        button(typ := "button", cls := "button primary", "Save mode",
          onClick.mapToUnit --> saves),
        if v.pinned then
          button(typ := "button", cls := "button", "Unpin", onClick.mapTo(false) --> pins)
        else button(typ := "button", cls := "button", "Pin", onClick.mapTo(true) --> pins)
      ),
      saves.events.flatMapSwitch(_ => SchemasApi.settings(v.handler,
        v.settings.copy(mode = SchemaMode.valueOf(mode.now())))) --> {
        case Right(s) => Toast.ok(s"Mode of ${v.handler}: ${s.mode}"); reload.onNext(())
        case Left(e)  => Toast.error(e)
      },
      pins.events.flatMapSwitch(on =>
        if on then SchemasApi.pin(v.handler) else SchemasApi.unpin(v.handler)) --> {
        case Right(x) =>
          Toast.ok(if x.pinned then "Pinned: the schema no longer changes by itself."
                   else "Unpinned: the schema follows the payloads again.")
          reload.onNext(())
        case Left(e) => Toast.error(e)
      }
    )

  private def fields(v: SchemaView): HtmlElement =
    htmlTag("section")(
      cls := "card wide",
      h2("Fields"),
      if v.fields.isEmpty then p(cls := "empty", "No payload seen yet.")
      else
        table(cls := "jobs-table",
          thead(tr(th("Path"), th("Stage"), th("Presence"), th("Types seen"), th("Schema type"),
            th("Required"), th("Nullable"), th("Last seen"))),
          tbody(v.fields.map(f => tr(
            td(code(f.path)),
            td(span(cls := s"pill stage-${f.stage.toString.toLowerCase}", f.stage.toString)),
            td(Format.percent(f.presence)),
            td(f.types.toList.sortBy(-_._2).map((t, n) => s"$t $n").mkString(", ")),
            td(f.schema.fold("-")(s => if s.types.isEmpty then "any" else s.types.mkString(" | "))),
            td(f.schema.fold("-")(s => if s.required then "yes" else "no")),
            td(f.schema.fold("-")(s => if s.nullable then "yes" else "no")),
            td(f.lastSeen.fold("-")(Format.stamp))
          ))))
    )

  private def drift(v: SchemaView): HtmlElement =
    htmlTag("section")(
      cls := "card wide",
      h2("Drift"),
      if v.drift.isEmpty then p(cls := "empty", "No drift seen since the server started.")
      else
        table(cls := "jobs-table",
          thead(tr(th("Kind"), th("Path"), th("Expected"), th("Got"), th("Count"), th("Refused"),
            th("First"), th("Last"))),
          tbody(v.drift.map(d => tr(
            td(d.kind.toString), td(code(d.path)), td(d.expected.mkString(" | ")),
            td(d.got.getOrElse("")), td(d.count.toString), td(d.rejected.toString),
            td(Format.stamp(d.firstAt)), td(Format.stamp(d.lastAt))
          ))))
    )

  private def history(all: List[SchemaVersionView]): HtmlElement =
    htmlTag("section")(
      cls := "card wide",
      h2("Versions"),
      if all.isEmpty then p(cls := "empty", "No version yet.")
      else ul(all.map(h => li(
        strong(s"v${h.schema.version}"),
        s" ${h.schema.source}, ${Format.stamp(h.schema.createdAt)}",
        Option.when(h.schema.note.nonEmpty)(span(cls := "muted", s" - ${h.schema.note}"))
          .getOrElse(emptyNode),
        ul(h.changes.map(c => li(code(c))))
      )))
    )

  private def exportCard(handler: String): HtmlElement =
    val shows = EventBus[Unit]()
    val text = Var(Option.empty[String])
    htmlTag("section")(
      cls := "card wide",
      h2("JSON Schema"),
      p(cls := "muted small", "The current version as JSON Schema (draft 2020-12). Import a " +
        s"document with: z-strawberries schema import $handler FILE"),
      button(typ := "button", cls := "button", "Show", onClick.mapToUnit --> shows),
      shows.events.flatMapSwitch(_ => SchemasApi.exported(handler)) --> {
        case Right(t) => text.set(Some(t))
        case Left(e)  => Toast.error(e)
      },
      child.maybe <-- text.signal.map(_.map(t => pre(cls := "code", t)))
    )
