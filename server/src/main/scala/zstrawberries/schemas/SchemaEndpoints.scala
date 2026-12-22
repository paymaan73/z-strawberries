// The payload schema API of a project, described as data (OpenAPI is generated from it with
// the rest of Endpoints). Export and import carry a JSON Schema document of any shape, so
// they are plain routes (SchemaRoutes) and documented here with a text body.
package zstrawberries.schemas

import zio.http.*
import zio.http.codec.*
import zio.http.endpoint.*
import zstrawberries.api.RequestErrors
import zstrawberries.model.*
import zstrawberries.model.ApiError.*

object SchemaEndpoints:
  private val notFound   = HttpCodec.error[NotFound](Status.NotFound)
  private val badRequest = HttpCodec.error[BadRequest](Status.BadRequest)
  private val conflict   = HttpCodec.error[Conflict](Status.Conflict)

  private val unreadable: HttpCodec[HttpCodecType.ResponseType, HttpCodecError] =
    HttpCodec.error[BadRequest](Status.BadRequest)
      .transform[HttpCodecError](b => HttpCodecError.CustomError("BadRequest", b.message))(e =>
        BadRequest(RequestErrors.explain(e)))

  private def endpoint[A](route: RoutePattern[A]) = Endpoint(route).outCodecError(unreadable)

  val list =
    endpoint(Method.GET / "schemas")
      .out[List[SchemaSummary]]
      ?? Doc.p("Every handler with a learned schema, settings or payloads seen: its mode, " +
        "current version, fields and recent drift.")

  val get =
    endpoint(Method.GET / "schemas" / string("handler"))
      .out[SchemaView]
      .outErrors[ApiError](notFound, badRequest)
      ?? Doc.p("One handler's schema: settings, current version, every path with its stage " +
        "(Observed, Candidate, Learned, Deprecated), presence and types, and the drift seen " +
        "since the server started. Values are never kept, only paths, types and counts.")

  val history =
    endpoint(Method.GET / "schemas" / string("handler") / "history")
      .out[List[SchemaVersionView]]
      .outErrors[ApiError](notFound, badRequest)
      ?? Doc.p("The schema's versions, newest first, each with what changed.")

  val exportSchema =
    endpoint(Method.GET / "schemas" / string("handler") / "export")
      .query(HttpCodec.query[Int]("version").optional)
      .out[String]
      .outErrors[ApiError](notFound, badRequest)
      ?? Doc.p("The current version (or `version`) as a JSON Schema (draft 2020-12) document.")

  val importSchema =
    endpoint(Method.POST / "schemas" / string("handler") / "import")
      .in[String]
      .out[SchemaView]
      .outErrors[ApiError](notFound, badRequest, conflict)
      ?? Doc.p("Make a JSON Schema (draft 2020-12) document the handler's new, pinned version, " +
        "so mode Enforce works from the first job. 400 when the document uses what is not " +
        "supported ($ref, allOf, ...); 409 while a cluster is being upgraded.")

  val edit =
    endpoint(Method.PUT / "schemas" / string("handler"))
      .in[SchemaEdit]
      .out[SchemaView]
      .outErrors[ApiError](notFound, badRequest, conflict)
      ?? Doc.p("Write the schema by hand: a new, pinned version with these fields.")

  val pin =
    endpoint(Method.POST / "schemas" / string("handler") / "pin")
      .in[SchemaPin]
      .out[SchemaView]
      .outErrors[ApiError](notFound, conflict)
      ?? Doc.p("Freeze the schema: it no longer changes by itself. With nothing learned yet, " +
        "the candidates seen so far become version 1 (409 when there are none).")

  val unpin =
    endpoint(Method.POST / "schemas" / string("handler") / "unpin")
      .out[SchemaView]
      .outErrors[ApiError](notFound, conflict)
      ?? Doc.p("Let the schema follow the payloads again.")

  val saveSettings =
    endpoint(Method.PUT / "schemas" / string("handler") / "settings")
      .in[SchemaSettings]
      .out[SchemaSettings]
      .outErrors[ApiError](notFound, badRequest, conflict)
      ?? Doc.p("The mode (Off, Observe, Enforce) and learning thresholds of one handler, or of " +
        "the whole project with the handler name *. Enforce refuses payloads only once a " +
        "schema is learned or pinned.")

  val removeSettings =
    endpoint(Method.DELETE / "schemas" / string("handler") / "settings")
      .out[SchemaSettings]
      .outErrors[ApiError](badRequest, conflict)
      ?? Doc.p("Forget a handler's own settings: the project's (or the built-in) ones apply. " +
        "Answers the settings that apply now.")

  val all = List(list, get, history, exportSchema, importSchema, edit, pin, unpin, saveSettings,
    removeSettings)
