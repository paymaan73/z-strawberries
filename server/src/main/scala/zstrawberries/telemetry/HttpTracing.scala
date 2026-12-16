// A server span per HTTP request, child of the caller's trace (traceparent header). The
// request's handlers run inside it, so a job enqueued by the request joins that trace.
// Probes, metrics, live event streams and dashboard files get no span: they are frequent or
// never end, and carry nothing worth tracing.
package zstrawberries.telemetry

import io.opentelemetry.api.trace.SpanKind
import zio.*
import zio.http.*

object HttpTracing:
  private val untraced =
    Set("livez", "readyz", "metrics", "events", "dashboard.js", "dashboard.css")

  def trace[R](telemetry: Telemetry)(routes: Routes[R, Response]): Routes[R, Response] =
    if !telemetry.enabled then routes
    else
      routes.transform { handle =>
        Handler.fromFunctionZIO[Request] { req =>
          val segments = req.path.segments.toList
          // Scoped per request, as ProjectRoutes.dispatch does for every project request.
          if segments.isEmpty || segments.exists(untraced) || isAsset(segments) then
            ZIO.scoped[R](handle.runZIO(req))
          else
            val parent = telemetry.extract(req.rawHeader(_), req.headers.toList.map(_.headerName))
            val method = req.method.name
            val route  = routeOf(segments)
            val attrs = Telemetry.attrs(
              "http.request.method" -> method,
              "url.path"            -> req.path.encode,
              "http.route"          -> route
            )
            telemetry.span(
              s"$method $route",
              SpanKind.SERVER,
              Some(parent.getOrElse(
                io.opentelemetry.context.Context.root()
              )),
              attrs,
              isError = (_: Cause[Response]) => false
            )(
              ZIO.scoped[R](handle.runZIO(req)).tap(statusOf(telemetry, _)).tapError(statusOf(
                telemetry,
                _
              ))
            )
        }
      }

  private def statusOf(telemetry: Telemetry, response: Response): UIO[Unit] =
    val code = response.status.code
    telemetry.annotate("http.response.status_code", code.toLong) *>
      ZIO.when(code >= 500)(telemetry.markError(s"HTTP $code")).unit

  private def isAsset(segments: List[String]): Boolean =
    segments.lastOption.exists(s => s.endsWith(".png") || s.endsWith(".svg") || s.endsWith(".ico"))

  // A low-cardinality name: ids (UUIDs, numbers, long hex) become {id}, so spans of
  // "GET /jobs/1cf0..." group as "GET /jobs/{id}".
  private[telemetry] def routeOf(segments: List[String]): String =
    segments.map { s =>
      val idLike =
        s.length >= 16 && s.forall(c => c.isLetterOrDigit || c == '-') && s.exists(_.isDigit)
      if idLike || s.forall(_.isDigit) then "{id}" else s
    }.mkString("/", "/", "")
