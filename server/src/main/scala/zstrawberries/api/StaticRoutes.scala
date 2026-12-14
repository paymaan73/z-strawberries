// Serves the dashboard: index.html at /, its stylesheet, the icons, and the compiled
// Scala.js file at /dashboard.js.
package zstrawberries.api

import java.io.File
import zio.*
import zio.http.*

object StaticRoutes:
  def routes(dashboardJs: String): Routes[Any, Response] =
    Routes(
      Method.GET / "" -> Handler.fromResource("public/index.html").orDie,
      Method.GET / "favicon.ico" -> Handler.fromResource("public/favicon.ico").orDie,
      Method.GET / "icon.svg" -> Handler.fromResource("public/icon.svg").orDie,
      Method.GET / "dashboard.css" -> Handler.fromResource("public/dashboard.css").orDie,
      Method.GET / "dashboard.js" -> Handler.fromFile(File(dashboardJs)).mapError { _ =>
        Response.notFound(s"$dashboardJs not found: run `sbt dashboard/fastLinkJS` first")
      }
    )
