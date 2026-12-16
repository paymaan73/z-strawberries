// Serves the dashboard: index.html at /, its stylesheet, the icons, and the compiled
// Scala.js file at /dashboard.js.
package zstrawberries.api

import java.io.File
import zio.*
import zio.http.*

object StaticRoutes:
  def routes(dashboardJs: String): Routes[Any, Response] =
    Routes(
      Method.GET / "" -> fresh(Handler.fromResource("public/index.html").orDie),
      Method.GET / "favicon.ico" -> fresh(Handler.fromResource("public/favicon.ico").orDie),
      Method.GET / "icon.svg" -> fresh(Handler.fromResource("public/icon.svg").orDie),
      Method.GET / "dashboard.css" -> fresh(Handler.fromResource("public/dashboard.css").orDie),
      Method.GET / "eink.css" -> fresh(Handler.fromResource("public/eink.css").orDie),
      Method.GET / "ask.css" -> fresh(Handler.fromResource("public/ask.css").orDie),
      Method.GET / "alerts.css" -> fresh(Handler.fromResource("public/alerts.css").orDie),
      Method.GET / "security.css" -> fresh(Handler.fromResource("public/security.css").orDie),
      Method.GET / "dashboard.js" -> Handler.fromFile(File(dashboardJs)).mapError { _ =>
        Response.notFound(s"$dashboardJs not found: run `sbt dashboard/fastLinkJS` first")
      }.map(_.addHeader(Header.CacheControl.NoCache))
    )

  // Files inside the jar all carry the same old date and an etag made from it and their
  // size, so a browser would keep an old copy for a long time, and an etag could match a
  // changed file of the same size. They are small: send them every time. dashboard.js is
  // a real file with a real date, so the browser only asks whether it changed.
  private def fresh[R](h: Handler[R, Response, Request, Response]): Handler[R, Response, Request, Response] =
    h.map(_.removeHeader(Header.ETag).removeHeader(Header.LastModified).addHeader(Header.CacheControl.NoStore))
