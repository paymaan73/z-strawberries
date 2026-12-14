// API keys: without a key the API answers 401; with one (header or dashboard cookie) it works.
package zstrawberries

import zio.*
import zio.http.*
import zio.test.*
import zstrawberries.api.{ApiAuth, ApiRoutes}
import zstrawberries.engine.*

object ApiAuthSpec extends ZIOSpecDefault:
  val setup = Setup(List(TestKit.queue("q")), Nil, Nil)

  def status(routes: Routes[Any, Response], request: Request) =
    routes.runZIO(request).map(_.status.code)

  val queues = Request.get("/queues")

  def spec = suite("api keys")(
    test("with keys, a request needs a valid key as a Bearer token or in the cookie") {
      for
        engine  <- TestKit.engine(setup)
        routes   = ApiAuth.protect(Set("k1", "k2"))(ApiRoutes.routes(engine))
        none    <- status(routes, queues)
        wrong   <- status(routes, queues.addHeader("Authorization", "Bearer nope"))
        bearer  <- status(routes, queues.addHeader("Authorization", "Bearer k2"))
        cookie  <- status(routes, queues.addHeader("Cookie", s"theme=dark; ${ApiAuth.cookieName}=k1"))
      yield assertTrue(none == 401, wrong == 401, bearer == 200, cookie == 200)
    },
    test("with no keys configured the API is open") {
      for
        engine <- TestKit.engine(setup)
        open   <- status(ApiAuth.protect(Set.empty)(ApiRoutes.routes(engine)), queues)
      yield assertTrue(open == 200)
    }
  )
