// The MCP server: JSON-RPC 2.0 over POST /mcp. initialize, ping, tools/list (write tools
// only in write mode), tools/call, notifications, errors, origin check and API keys.
package zstrawberries

import zio.*
import zio.http.*
import zio.json.*
import zio.json.ast.Json
import zio.test.*
import zstrawberries.AiTestKit.*
import zstrawberries.ai.*
import zstrawberries.api.ApiAuth
import zstrawberries.model.*

object McpSpec extends ZIOSpecDefault:
  def mcp(write: Boolean): ZIO[Scope, Throwable, Mcp] =
    for
      engine <- TestKit.engine(AiTestKit.setup)
      system <- AiTestKit.system(engine)
    yield Mcp(AiTools(system, write), "test")

  def rpc(id: Int, method: String, params: String = "{}"): String =
    s"""{"jsonrpc":"2.0","id":$id,"method":"$method","params":$params}"""

  def post(body: String, headers: (String, String)*): Request =
    headers.foldLeft(Request.post("/mcp", Body.fromString(body)))((r, h) => r.addHeader(h._1, h._2))

  final case class Got(code: Int, json: Json)

  def send(routes: Routes[Client, Response], req: Request): ZIO[Client & Scope, Nothing, Got] =
    routes.runZIO(req).flatMap(r =>
      r.body.asString.orDie.map(t => Got(r.status.code, t.fromJson[Json].getOrElse(Json.Null))))

  def field(json: Json, path: String*): Json =
    path.foldLeft(json)((j, k) =>
      j match
        case o: Json.Obj => o.get(k).getOrElse(Json.Null)
        case Json.Arr(v) => k.toIntOption.flatMap(v.lift).getOrElse(Json.Null)
        case _           => Json.Null
    )

  def toolNames(json: Json): List[String] =
    field(json, "result", "tools") match
      case Json.Arr(v) => v.toList.map(t => field(t, "name")).collect { case Json.Str(n) => n }
      case _           => Nil

  def spec = suite("mcp server")(
    test("initialize answers the protocol version, the tools capability and the server") {
      for
        server <- mcp(write = false)
        replyG <- send(
          server.routes,
          post(rpc(
            1,
            "initialize",
            """{"protocolVersion":"2025-06-18","capabilities":{},""" +
              """"clientInfo":{"name":"t","version":"1"}}""")))
        otherG <-
          send(server.routes, post(rpc(2, "initialize", """{"protocolVersion":"1999-01-01"}""")))
        pingG <- send(server.routes, post(rpc(3, "ping")))
      yield assertTrue(
        replyG.code == 200,
        field(replyG.json, "jsonrpc") == Json.Str("2.0"),
        field(replyG.json, "id") == Json.Num(1),
        field(replyG.json, "result", "protocolVersion") == Json.Str("2025-06-18"),
        field(replyG.json, "result", "capabilities", "tools") != Json.Null,
        field(replyG.json, "result", "serverInfo", "name") == Json.Str("z-strawberries"),
        field(otherG.json, "result", "protocolVersion") == Json.Str(Mcp.versions.head),
        field(pingG.json, "result") == Json.Obj()
      )
    },
    test(
      "a notification gets 202 and no body; an unknown method and bad JSON get JSON-RPC errors") {
      for
        server <- mcp(write = false)
        note <-
          server.routes.runZIO(post("""{"jsonrpc":"2.0","method":"notifications/initialized"}"""))
        unknownG <- send(server.routes, post(rpc(4, "resources/list")))
        badG <- send(server.routes, post("{not json"))
        batchG <- send(server.routes, post("[]"))
        get <- server.routes.runZIO(Request.get("/mcp"))
      yield assertTrue(
        note.status == Status.Accepted,
        field(unknownG.json, "error", "code") == Json.Num(-32601),
        field(badG.json, "error", "code") == Json.Num(-32700),
        field(batchG.json, "error", "code") == Json.Num(-32600),
        get.status == Status.MethodNotAllowed
      )
    },
    test("tools/list offers write tools only in write mode, with schemas and hints") {
      for
        readOnly <- mcp(write = false)
        writing <- mcp(write = true)
        rG <- send(readOnly.routes, post(rpc(5, "tools/list")))
        wG <- send(writing.routes, post(rpc(6, "tools/list")))
        first = field(rG.json, "result", "tools", "0")
      yield assertTrue(
        toolNames(rG.json) == ToolSpecs.read.map(_.name),
        toolNames(rG.json).contains("recent_failures"),
        !toolNames(rG.json).contains("retry_job"),
        toolNames(wG.json).contains("retry_job"),
        toolNames(wG.json).contains("set_quiet"),
        field(first, "inputSchema", "type") == Json.Str("object"),
        field(first, "annotations", "readOnlyHint") == Json.Bool(true),
        field(first, "description") != Json.Null
      )
    },
    test("tools/call answers text content; tool errors are results with isError; unknown tools " +
         "are errors") {
      for
        server <- mcp(write = false)
        okG <- send(
          server.routes,
          post(rpc(7, "tools/call", """{"name":"queue_overview","arguments":{}}""")))
        missingG <- send(
          server.routes,
          post(rpc(8, "tools/call", """{"name":"get_job","arguments":{"job_id":"nope"}}""")))
        unknownG <- send(
          server.routes,
          post(rpc(9, "tools/call", """{"name":"drop_tables","arguments":{}}""")))
        writeG <- send(
          server.routes,
          post(rpc(10, "tools/call", """{"name":"retry_job","arguments":{"job_id":"x"}}""")))
        okText = field(okG.json, "result", "content", "0", "text") match {
          case Json.Str(t) => t; case _ => ""
        }
      yield assertTrue(
        field(okG.json, "result", "isError") == Json.Bool(false),
        field(okG.json, "result", "content", "0", "type") == Json.Str("text"),
        okText.contains("\"payments\""),
        okText.contains("\"emails\""),
        field(missingG.json, "result", "isError") == Json.Bool(true),
        field(unknownG.json, "error", "code") == Json.Num(-32602),
        field(writeG.json, "error", "code") == Json.Num(
          -32602
        ) // not offered while write mode is off
      )
    },
    test("an Origin from another host is refused; a bad protocol version header is a 400") {
      for
        server <- mcp(write = false)
        evil <- server.routes.runZIO(post(
          rpc(1, "ping"),
          "Origin" -> "http://evil.example",
          "Host" -> "zs:8080"))
        local <- server.routes.runZIO(post(
          rpc(1, "ping"),
          "Origin" -> "http://localhost:3000",
          "Host" -> "zs:8080"))
        own <- server.routes.runZIO(post(
          rpc(1, "ping"),
          "Origin" -> "http://zs:8080",
          "Host" -> "zs:8080"))
        old <- server.routes.runZIO(post(rpc(1, "ping"), "MCP-Protocol-Version" -> "1999-01-01"))
      yield assertTrue(
        evil.status == Status.Forbidden,
        local.status == Status.Ok,
        own.status == Status.Ok,
        old.status == Status.BadRequest)
    },
    test("with API keys, /mcp needs a valid Bearer key") {
      for
        server <- mcp(write = false)
        locked = ApiAuth.protect(Set("k1"))(server.routes)
        none <- locked.runZIO(post(rpc(1, "ping")))
        wrong <- locked.runZIO(post(rpc(1, "ping"), "Authorization" -> "Bearer nope"))
        right <- locked.runZIO(post(rpc(1, "ping"), "Authorization" -> "Bearer k1"))
      yield assertTrue(
        none.status == Status.Unauthorized,
        wrong.status == Status.Unauthorized,
        right.status == Status.Ok)
    }
  ).provideSome[Scope](Client.default) @@ TestKit.aspects
