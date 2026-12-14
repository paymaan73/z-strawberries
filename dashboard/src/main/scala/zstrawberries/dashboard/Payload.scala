// Reads the payload JSON typed into a form. Jobs and events carry a Map[String, String],
// so numbers and booleans are accepted too and kept as text: {"count": 8} -> count = "8".
package zstrawberries.dashboard

import zio.json.*
import zio.json.ast.Json

object Payload:
  def parse(text: String): Reply[Map[String, String]] =
    if text.trim.isEmpty then Right(Map.empty)
    else
      text.fromJson[Map[String, Json]]
        .map(_.map((name, value) => name -> plain(value)))
        .left.map(_ => "the payload must be a JSON object, like {\"count\": \"8\"}")

  private def plain(value: Json): String =
    value match
      case Json.Str(text) => text
      case other          => other.toJson
