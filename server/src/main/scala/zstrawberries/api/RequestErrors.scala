// Turns zio-http's "could not read the request" errors into short messages for people:
// "handler is missing" instead of "Malformed request body failed to decode: .handler(missing)".
package zstrawberries.api

import zio.http.codec.HttpCodecError
import zio.http.codec.HttpCodecError.*

object RequestErrors:
  def explain(error: HttpCodecError): String = error match
    case MalformedBody(details, _)        => body(details)
    case MissingQueryParam("confirm")     => "add ?confirm=<the project's name> to remove a project"
    case MissingQueryParam(name)          => s"the query parameter $name is missing"
    case MissingQueryParams(names) if names.size == 1 => explain(MissingQueryParam(names.head))
    case MissingQueryParams(names)        => s"the query parameters ${names.mkString(", ")} are missing"
    case MalformedQueryParam(name, cause) => query(name, Option(cause.getMessage).getOrElse(cause.toString))
    case UnsupportedContentType(_)        => asJson
    case other                            => other.message

  // zio-schema says where in the JSON it failed and why: ".payload.n(expected string)".
  private val located = """^((?:\.[^.(\[]+|\[\d+\])*)\((.*)\)$""".r

  // What curl -d sends without -H: zio-http finds no codec for that media type.
  private val asJson = "send the body as JSON with Content-Type: application/json"

  private def body(details: String): String =
    details.trim match
      case d if d.startsWith("MediaType") || d.contains("MediaType(") => asJson
      case located("", why) => s"the body is not valid JSON ($why); send one JSON object"
      case located(path, why) =>
        val field = path.stripPrefix(".")
        val key   = field.split('.').lastOption.getOrElse(field)
        why match
          case "missing" => s"$field is missing"
          case "expected string" if isPayload(field) =>
            s"payload values are strings: '$key' is not (put numbers, true and false in quotes)"
          case "expected string" => s"$field must be a string"
          case w if w.startsWith("expected a Long") || w.startsWith("expected an Int") =>
            s"$field must be a whole number"
          case "expected a Boolean" => s"$field must be true or false"
          case "unrecognized string" => s"$field has a value that is not one of the allowed ones (see /docs)"
          case w => s"$field: $w"
      case d if d.contains("Unexpected end of input") => "the body is empty or cut short; send one JSON object"
      case d => s"the body can not be read: $d"

  // payload.n, payloads[3].n, a.payload.n (a race), extra.n (a subscriber)
  private def isPayload(field: String): Boolean =
    field.split('.').dropRight(1).lastOption.exists(p => p == "payload" || p == "extra" || p.startsWith("payloads["))

  // A number or true/false that is not one: say which kind of value is wanted.
  private def query(name: String, cause: String): String =
    val value = """For input string: "(.*)"""".r.findFirstMatchIn(cause).map(_.group(1))
      .getOrElse(cause.split(": ", 2).lastOption.getOrElse(cause))
    name match
      case "limit" | "offset" => s"$name must be a whole number, not '$value'"
      case "running"          => s"$name must be true or false, not '$value'"
      case _                  => s"the query parameter $name can not be read: '$value'"
