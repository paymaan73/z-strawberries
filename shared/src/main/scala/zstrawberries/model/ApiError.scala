// The errors the HTTP API can answer with; each one maps to one HTTP status code.
package zstrawberries.model

import zio.json.*
import zio.schema.*

sealed trait ApiError:
  def message: String

object ApiError:
  final case class NotFound(message: String) extends ApiError derives JsonCodec, Schema
  /** `jobId`: the job that holds a unique key, when that is the conflict. */
  final case class Conflict(message: String, jobId: Option[String] = None) extends ApiError
      derives JsonCodec, Schema
  final case class BadRequest(message: String) extends ApiError derives JsonCodec, Schema
  final case class Rejected(message: String) extends ApiError derives JsonCodec, Schema
  /** 422: the payload breaks its handler's enforced schema (docs/schemas.md). */
  final case class Invalid(message: String, problems: List[SchemaProblem] = Nil)
      extends ApiError derives JsonCodec, Schema
