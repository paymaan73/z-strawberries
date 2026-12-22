// Learned payload schemas (docs/schemas.md): the shape z-strawberries learns for each
// handler's payload from the jobs that arrive, its versions, and the drift it sees. Payload
// values are strings; a value's type is what the string holds when read as JSON ("42" is an
// integer, "{...}" an object). Only paths, types and counts are kept, never a value.
package zstrawberries.model

import zio.json.*
import zio.schema.*
import zio.schema.annotation.simpleEnum

/** What the server does with a handler's schema on enqueue. */
@simpleEnum
enum SchemaMode derives JsonCodec, Schema:
  case Off     // nothing is learned or checked
  case Observe // learn, record drift and let alert rules see it (the default)
  case Enforce // as Observe, and refuse a payload that breaks the schema (422)

/** Where a path of a handler's payload stands. */
@simpleEnum
enum FieldStage derives JsonCodec, Schema:
  case Observed   // seen, not (yet) often enough or not with one type
  case Candidate  // often enough with a stable type; learned once enough payloads came in
  case Learned    // part of the current schema
  case Deprecated // in the schema, but not seen for a while (never removed silently)

/** How a schema version came to be. */
@simpleEnum
enum SchemaSource derives JsonCodec, Schema:
  case Learned, Pinned, Edited, Imported

/** What is wrong with a payload, compared with its handler's schema. */
@simpleEnum
enum DriftKind derives JsonCodec, Schema:
  case Missing      // a required field is not there
  case TypeChanged  // a field holds another type than the schema says
  case NotNullable  // a field is null and the schema does not allow null
  case Unexpected   // a field the schema does not know (information only, never refused)

/** One field of a schema. `path` is like `to`, `address.city` or `items[].sku`; `types` are
  * JSON Schema type names (string, integer, number, boolean, object, array; number also
  * takes integers). Empty `types`: any type. */
final case class SchemaField(
    path: String,
    types: List[String] = Nil,
    required: Boolean = true,
    nullable: Boolean = false,
    deprecated: Boolean = false
) derives JsonCodec, Schema

/** One version of a handler's payload schema. */
final case class PayloadSchema(
    handler: String,
    version: Int,
    fields: List[SchemaField],
    source: SchemaSource,
    createdAt: Long,
    note: String = "",
    payloads: Long = 0 // payloads seen when it was learned (0 when made by hand)
) derives JsonCodec, Schema

/** When a field is learned and when it is deprecated, and what is done on enqueue. Saved per
  * handler, or for the whole project with the handler name "*". */
final case class SchemaSettings(
    mode: SchemaMode = SchemaMode.Observe,
    minPresence: Double = 0.8,      // learned when in this share of the window or more
    requiredPresence: Double = 0.99, // and required when in this share or more
    typeStability: Double = 0.95,   // with one type in this share of its values or more
    window: Int = 1000,             // the share is measured over the newest N payloads
    minPayloads: Int = 100,         // nothing is learned before this many payloads
    deprecateAfter: Int = 1000      // deprecated after this many payloads without it
) derives JsonCodec, Schema

/** One path as the learner sees it now. Presence and types are over the window. */
final case class FieldView(
    path: String,
    stage: FieldStage,
    presence: Double,              // 0..1 of the payloads in the window
    seen: Long,                    // payloads with it since the server started
    types: Map[String, Long] = Map.empty, // JSON type -> how often, since the server started
    nullRate: Double = 0,          // 0..1 of its values in the window that were null
    firstSeen: Option[Long] = None,
    lastSeen: Option[Long] = None,
    schema: Option[SchemaField] = None // the field in the current version, if it is in it
) derives JsonCodec, Schema

/** A kind of drift on one path, as seen on this server since it started. */
final case class DriftEvent(
    kind: DriftKind,
    path: String,
    expected: List[String] = Nil,
    got: Option[String] = None,
    firstAt: Long,
    lastAt: Long,
    count: Long,
    rejected: Long = 0 // of `count`: enqueues refused for it (mode Enforce)
) derives JsonCodec, Schema

/** One problem of one payload (in a 422 answer). */
final case class SchemaProblem(
    kind: DriftKind,
    path: String,
    expected: List[String] = Nil,
    got: Option[String] = None,
    message: String = ""
) derives JsonCodec, Schema

/** GET /schemas: one line per handler. */
final case class SchemaSummary(
    handler: String,
    mode: SchemaMode,
    pinned: Boolean,
    version: Option[Int],
    fields: Int,          // fields in the current version (deprecated ones too)
    payloads: Long,       // payloads learned from since the server started
    drifting: Int,        // paths with drift in the newest payloads
    lastDriftAt: Option[Long] = None
) derives JsonCodec, Schema

/** GET /schemas/{handler}: everything the dashboard page shows. */
final case class SchemaView(
    handler: String,
    settings: SchemaSettings,
    ownSettings: Boolean,   // false: the project's or the built-in defaults
    pinned: Boolean,
    enforcing: Boolean,     // mode Enforce and a schema to enforce
    current: Option[PayloadSchema],
    fields: List[FieldView],
    payloads: Long,         // learned from since the server started
    inWindow: Int,
    sampledOut: Long,       // payloads not learned from because of the rate limit
    droppedPaths: Long,     // paths not tracked because of the path limit
    drift: List[DriftEvent],
    versions: Int,
    note: String = ""
) derives JsonCodec, Schema

/** One version with what changed since the version before it. */
final case class SchemaVersionView(schema: PayloadSchema, changes: List[String])
    derives JsonCodec, Schema

/** PUT /schemas/{handler}: a schema written by hand (it is pinned). */
final case class SchemaEdit(fields: List[SchemaField], note: String = "")
    derives JsonCodec, Schema

/** POST /schemas/{handler}/pin. */
final case class SchemaPin(note: String = "") derives JsonCodec, Schema
