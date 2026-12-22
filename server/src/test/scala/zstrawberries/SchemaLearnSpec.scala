// Learned payload schemas as pure logic: reading a payload's shape, promoting paths to a
// schema (observed, candidate, learned, deprecated), following a type change, drift checks,
// and JSON Schema out and in.
package zstrawberries

import zio.json.*
import zio.json.ast.Json
import zio.test.*
import zstrawberries.model.*
import zstrawberries.schemas.*

object SchemaLearnSpec extends ZIOSpecDefault:
  val settings = SchemaSettings(window = 20, minPayloads = 10, deprecateAfter = 20)

  def learner(n: Int = 20) = Learner(n, 200, 0L, maxPerSecond = 0)

  def feed(l: Learner, payloads: Seq[Map[String, String]], from: Long = 1000L): Unit =
    payloads.zipWithIndex.foreach((p, i) => l.observe(Shape.of(p), from + i))

  def user(i: Int) = Map("first_name" -> s"name$i", "last_name" -> "x", "age" -> s"${20 + i}")

  def schema(fields: SchemaField*) =
    PayloadSchema("send_email", 3, fields.toList, SchemaSource.Learned, 0L)

  def spec = suite("payload schemas: learning")(
    test("a payload's shape: values read as JSON, nested paths, arrays, no values kept") {
      val shape = Shape.of(Map(
        "to" -> "sara@example.com", "count" -> "3", "price" -> "4.50", "ok" -> "true",
        "gone" -> "null", "zip" -> "02134", "address" -> """{"city":"Berlin","geo":[1.5,2]}""",
        "items" -> """[{"sku":"a"},{"sku":"b","qty":2}]""", "a.b" -> "x"))
      assertTrue(
        shape("to") == Set("string"), shape("count") == Set("integer"),
        shape("price") == Set("number"), shape("ok") == Set("boolean"),
        shape("gone") == Set("null"), shape("zip") == Set("string"),
        shape("address") == Set("object"), shape("address.city") == Set("string"),
        shape("address.geo[]") == Set("number", "integer"),
        shape("items[]") == Set("object"), shape("items[].sku") == Set("string"),
        shape("items[].qty") == Set("integer"), shape.contains("a\\.b"),
        Paths.parent("items[].sku").contains("items[]"), Paths.parent("items[]").contains("items"),
        Paths.parent("a\\.b").isEmpty,
        !shape.keys.exists(_.contains("Berlin")), !shape.keys.exists(_.contains("sara")))
    },
    test("a map keyed by data, and deep nesting, are not followed") {
      val keyed = (1 to 60).map(i => s""""user$i@example.com":1""").mkString("{", ",", "}")
      val deep  = """{"a":{"b":{"c":{"d":{"e":1}}}}}"""
      val shape = Shape.of(Map("seen" -> keyed, "deep" -> deep))
      assertTrue(shape("seen") == Set("object"), !shape.keys.exists(_.contains("@")),
        shape.contains("deep.a.b.c"), !shape.contains("deep.a.b.c.d"))
    },
    test("promotion: observed, candidate, then learned; required and optional") {
      val l = learner()
      // nick in 18 of 20 payloads, phone in 2
      def one(i: Int) = user(i) ++ Option.when(i % 7 != 0)("nick" -> "n") ++
        Option.when(i == 2 || i == 4)("phone" -> "555")
      feed(l, (1 to 5).map(one))
      val early = l.stats
      val nothingYet = Promotion.fields(early, Nil, settings)
      feed(l, (6 to 20).map(one))
      val later = l.stats
      val fields = Promotion.fields(later, Nil, settings)
      def stage(path: String, st: LearnedStats) =
        Promotion.stage(st, st.paths.find(_.path == path).get, settings, None)
      assertTrue(
        nothingYet.isEmpty, // only 5 payloads: below minPayloads
        stage("first_name", early) == FieldStage.Candidate,
        stage("phone", later) == FieldStage.Observed,
        fields.map(_.path) == List("age", "first_name", "last_name", "nick"),
        fields.find(_.path == "age").get.types == List("integer"),
        fields.find(_.path == "first_name").get.required,
        !fields.find(_.path == "nick").get.required // in 18 of 20: learned, optional
      )
    },
    test("a field not seen for deprecateAfter payloads is deprecated, never removed; it " +
        "comes back when it is seen again") {
      val l = learner()
      feed(l, (1 to 20).map(user))
      val v1 = Promotion.fields(l.stats, Nil, settings)
      feed(l, (21 to 40).map(i => user(i) - "last_name"), 2000L)
      val v2 = Promotion.fields(l.stats, v1, settings)
      feed(l, (41 to 60).map(user), 3000L)
      val v3 = Promotion.fields(l.stats, v2, settings)
      val last2 = v2.find(_.path == "last_name").get
      assertTrue(v1.size == 3, v2.size == 3, last2.deprecated, !last2.required,
        !v3.find(_.path == "last_name").get.deprecated,
        Promotion.changes(v1, v2) == List("~ last_name: deprecated"))
    },
    test("a type change is drift first; when the new type settles, the schema follows") {
      val l = learner()
      feed(l, (1 to 20).map(user))
      val v1 = schema(Promotion.fields(l.stats, Nil, settings)*)
      val bad = Shape.of(user(1).updated("age", "twenty"))
      val problems = Drift.check(bad, v1)
      feed(l, (1 to 5).map(i => user(i).updated("age", "x")), 2000L)
      val mixed = Promotion.fields(l.stats, v1.fields, settings)
      feed(l, (1 to 20).map(i => user(i).updated("age", "x")), 3000L)
      val settled = Promotion.fields(l.stats, v1.fields, settings)
      assertTrue(
        problems == List(SchemaProblem(DriftKind.TypeChanged, "age", List("integer"),
          Some("string"), "field age is string, the schema says integer")),
        mixed == v1.fields, // 5 of 20 strings: not stable, the schema stays
        settled.find(_.path == "age").get.types == List("string"),
        Promotion.changes(v1.fields, settled) == List("~ age: type integer to string"))
    },
    test("drift: missing, null, unexpected (only the top), integers in a number field") {
      val s = schema(SchemaField("to", List("string")), SchemaField("amount", List("number")),
        SchemaField("address", List("object")), SchemaField("address.city", List("string")),
        SchemaField("nick", List("string"), required = false),
        SchemaField("old", List("string"), deprecated = true, required = false),
        SchemaField("items", List("array")), SchemaField("items[]", List("object")))
      val shape = Shape.of(Map("amount" -> "5", "address" -> """{"zip":"1"}""",
        "nick" -> "null", "extra" -> """{"a":1}""", "items" -> "[]"))
      val problems = Drift.check(shape, s)
      assertTrue(
        problems.map(p => p.kind -> p.path).toSet == Set(
          DriftKind.Missing -> "to", DriftKind.Missing -> "address.city",
          DriftKind.NotNullable -> "nick", DriftKind.Unexpected -> "address.zip",
          DriftKind.Unexpected -> "extra"),
        problems.filter(Drift.blocking).size == 3)
    },
    test("JSON Schema: exported as draft 2020-12, and read back to the same fields") {
      val fields = List(SchemaField("address", List("object")),
        SchemaField("address.city", List("string")),
        SchemaField("age", List("integer"), required = false, nullable = true),
        SchemaField("items", List("array")),
        SchemaField("items[]", List("object"), required = false),
        SchemaField("items[].sku", List("string")),
        SchemaField("old", List("string"), required = false, deprecated = true))
      val doc = JsonSchemas.toJsonSchema(PayloadSchema("send_email", 2, fields,
        SchemaSource.Learned, 0L))
      val text = doc.toJson
      val back = JsonSchemas.fields(doc)
      assertTrue(
        text.contains("\"$schema\":\"https://json-schema.org/draft/2020-12/schema\""),
        text.contains("\"type\":[\"integer\",\"null\"]"),
        text.contains("\"required\":[\"address\",\"items\"]"),
        back == Right(fields))
    },
    test("JSON Schema import refuses what it does not support, with the path") {
      def read(s: String) = JsonSchemas.fields(s.fromJson[Json].toOption.get)
      assertTrue(
        read("""{"type":"object","properties":{"a":{"$ref":"#/x"}}}""").left
          .exists(_.contains("a: $ref")),
        read("""{"type":"string"}""").isLeft,
        read("""{"type":"object","properties":{"a":{"type":"text"}}}""").left
          .exists(_.contains("unknown type text")),
        read("""{"type":"object","required":["a"],"properties":{"a":{"anyOf":""" +
          """[{"type":"string"},{"type":"null"}]}}}""") ==
          Right(List(SchemaField("a", List("string"), nullable = true))))
    }
  )
