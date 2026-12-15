// Counts in messages: "1 job", "2 jobs", never "2 job(s)".
package zstrawberries.model

object Words:
  /** "1 job", "3 jobs"; `many` for words whose plural is not the word plus s. */
  def count(n: Long, one: String, many: String = ""): String =
    if n == 1 then s"1 $one" else s"$n ${if many.nonEmpty then many else one + "s"}"

  /** The verb that goes with a count: verb(1, "has", "have") is "has". */
  def verb(n: Long, one: String, many: String): String = if n == 1 then one else many
