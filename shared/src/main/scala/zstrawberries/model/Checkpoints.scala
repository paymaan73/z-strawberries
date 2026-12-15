// Saved progress in the order people expect: "row 2" before "row 10".
package zstrawberries.model

object Checkpoints:
  /** The saved values sorted by key, numbers in a key compared as numbers. */
  def inOrder(saved: Map[String, String]): List[(String, String)] =
    saved.toList.sortWith((a, b) => before(a._1, b._1))

  /** Natural order: "row 9" < "row 10" < "rows". */
  def before(a: String, b: String): Boolean =
    val x = parts(a)
    val y = parts(b)
    x.zip(y).collectFirst { case (p, q) if p != q => less(p, q) }.getOrElse(x.size < y.size)

  private def parts(key: String): List[String] =
    "\\d+|\\D+".r.findAllIn(key).toList

  private def less(p: String, q: String): Boolean =
    (p.headOption.exists(_.isDigit), q.headOption.exists(_.isDigit)) match
      case (true, true) =>
        val (a, b) = (p.dropWhile(_ == '0'), q.dropWhile(_ == '0'))
        if a.length != b.length then a.length < b.length else a < b
      case _ => p < q
