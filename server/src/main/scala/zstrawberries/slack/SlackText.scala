// The assistant answers in Markdown; Slack writes "mrkdwn": *bold*, <url|text> links, no
// headings. Job ids become links to the dashboard.
package zstrawberries.slack

object SlackText:
  private val uuid = "\\b([0-9a-f]{8})-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\\b".r

  def fromMarkdown(text: String, publicUrl: String, project: String): String =
    val escaped = text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
    val lines = escaped.linesIterator.map { line =>
      val heading = "^#{1,6}\\s+(.*)$".r
      line match
        case heading(t) => s"*${t.trim}*"
        case other      => other.replaceAll("^(\\s*)[-*] ", "$1- ")
    }.mkString("\n")
    val bold = "\\*\\*(.+?)\\*\\*".r.replaceAllIn(lines, m => q(s"*${m.group(1)}*"))
    val links = "\\[([^\\]]+)\\]\\((https?://[^)\\s]+)\\)".r.replaceAllIn(bold, m =>
      q(s"<${m.group(2)}|${m.group(1)}>"))
    // A job id outside code: a link to its page (in code it stays as typed).
    links.split("`", -1).zipWithIndex.map { (part, i) =>
      if i % 2 == 1 then part
      else uuid.replaceAllIn(part, m =>
        q(s"<${jobLink(publicUrl, project, m.matched)}|${m.group(1)}>"))
    }.mkString("`")

  def jobLink(publicUrl: String, project: String, id: String): String =
    val p = if project == "default" then "" else s"?project=${enc(project)}"
    s"$publicUrl/#/jobs/$id$p"

  /** Slack's limit for one text is 40,000 characters; we keep answers well under it. */
  def cut(text: String, max: Int = 3800): String =
    if text.length <= max then text else text.take(max - 30) + "\n... (cut, see the dashboard)"

  private def q(s: String) = java.util.regex.Matcher.quoteReplacement(s)
  private def enc(s: String) = java.net.URLEncoder.encode(s, "UTF-8").replace("+", "%20")
