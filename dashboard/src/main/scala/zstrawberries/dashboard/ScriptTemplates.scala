// Starter code for script workers, one set per language. Each one shows the whole protocol:
// the payload as JSON on stdin, progress, a checkpoint, an error code, and a key read from
// the server's environment. They use only the language's standard library.
package zstrawberries.dashboard

import zstrawberries.model.ScriptLanguage

object ScriptTemplates:
  final case class Template(title: String, code: String)

  /** The language's name and the program that runs it. */
  def label(l: ScriptLanguage): String = l match
    case ScriptLanguage.JavaScript => "JavaScript"
    case ScriptLanguage.Python     => "Python"
    case ScriptLanguage.Ruby       => "Ruby"

  def forLanguage(l: ScriptLanguage): List[Template] = l match
    case ScriptLanguage.JavaScript => List(Template("Send an email (example)", jsEmail), Template("Bare start", jsBare))
    case ScriptLanguage.Python     => List(Template("Send an email (example)", pyEmail), Template("Bare start", pyBare))
    case ScriptLanguage.Ruby       => List(Template("Send an email (example)", rbEmail), Template("Bare start", rbBare))

  /** The payload the test panel starts with; it fits the email templates. */
  val samplePayload: List[(String, String)] = List("to" -> "ana@example.com", "subject" -> "Welcome!")

  private val jsEmail =
    """// Sends a welcome email to payload.to. Here it only prints what it would send.
      |// The job's payload comes as JSON on stdin (and in the ZS_PAYLOAD variable).
      |const fs = require("fs");
      |
      |const payload = JSON.parse(fs.readFileSync(0, "utf8") || "{}");
      |// Values saved with "checkpoint:" by an earlier attempt of this job.
      |const saved = JSON.parse(process.env.ZS_CHECKPOINTS || "{}");
      |
      |function main() {
      |  const to = String(payload.to || "").trim();
      |  if (!to) {
      |    // A code that retry rules can match, then a non-zero exit: the attempt failed.
      |    console.log("error_code: missing_to");
      |    console.log("the payload has no 'to' field");
      |    process.exitCode = 1;
      |    return;
      |  }
      |
      |  // Keys of email services come from the server's environment.
      |  const apiKey = process.env.EMAIL_API_KEY || "";
      |  if (!apiKey) console.log("EMAIL_API_KEY is not set; nothing is really sent");
      |
      |  console.log("progress: 20");
      |
      |  if (saved.sent === to) {
      |    // An earlier attempt got this far: do not send twice.
      |    console.log("already sent to " + to);
      |  } else {
      |    const subject = payload.subject || "Welcome!";
      |    console.log("would send '" + subject + "' to " + to);
      |    console.log("checkpoint: sent=" + to);
      |  }
      |
      |  console.log("progress: 100");
      |}
      |
      |main();
      |""".stripMargin

  private val jsBare =
    """// The job's payload comes as JSON on stdin. Exit 0 means the job succeeded.
      |const fs = require("fs");
      |
      |const payload = JSON.parse(fs.readFileSync(0, "utf8") || "{}");
      |
      |console.log("got " + JSON.stringify(payload));
      |console.log("progress: 100");
      |""".stripMargin

  private val pyEmail =
    """# Sends a welcome email to payload["to"]. Here it only prints what it would send.
      |# The job's payload comes as JSON on stdin (and in the ZS_PAYLOAD variable).
      |import json
      |import os
      |import sys
      |
      |
      |def say(line):
      |    # flush, so the server sees each line at once (progress shows while it runs)
      |    print(line, flush=True)
      |
      |
      |payload = json.load(sys.stdin)
      |# Values saved with "checkpoint:" by an earlier attempt of this job.
      |saved = json.loads(os.environ.get("ZS_CHECKPOINTS") or "{}")
      |
      |to = str(payload.get("to", "")).strip()
      |if not to:
      |    # A code that retry rules can match, then a non-zero exit: the attempt failed.
      |    say("error_code: missing_to")
      |    say("the payload has no 'to' field")
      |    sys.exit(1)
      |
      |# Keys of email services come from the server's environment.
      |api_key = os.environ.get("EMAIL_API_KEY", "")
      |if not api_key:
      |    say("EMAIL_API_KEY is not set; nothing is really sent")
      |
      |say("progress: 20")
      |
      |if saved.get("sent") == to:
      |    # An earlier attempt got this far: do not send twice.
      |    say("already sent to " + to)
      |else:
      |    subject = payload.get("subject") or "Welcome!"
      |    say("would send '" + subject + "' to " + to)
      |    say("checkpoint: sent=" + to)
      |
      |say("progress: 100")
      |""".stripMargin

  private val pyBare =
    """# The job's payload comes as JSON on stdin. Exit 0 means the job succeeded.
      |import json
      |import sys
      |
      |payload = json.load(sys.stdin)
      |
      |print("got " + json.dumps(payload), flush=True)
      |print("progress: 100", flush=True)
      |""".stripMargin

  private val rbEmail =
    """# Sends a welcome email to payload["to"]. Here it only prints what it would send.
      |# The job's payload comes as JSON on stdin (and in the ZS_PAYLOAD variable).
      |require "json"
      |
      |# Send each line at once, so progress shows while it runs.
      |$stdout.sync = true
      |
      |payload = JSON.parse($stdin.read)
      |# Values saved with "checkpoint:" by an earlier attempt of this job.
      |saved = JSON.parse(ENV.fetch("ZS_CHECKPOINTS", "{}"))
      |
      |to = payload["to"].to_s.strip
      |if to.empty?
      |  # A code that retry rules can match, then a non-zero exit: the attempt failed.
      |  puts "error_code: missing_to"
      |  puts "the payload has no 'to' field"
      |  exit 1
      |end
      |
      |# Keys of email services come from the server's environment.
      |api_key = ENV.fetch("EMAIL_API_KEY", "")
      |puts "EMAIL_API_KEY is not set; nothing is really sent" if api_key.empty?
      |
      |puts "progress: 20"
      |
      |if saved["sent"] == to
      |  # An earlier attempt got this far: do not send twice.
      |  puts "already sent to #{to}"
      |else
      |  subject = payload["subject"] || "Welcome!"
      |  puts "would send '#{subject}' to #{to}"
      |  puts "checkpoint: sent=#{to}"
      |end
      |
      |puts "progress: 100"
      |""".stripMargin

  private val rbBare =
    """# The job's payload comes as JSON on stdin. Exit 0 means the job succeeded.
      |require "json"
      |
      |$stdout.sync = true
      |payload = JSON.parse($stdin.read)
      |
      |puts "got #{payload.to_json}"
      |puts "progress: 100"
      |""".stripMargin
