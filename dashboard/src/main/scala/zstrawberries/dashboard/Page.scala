// The pages of the dashboard and their addresses: the part after # in the URL.
package zstrawberries.dashboard

import scala.scalajs.js.URIUtils.{decodeURIComponent, encodeURIComponent}

enum Page:
  case Overview
  /** The jobs list. "" means "no filter"; the filters are in the address, so a filtered
    * list can be bookmarked or shared: #/jobs?status=Failed&queue=emails. `batch` is a batch
    * id: only the jobs of that batch (#/jobs?batch=batch-1a2b3c4d). */
  case Jobs(queue: String = "", status: String = "", batch: String = "")
  case JobDetail(id: String)
  case Topics
  case TopicDetail(name: String)
  case Scheduled
  case Enqueue
  case Console
  case Backups
  case Projects
  /** Script workers: job handlers written in JavaScript, Python or Ruby. */
  case Workers
  /** One script worker in the editor: #/workers/send-welcome, or #/workers/new. */
  case Worker(name: String)
  /** Many jobs from a CSV or JSON file. The handler (and queue) can be chosen in advance:
    * #/import?handler=send_welcome */
  case Import(handler: String = "", queue: String = "")
  /** Copy jobs in from Sidekiq, Bull, Resque or any job system that keeps them in Redis. */
  case Migrate
  /** The batches: the jobs of one file import (or other bulk enqueue), followed as a whole. */
  case Batches
  /** One batch: #/batches/batch-1a2b3c4d. */
  case Batch(id: String)
  /** The jobs that used the most CPU and memory. */
  case Usage
  /** Questions in plain language to the built-in assistant, and its business context. */
  case Ask
  /** What runs right now, in every project and on every node. */
  case Busy
  /** The cluster's nodes: ready, draining, what each leads and runs. */
  case Cluster
  /** Alert rules, channels and incidents of the project. */
  case Alerts
  /** Circuit breakers per host the project's jobs call. */
  case Circuits
  /** The learned payload schemas of the project's handlers. */
  case Schemas
  /** One handler's schema: #/schemas/send_email. */
  case SchemaDetail(handler: String)
  /** Failed attempts grouped by job kind, error class and message: #/errors?status=open. */
  case Errors(status: String = "open")
  /** One error group: #/errors/3f2a9c1d0e4b5a67. */
  case ErrorDetail(id: String)
  /** API keys, SSO users and audit settings (admins of the organization). */
  case Admin
  /** The audit log: who did what, when, from where. */
  case Audit
  /** An address the dashboard does not know (a typo, an old bookmark). */
  case NotFound(address: String)

object Page:
  /** "#/jobs/abc" becomes JobDetail("abc"). "#/" and "" are the overview; any other
    * unknown address is NotFound, so a typo does not look like a working link. */
  def fromHash(hash: String): Page =
    val (path, query) = hash.stripPrefix("#").stripPrefix("/").span(_ != '?')
    val params = query.stripPrefix("?").split("&").toList.flatMap { pair =>
      pair.split("=", 2) match
        case Array(k, v) => Some(k -> Project.decode(v))
        case _           => None
    }.toMap
    path.split("/").toList match
      case List("jobs")      =>
        Jobs(params.getOrElse("queue", ""), params.getOrElse("status", ""), params.getOrElse("batch", ""))
      case List("jobs", id)  => JobDetail(id)
      case List("topics")    => Topics
      case List("topics", n) => TopicDetail(decodeURIComponent(n))
      case List("scheduled") => Scheduled
      case List("new")       => Enqueue
      case List("console")   => Console
      case List("backup")    => Backups
      case List("projects")  => Projects
      case List("enqueue")   => Enqueue
      case List("workers")   => Workers
      case List("workers", "new") => Worker("")
      case List("workers", n) => Worker(decodeURIComponent(n))
      case List("migrate")   => Migrate
      case List("batches")   => Batches
      case List("batches", id) => Batch(decodeURIComponent(id))
      case List("usage")     => Usage
      case List("ask")       => Ask
      case List("busy")      => Busy
      case List("cluster")   => Cluster
      case List("alerts")    => Alerts
      case List("circuits")  => Circuits
      case List("schemas")   => Schemas
      case List("schemas", h) => SchemaDetail(decodeURIComponent(h))
      case List("errors")    => Errors(params.getOrElse("status", "open"))
      case List("errors", id) => ErrorDetail(decodeURIComponent(id))
      case List("admin")     => Admin
      case List("audit")     => Audit
      case List("import")    => Import(params.getOrElse("handler", ""), params.getOrElse("queue", ""))
      case Nil | List("")    => Overview
      case _                 => NotFound(path)

  def toHash(page: Page): String =
    page match
      case Overview         => "#/"
      case Jobs(q, s, b)    =>
        val query = List("queue" -> q, "status" -> s, "batch" -> b).filter(_._2.nonEmpty)
          .map((k, v) => s"$k=${encodeURIComponent(v)}")
        "#/jobs" + (if query.isEmpty then "" else query.mkString("?", "&", ""))
      case JobDetail(id)    => s"#/jobs/$id"
      case Topics           => "#/topics"
      case TopicDetail(n)   => s"#/topics/${encodeURIComponent(n)}"
      case Scheduled        => "#/scheduled"
      case Enqueue          => "#/new"
      case Console          => "#/console"
      case Backups          => "#/backup"
      case Projects         => "#/projects"
      case Workers          => "#/workers"
      case Worker("")       => "#/workers/new"
      case Worker(n)        => s"#/workers/${encodeURIComponent(n)}"
      case Migrate          => "#/migrate"
      case Batches          => "#/batches"
      case Batch(id)        => s"#/batches/${encodeURIComponent(id)}"
      case Usage            => "#/usage"
      case Ask              => "#/ask"
      case Busy             => "#/busy"
      case Cluster          => "#/cluster"
      case Alerts           => "#/alerts"
      case Circuits         => "#/circuits"
      case Schemas          => "#/schemas"
      case SchemaDetail(h)  => s"#/schemas/${encodeURIComponent(h)}"
      case Errors("open")   => "#/errors"
      case Errors(st)       => s"#/errors?status=${encodeURIComponent(st)}"
      case ErrorDetail(id)  => s"#/errors/${encodeURIComponent(id)}"
      case Admin            => "#/admin"
      case Audit            => "#/audit"
      case NotFound(path)   => s"#/$path"
      case Import(h, q)     =>
        val query = List("handler" -> h, "queue" -> q).filter(_._2.nonEmpty)
          .map((k, v) => s"$k=${encodeURIComponent(v)}")
        "#/import" + (if query.isEmpty then "" else query.mkString("?", "&", ""))

  /** The project named in an address (`project=shop` in its query), if any. */
  def projectOf(hash: String): Option[String] =
    hash.dropWhile(_ != '?').stripPrefix("?").split("&").toList.collectFirst {
      case pair if pair.startsWith("project=") => Project.decode(pair.drop("project=".length)).trim
    }.filter(_.nonEmpty)

  /** The address of a page in a project: the project is in it (except the built-in one), so
    * a copied link opens the same job in a browser that shows another project. */
  def address(page: Page, project: String): String =
    val hash = toHash(page)
    if project == Project.builtIn then hash
    else hash + (if hash.contains('?') then "&" else "?") + s"project=${encodeURIComponent(project)}"
