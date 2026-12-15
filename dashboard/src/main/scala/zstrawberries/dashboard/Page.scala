// The pages of the dashboard and their addresses: the part after # in the URL.
package zstrawberries.dashboard

import scala.scalajs.js.URIUtils.{decodeURIComponent, encodeURIComponent}

enum Page:
  case Overview
  /** The jobs list. "" means "no filter"; the filters are in the address, so a filtered
    * list can be bookmarked or shared: #/jobs?status=Failed&queue=emails */
  case Jobs(queue: String = "", status: String = "")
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

object Page:
  /** "#/jobs/abc" becomes JobDetail("abc"). An unknown address shows the overview. */
  def fromHash(hash: String): Page =
    val (path, query) = hash.stripPrefix("#").stripPrefix("/").span(_ != '?')
    val params = query.stripPrefix("?").split("&").toList.flatMap { pair =>
      pair.split("=", 2) match
        case Array(k, v) => Some(k -> decodeURIComponent(v))
        case _           => None
    }.toMap
    path.split("/").toList match
      case List("jobs")      => Jobs(params.getOrElse("queue", ""), params.getOrElse("status", ""))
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
      case List("import")    => Import(params.getOrElse("handler", ""), params.getOrElse("queue", ""))
      case _                 => Overview

  def toHash(page: Page): String =
    page match
      case Overview         => "#/"
      case Jobs(q, s)       =>
        val query = List("queue" -> q, "status" -> s).filter(_._2.nonEmpty)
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
      case Import(h, q)     =>
        val query = List("handler" -> h, "queue" -> q).filter(_._2.nonEmpty)
          .map((k, v) => s"$k=${encodeURIComponent(v)}")
        "#/import" + (if query.isEmpty then "" else query.mkString("?", "&", ""))
