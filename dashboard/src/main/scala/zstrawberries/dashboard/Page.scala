// The pages of the dashboard and their addresses: the part after # in the URL.
package zstrawberries.dashboard

enum Page:
  case Overview
  case Jobs
  case JobDetail(id: String)
  case Topics
  case Scheduled
  case Enqueue

object Page:
  /** "#/jobs/abc" becomes JobDetail("abc"). An unknown address shows the overview. */
  def fromHash(hash: String): Page =
    hash.stripPrefix("#").stripPrefix("/").split("/").toList match
      case List("jobs")      => Jobs
      case List("jobs", id)  => JobDetail(id)
      case List("topics")    => Topics
      case List("scheduled") => Scheduled
      case List("enqueue")   => Enqueue
      case _                 => Overview

  def toHash(page: Page): String =
    page match
      case Overview      => "#/"
      case Jobs          => "#/jobs"
      case JobDetail(id) => s"#/jobs/$id"
      case Topics        => "#/topics"
      case Scheduled     => "#/scheduled"
      case Enqueue       => "#/enqueue"
