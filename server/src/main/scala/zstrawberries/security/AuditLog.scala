// The audit log as the server uses it: `record` hands an entry to a writer fiber and returns
// at once, so a request never waits for the disk or for Raft; the writer appends batches to
// the store and retries until they are in (in a cluster during an upgrade: until every node
// knows audit records). Reading filters the chain, newest first.
package zstrawberries.security

import zio.*
import zstrawberries.model.{AuditPage, AuditRecord}

final case class AuditFilter(
    actor: Option[String] = None,
    action: Option[String] = None,  // an action or its start: "jobs." finds every job action
    project: Option[String] = None,
    result: Option[String] = None,
    from: Option[Long] = None,
    to: Option[Long] = None,
    text: Option[String] = None,    // in the target, path, detail or request id
    before: Option[Long] = None,    // only records older than this sequence number (paging)
    limit: Int = 100
):
  def keeps(r: AuditRecord): Boolean =
    actor.forall(a => r.actor.equalsIgnoreCase(a)) &&
      action.forall(a => r.action == a || (a.endsWith(".") && r.action.startsWith(a))) &&
      project.forall(_ == r.project) &&
      result.forall(_.equalsIgnoreCase(r.result)) &&
      from.forall(r.at >= _) && to.forall(r.at < _) &&
      before.forall(r.seq < _) &&
      text.forall { t =>
        val l = t.toLowerCase
        List(r.target, r.path, r.detail, r.requestId).exists(_.toLowerCase.contains(l))
      }

final class AuditLog private (store: SecurityStore, queue: Queue[AuditRecord],
    pending: Ref[Int]):
  /** Queues an entry for the chain. A full queue (the store is down for long) drops it,
    * loudly: the server log says so. */
  def record(entry: AuditRecord): UIO[Unit] =
    pending.update(_ + 1) *> queue.offer(entry).flatMap { added =>
      ZIO.unless(added)(pending.update(_ - 1) *>
        ZIO.logError(s"audit log: queue full, dropped ${entry.action} by ${entry.actor}")).unit
    }

  /** Waits until every queued entry is in the store (tests, shutdown). */
  def flush: UIO[Unit] =
    pending.get.repeat(Schedule.recurUntil[Int](_ == 0) && Schedule.spaced(20.millis))
      .timeout(15.seconds).unit

  def query(filter: AuditFilter): UIO[AuditPage] =
    store.state.map { s =>
      val matching = s.audit.reverseIterator.filter(filter.keeps).toVector
      AuditPage(matching.take(filter.limit.max(1).min(1000)).toList, matching.size, s.audit.size,
        s.audit.headOption.map(_.seq).getOrElse(0L), s.audit.lastOption.map(_.seq).getOrElse(0L))
    }

  /** Every kept record that matches, oldest first (for export). */
  def all(filter: AuditFilter): UIO[Vector[AuditRecord]] =
    store.state.map(_.audit.filter(filter.keeps))

  private def writer: UIO[Nothing] =
    queue.takeBetween(1, 500).flatMap { batch =>
      store.audit(batch)
        .tapError(e => ZIO.logWarning(s"audit log: could not write ${batch.size} record(s), " +
          s"retrying: ${Option(e.getMessage).getOrElse(e.toString)}"))
        .retry(Schedule.exponential(100.millis).whileOutput(_ < 5.seconds)
          .andThen(Schedule.spaced(5.seconds)))
        .ignore *> pending.update(_ - batch.size)
    }.forever

object AuditLog:
  def make(store: SecurityStore, capacity: Int = 100000): ZIO[Scope, Nothing, AuditLog] =
    for
      q   <- Queue.dropping[AuditRecord](capacity)
      p   <- Ref.make(0)
      log  = AuditLog(store, q, p)
      _   <- log.writer.forkScoped
    yield log
