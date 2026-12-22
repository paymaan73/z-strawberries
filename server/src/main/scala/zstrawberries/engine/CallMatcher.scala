// Which recorded call answers a call a replay makes (docs/replay.md, "Matching"). A call
// matches a recorded call when kind, method, target and body are all equal (the key of
// RecordedCall: for HTTP method + URL + body, for SQL execute/query + statement with white
// space collapsed + parameters). Each recorded call answers at most once. In this order:
//
//   1. the next unused call of the last attempt, if it matches (InOrder);
//   2. else the first unused matching call of the last attempt (OutOfOrder);
//   3. else the first unused matching call of an earlier attempt, newest attempt first
//      (EarlierAttempt);
//   4. else none: the call is blocked (or run live, when allowed).
//
// Calls made by undos are never used. A pure value: the replay keeps it in a Ref.
package zstrawberries.engine

import zstrawberries.model.*

final case class CallMatcher(
    last: Vector[RecordedCall],    // the calls of the last attempt, in order
    earlier: Vector[RecordedCall], // the calls of earlier attempts, newest attempt first
    used: Set[Int] = Set.empty,    // by RecordedCall.n
    cursor: Int = 0                // in `last`: where the next call in order is looked for
):
  /** The recorded call for this key and how it matched, with the matcher after it. */
  def take(key: String): (Option[(RecordedCall, CallMatch)], CallMatcher) =
    val next = last.indices.drop(cursor).find(i => !used(last(i).n))
    next.filter(i => last(i).key == key) match
      case Some(i) => (Some(last(i) -> CallMatch.InOrder), use(last(i), i))
      case None =>
        last.indices.find(i => !used(last(i).n) && last(i).key == key) match
          case Some(i) => (Some(last(i) -> CallMatch.OutOfOrder), use(last(i), i))
          case None =>
            earlier.find(c => !used(c.n) && c.key == key) match
              case Some(c) => (Some(c -> CallMatch.EarlierAttempt), copy(used = used + c.n))
              case None    => (None, this)

  private def use(call: RecordedCall, i: Int): CallMatcher =
    copy(used = used + call.n, cursor = if i >= cursor then i + 1 else cursor)

  /** For a call that matched nothing: the unused recorded call of the last attempt it most
    * likely stands for (same kind, method and target, else the next one in order of the same
    * kind), to show the two side by side. */
  def nearest(kind: String, method: String, target: String): Option[RecordedCall] =
    last.find(c => !used(c.n) && c.kind == kind && c.method == method && c.target == target)
      .orElse(last.drop(cursor).find(c => !used(c.n) && c.kind == kind))

  /** The calls of the last attempt that were not used. */
  def missing: List[RecordedCall] = last.filterNot(c => used(c.n)).toList

object CallMatcher:
  /** A matcher over a job's recorded calls (undo calls left out). */
  def of(calls: List[RecordedCall]): CallMatcher =
    // Calls recorded before 0.15 kept their URL as it was: redact it like a replay does.
    val usable = calls.filterNot(_.undo).sortBy(_.n).map(c =>
      if c.kind == "http" then c.copy(target = Redact.text(c.target)) else c)
    usable.map(_.attempt).maxOption match
      case None => CallMatcher(Vector.empty, Vector.empty)
      case Some(top) =>
        val (last, before) = usable.partition(_.attempt == top)
        val earlier = before.groupBy(_.attempt).toVector.sortBy(-_._1).flatMap(_._2.sortBy(_.n))
        CallMatcher(last.toVector, earlier)

  /** The attempt the replay follows: the highest recorded one. */
  def lastAttempt(calls: List[RecordedCall]): Option[Int] =
    calls.filterNot(_.undo).map(_.attempt).maxOption
