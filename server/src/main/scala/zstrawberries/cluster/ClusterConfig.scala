// Who is in the cluster. Every node gets the same list and its own id:
//   ZSTRAWBERRIES_CLUSTER = "n1=10.0.0.1:9090:8080,n2=10.0.0.2:9090:8080,n3=10.0.0.3:9090:8080"
//   ZSTRAWBERRIES_NODE_ID = "n1"
// Each entry is id=host:raftPort:httpPort. Raft traffic uses raftPort; the HTTP port is
// where the other nodes forward API requests when this node is the leader.
package zstrawberries.cluster

final case class Peer(id: String, host: String, raftPort: Int, httpPort: Int):
  def raftAddress: String = s"$host:$raftPort"
  def httpUrl: String     = s"http://$host:$httpPort"

final case class ClusterConfig(self: Peer, peers: List[Peer]):
  def peer(id: String): Option[Peer] = peers.find(_.id == id)

object ClusterConfig:
  def parse(nodeId: String, cluster: String): Either[String, ClusterConfig] =
    val entries = cluster.split(',').map(_.trim).filter(_.nonEmpty).toList
    val parsed  = entries.map(parsePeer)
    parsed.collectFirst { case Left(error) => error } match
      case Some(error) => Left(error)
      case None =>
        val peers = parsed.collect { case Right(peer) => peer }
        if peers.map(_.id).distinct.size != peers.size then Left("node ids must be unique")
        else if peers.size < 3 then Left("a cluster needs at least 3 nodes")
        else peers.find(_.id == nodeId)
          .map(ClusterConfig(_, peers))
          .toRight(s"ZSTRAWBERRIES_NODE_ID '$nodeId' is not in ZSTRAWBERRIES_CLUSTER")

  private def parsePeer(entry: String): Either[String, Peer] =
    entry.split('=') match
      case Array(id, address) =>
        address.split(':') match
          case Array(host, raft, http) if raft.toIntOption.isDefined && http.toIntOption.isDefined =>
            Right(Peer(id.trim, host.trim, raft.toInt, http.toInt))
          case _ => Left(s"'$entry' should look like id=host:raftPort:httpPort")
      case _ => Left(s"'$entry' should look like id=host:raftPort:httpPort")
