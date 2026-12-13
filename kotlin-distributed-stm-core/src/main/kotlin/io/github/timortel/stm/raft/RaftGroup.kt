package io.github.timortel.stm.raft

import java.util.UUID

data class RaftGroupConfig(
    val id: String,
    val peers: List<RaftPeer>,
) {
    init {
        require(id.isNotBlank()) { "RaftGroup id must not be blank" }
        require(peers.isNotEmpty()) { "RaftGroup must contain at least one peer" }
        require(peers.distinctBy { it.id }.size == peers.size) {
            "RaftGroup peers must have unique IDs"
        }
    }
}

abstract class RaftGroup {
    abstract val id: String
    abstract val peers: List<RaftPeer>

    abstract suspend fun addPeer(peer: RaftPeer)

    abstract suspend fun removePeer(peerId: RaftPeerId)

    abstract suspend fun forwardCommitToLeader(
        transactionId: UUID,
        accessMap: Map<String, TransactionAccessEntry>,
    ): Boolean
}
