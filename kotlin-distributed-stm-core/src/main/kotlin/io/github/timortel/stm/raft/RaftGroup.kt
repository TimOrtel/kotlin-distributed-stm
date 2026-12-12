package io.github.timortel.stm.raft

data class RaftGroup(
    val id: RaftGroupId,
    val peers: List<RaftPeer>,
) {
    init {
        require(peers.isNotEmpty()) { "RaftGroup must contain at least one peer" }
        require(peers.distinctBy { it.id }.size == peers.size) {
            "RaftGroup peers must have unique IDs"
        }
    }
}
