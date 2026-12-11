package io.github.timortel.stm.raft

data class RaftPeer(
    val id: RaftPeerId,
    val host: String,
    val port: Int,
) {
    init {
        require(host.isNotBlank()) { "RaftPeer host must not be blank" }
        require(port in 1..65535) { "RaftPeer port must be in 1..65535, was $port" }
    }

    val address: String
        get() = "$host:$port"
}
