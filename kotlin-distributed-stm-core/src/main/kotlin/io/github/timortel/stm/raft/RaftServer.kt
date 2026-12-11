package io.github.timortel.stm.raft

interface RaftServer {
    val id: RaftPeerId
    val group: RaftGroup

    suspend fun start()

    suspend fun stop()
}
