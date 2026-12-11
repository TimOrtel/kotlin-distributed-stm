package io.github.timortel.stm.raft

fun interface RaftServerFactory {
    fun create(serverId: RaftPeerId, group: RaftGroup): RaftServer
}
