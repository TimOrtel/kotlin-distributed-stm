package io.github.timortel.stm.raft

fun interface RaftServerFactory {
    fun create(serverId: RaftPeerId, groups: List<RaftGroupConfig>): RaftServer

    fun create(serverId: RaftPeerId, vararg groups: RaftGroupConfig): RaftServer =
        create(serverId, groups.toList())
}
