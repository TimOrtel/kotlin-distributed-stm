package io.github.timortel.stm.raft

import io.github.timortel.stm.Stm
import io.github.timortel.stm.StmEngine
import io.github.timortel.stm.StmEngineImpl
import java.util.UUID

abstract class RaftServer {
    abstract val id: RaftPeerId
    abstract val groups: List<RaftGroup>

    val stmEngine: StmEngine = StmEngineImpl(
        forwardCommitToLeader = ::forwardCommit,
        isValidGroupId = { groupId -> getRaftGroup(groupId) != null },
    )

    abstract suspend fun start()

    abstract suspend fun stop()

    fun getRaftGroup(id: String): RaftGroup? = groups.find { it.id == id }

    suspend fun <A> atomically(
        transactionId: UUID = UUID.randomUUID(),
        f: Stm.() -> A,
    ): A = stmEngine.atomically(transactionId, f)

    protected open suspend fun forwardCommit(
        transactionId: UUID,
        accessMap: Map<String, TransactionAccessEntry>,
    ) {
        val groupIds = accessMap.values.map { it.groupId }
        if (groupIds.size == 1) {
            val groupId = groupIds.single()
            val group = requireNotNull(getRaftGroup(groupId)) { "Unknown RaftGroup '$groupId'" }
            group.forwardCommitToLeader(transactionId, accessMap)
        } else {

        }
    }
}
