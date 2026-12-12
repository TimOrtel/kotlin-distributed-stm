package io.github.timortel.stm.raft

import io.github.timortel.stm.Stm
import io.github.timortel.stm.StmEngine
import io.github.timortel.stm.StmEngineImpl
import java.util.UUID

abstract class RaftServer {
    abstract val id: RaftPeerId
    abstract val group: RaftGroup

    val stmEngine: StmEngine = StmEngineImpl(::forwardCommitToLeader)

    abstract suspend fun start()

    abstract suspend fun stop()

    abstract suspend fun addPeer(peer: RaftPeer)

    abstract suspend fun removePeer(peerId: RaftPeerId)

    suspend fun <A> atomically(
        transactionId: UUID = UUID.randomUUID(),
        f: Stm.() -> A,
    ): A = stmEngine.atomically(transactionId, f)

    protected abstract suspend fun forwardCommitToLeader(
        transactionId: UUID,
        accessMap: Map<String, TransactionAccessEntry>,
    ): Boolean
}
