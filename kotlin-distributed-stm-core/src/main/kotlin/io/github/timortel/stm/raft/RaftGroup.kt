package io.github.timortel.stm.raft

import io.github.timortel.stm.STM
import io.github.timortel.stm.TInt
import io.github.timortel.stm.TVar
import io.github.timortel.stm.internal.Entry
import io.github.timortel.stm.internal.STMTransaction
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import kotlin.contracts.ExperimentalContracts
import kotlin.contracts.InvocationKind
import kotlin.contracts.contract

data class RaftGroup(
    val id: RaftGroupId,
    val peers: List<RaftPeer>,
) {
    private val tVars = ConcurrentHashMap<String, TVar<*>>()

    init {
        require(peers.isNotEmpty()) { "RaftGroup must contain at least one peer" }
        require(peers.distinctBy { it.id }.size == peers.size) {
            "RaftGroup peers must have unique IDs"
        }
    }

    fun newTInt(id: String, initialValue: Int = 0): TInt {
        val tInt = TInt(id = id, initialValue = initialValue)
        val existing = tVars.putIfAbsent(id, tInt)
        require(existing == null) { "TVar with id '$id' already exists in RaftGroup ${this.id}" }
        return tInt
    }

    @OptIn(ExperimentalContracts::class)
    suspend fun <A> atomically(
        transactionId: UUID = UUID.randomUUID(),
        f: STM.() -> A,
    ): A {
        contract {
            callsInPlace(f, InvocationKind.AT_LEAST_ONCE)
        }
        return STMTransaction(this, transactionId).proposeCommit(f)
    }

    internal suspend fun forwardCommitToLeader(
        transactionId: UUID,
        accessMap: Map<String, Entry<Any?>>,
    ): Boolean {
        // TODO: Submit commit data to the Raft group leader.
        return true
    }
}
