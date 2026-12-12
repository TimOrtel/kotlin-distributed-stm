package io.github.timortel.stm

import io.github.timortel.stm.raft.TransactionAccessEntry
import java.util.UUID

interface StmEngine {
    suspend fun <A> atomically(
        transactionId: UUID = UUID.randomUUID(),
        f: Stm.() -> A,
    ): A

    fun applyCommit(
        transactionId: UUID,
        accessMap: Map<String, TransactionAccessEntry>,
    ): Boolean
}
