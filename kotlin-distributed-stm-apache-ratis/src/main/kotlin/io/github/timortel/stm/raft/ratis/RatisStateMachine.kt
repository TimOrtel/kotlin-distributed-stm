package io.github.timortel.stm.raft.ratis

import io.github.timortel.stm.raft.TransactionAccessEntry
import io.github.timortel.stm.raft.TransactionCommit
import org.apache.ratis.proto.RaftProtos
import org.apache.ratis.protocol.Message
import org.apache.ratis.statemachine.TransactionContext
import org.apache.ratis.statemachine.impl.BaseStateMachine
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString
import java.util.UUID
import java.util.concurrent.CompletableFuture

open class RatisStateMachine : BaseStateMachine() {

    internal var commitHandler: ((UUID, Map<String, TransactionAccessEntry>) -> Boolean)? = null

    override fun startTransaction(
        entry: RaftProtos.LogEntryProto?,
        role: RaftProtos.RaftPeerRole?
    ): TransactionContext? {
        return super.startTransaction(entry, role)
    }

    override fun applyTransaction(trx: TransactionContext): CompletableFuture<Message> {
        val entry = trx.logEntry
        updateLastAppliedTermIndex(entry.term, entry.index)

        val payloadBytes = entry.stateMachineLogEntry.logData.toByteArray()
        val commit = TransactionCommit.decodeFromByteArray(payloadBytes)

        val committed = applyCommit(
            transactionId = UUID.fromString(commit.transactionId),
            accessMap = commit.accessMap,
        )

        val replyPayload = byteArrayOf(if (committed) 1 else 0)
        return CompletableFuture.completedFuture(Message.valueOf(ByteString.copyFrom(replyPayload)))
    }

    open fun applyCommit(
        transactionId: UUID,
        accessMap: Map<String, TransactionAccessEntry>,
    ): Boolean =
        commitHandler?.invoke(transactionId, accessMap)
            ?: error("RatisStateMachine is not attached to a RatisRaftServer")
}
