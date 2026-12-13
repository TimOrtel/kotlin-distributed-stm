package io.github.timortel.stm

import io.github.timortel.stm.raft.StmValue
import kotlinx.serialization.ExperimentalSerializationApi
import kotlinx.serialization.KSerializer
import kotlinx.serialization.protobuf.ProtoBuf
import java.util.concurrent.atomic.AtomicReference

class TSerializable<T> internal constructor(
    id: String,
    groupId: String,
    initialValue: T,
    val serializer: KSerializer<T>,
) : BasicTVar<T>(id = id, groupId = groupId, initialValue = initialValue) {
    @OptIn(ExperimentalSerializationApi::class)
    override val toStmValue: (T) -> StmValue = { value ->
        StmValue.SerializedValue(ProtoBuf.encodeToByteArray(serializer, value))
    }

    @OptIn(ExperimentalSerializationApi::class)
    override val fromStmValue: (StmValue) -> T = { stmValue ->
        val serialized = requireNotNull(stmValue as? StmValue.SerializedValue) {
            "Expected SerializedValue for TSerializable '$id', got ${stmValue::class}"
        }
        ProtoBuf.decodeFromByteArray(serializer, serialized.bytes)
    }
}

/**
 * Replica-side representation for a [TSerializable] created on another node before a local [KSerializer] is supplied.
 */
internal class TSerializedPlaceholder(
    id: String,
    groupId: String,
    initialValue: StmValue.SerializedValue,
) : BasicTVar<StmValue.SerializedValue>(id = id, groupId = groupId, initialValue = initialValue) {
    private val typedRef = AtomicReference<TSerializable<*>?>(null)

    override val toStmValue: (StmValue.SerializedValue) -> StmValue = { it }

    override val fromStmValue: (StmValue) -> StmValue.SerializedValue = { stmValue ->
        requireNotNull(stmValue as? StmValue.SerializedValue) {
            "Expected SerializedValue for replicated TVar '$id', got ${stmValue::class}"
        }
    }

    @OptIn(ExperimentalSerializationApi::class)
    @Suppress("UNCHECKED_CAST")
    fun <T> getOrCreateTyped(serializer: KSerializer<T>): TSerializable<T> {
        typedRef.get()?.let { existing ->
            require(existing.serializer.descriptor == serializer.descriptor) {
                "TVar '$id' serializer mismatch"
            }
            return existing as TSerializable<T>
        }

        val currentBytes = state.readI()
        val created = TSerializable(
            id = id,
            groupId = groupId,
            initialValue = ProtoBuf.decodeFromByteArray(serializer, currentBytes.bytes),
            serializer = serializer,
        )
        if (typedRef.compareAndSet(null, created)) {
            val latestBytes = state.readI()
            if (latestBytes != currentBytes) {
                created.state.applyWrite(ProtoBuf.decodeFromByteArray(serializer, latestBytes.bytes))
            }
            return created
        }

        val winner = typedRef.get()!!
        require(winner.serializer.descriptor == serializer.descriptor) {
            "TVar '$id' serializer mismatch"
        }
        return winner as TSerializable<T>
    }

    @Suppress("UNCHECKED_CAST")
    fun onApplySerializedWrite(stmValue: StmValue.SerializedValue) {
        state.applyWrite(stmValue)
        val bound = typedRef.get() as? TSerializable<Any?>
        if (bound != null) {
            bound.state.applyWrite(bound.fromStmValue(stmValue))
        }
    }
}
