package io.github.timortel.stm

import io.github.timortel.stm.raft.StmValue
import kotlinx.serialization.ExperimentalSerializationApi
import kotlinx.serialization.KSerializer
import kotlinx.serialization.protobuf.ProtoBuf

class TSerializable<T> internal constructor(
    id: String,
    initialValue: T,
    val serializer: KSerializer<T>,
) : BasicTVar<T>(id = id, initialValue = initialValue) {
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
 * Replica-side representation for a [TSerializable] created on another node when no [KSerializer] is locally present.
 */
internal class TSerializedPlaceholder(
    id: String,
    initialValue: StmValue.SerializedValue,
) : BasicTVar<StmValue.SerializedValue>(id = id, initialValue = initialValue) {
    override val toStmValue: (StmValue.SerializedValue) -> StmValue = { it }

    override val fromStmValue: (StmValue) -> StmValue.SerializedValue = { stmValue ->
        requireNotNull(stmValue as? StmValue.SerializedValue) {
            "Expected SerializedValue for replicated TVar '$id', got ${stmValue::class}"
        }
    }
}
