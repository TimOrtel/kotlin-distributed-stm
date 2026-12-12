package io.github.timortel.stm.raft

import kotlinx.serialization.ExperimentalSerializationApi
import kotlinx.serialization.Serializable
import kotlinx.serialization.decodeFromByteArray
import kotlinx.serialization.encodeToByteArray
import kotlinx.serialization.protobuf.ProtoBuf

@Serializable
sealed interface StmValue {
    fun toAny(): Any?

    @Serializable
    data class IntValue(val value: Int) : StmValue {
        override fun toAny(): Int = value
    }

    companion object {
        fun fromAny(value: Any?): StmValue = when (value) {
            is Int -> IntValue(value)
            else -> throw IllegalArgumentException("Unsupported STM value type: ${value?.let { it::class }}")
        }
    }
}

@Serializable
data class TransactionAccessEntry(
    val initialValue: StmValue? = null,
    val newValue: StmValue? = null,
) {
    val isCreation: Boolean
        get() = initialValue == null

    val isWrite: Boolean
        get() = newValue != null
}

@Serializable
data class TransactionCommit(
    val transactionId: String,
    val accessMap: Map<String, TransactionAccessEntry>,
) {
    @OptIn(ExperimentalSerializationApi::class)
    fun encodeToByteArray(): ByteArray =
        ProtoBuf.encodeToByteArray(this)

    companion object {
        @OptIn(ExperimentalSerializationApi::class)
        fun decodeFromByteArray(bytes: ByteArray): TransactionCommit =
            ProtoBuf.decodeFromByteArray(bytes)
    }
}
