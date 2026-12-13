package io.github.timortel.stm.raft

import kotlinx.serialization.ExperimentalSerializationApi
import kotlinx.serialization.Serializable
import kotlinx.serialization.decodeFromByteArray
import kotlinx.serialization.encodeToByteArray
import kotlinx.serialization.protobuf.ProtoBuf

@Serializable
sealed interface StmValue {
    @Serializable
    data class ByteValue(val value: Byte) : StmValue

    @Serializable
    data class ShortValue(val value: Short) : StmValue

    @Serializable
    data class IntValue(val value: Int) : StmValue

    @Serializable
    data class LongValue(val value: Long) : StmValue

    @Serializable
    data class FloatValue(val value: Float) : StmValue

    @Serializable
    data class DoubleValue(val value: Double) : StmValue

    @Serializable
    data class BooleanValue(val value: Boolean) : StmValue

    @Serializable
    data class CharValue(val value: Char) : StmValue

    @Serializable
    data class StringValue(val value: String) : StmValue

    @Serializable
    data class SerializedValue(val bytes: ByteArray) : StmValue {
        override fun equals(other: Any?): Boolean {
            if (this === other) return true
            if (other !is SerializedValue) return false
            return bytes.contentEquals(other.bytes)
        }

        override fun hashCode(): Int = bytes.contentHashCode()
    }
}

@Serializable
data class TransactionAccessEntry(
    val groupId: String,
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
