package io.github.timortel.stm

import kotlinx.serialization.KSerializer
import kotlinx.serialization.serializer

interface Stm {
    fun newTByte(id: String, groupId: String, initialValue: Byte = 0): TByte

    fun newTShort(id: String, groupId: String, initialValue: Short = 0): TShort

    fun newTInt(id: String, groupId: String, initialValue: Int = 0): TInt

    fun newTLong(id: String, groupId: String, initialValue: Long = 0L): TLong

    fun newTFloat(id: String, groupId: String, initialValue: Float = 0f): TFloat

    fun newTDouble(id: String, groupId: String, initialValue: Double = 0.0): TDouble

    fun newTBoolean(id: String, groupId: String, initialValue: Boolean = false): TBoolean

    fun newTChar(id: String, groupId: String, initialValue: Char = '\u0000'): TChar

    fun newTString(id: String, groupId: String, initialValue: String = ""): TString

    fun <T> newTSerializable(
        id: String,
        groupId: String,
        initialValue: T,
        serializer: KSerializer<T>,
    ): TSerializable<T>

    fun getTByte(id: String, groupId: String): TByte?

    fun getTShort(id: String, groupId: String): TShort?

    fun getTInt(id: String, groupId: String): TInt?

    fun getTLong(id: String, groupId: String): TLong?

    fun getTFloat(id: String, groupId: String): TFloat?

    fun getTDouble(id: String, groupId: String): TDouble?

    fun getTBoolean(id: String, groupId: String): TBoolean?

    fun getTChar(id: String, groupId: String): TChar?

    fun getTString(id: String, groupId: String): TString?

    fun <T> getTSerializable(
        id: String,
        groupId: String,
        serializer: KSerializer<T>,
    ): TSerializable<T>?

    fun <T> TVar<T>.read(): T

    fun <T> TVar<T>.write(value: T)

    fun retry(): Nothing
}

inline fun <reified T> Stm.newTSerializable(
    id: String,
    groupId: String,
    initialValue: T,
): TSerializable<T> = newTSerializable(id = id, groupId = groupId, initialValue = initialValue, serializer = serializer())

inline fun <reified T> Stm.getTSerializable(
    id: String,
    groupId: String,
): TSerializable<T>? = getTSerializable(id = id, groupId = groupId, serializer = serializer())
