package io.github.timortel.stm

import kotlinx.serialization.KSerializer
import kotlinx.serialization.serializer

interface Stm {
    fun newTByte(id: String, initialValue: Byte = 0): TByte

    fun newTShort(id: String, initialValue: Short = 0): TShort

    fun newTInt(id: String, initialValue: Int = 0): TInt

    fun newTLong(id: String, initialValue: Long = 0L): TLong

    fun newTFloat(id: String, initialValue: Float = 0f): TFloat

    fun newTDouble(id: String, initialValue: Double = 0.0): TDouble

    fun newTBoolean(id: String, initialValue: Boolean = false): TBoolean

    fun newTChar(id: String, initialValue: Char = '\u0000'): TChar

    fun newTString(id: String, initialValue: String = ""): TString

    fun <T> newTSerializable(
        id: String,
        initialValue: T,
        serializer: KSerializer<T>,
    ): TSerializable<T>

    fun getTByte(id: String): TByte?

    fun getTShort(id: String): TShort?

    fun getTInt(id: String): TInt?

    fun getTLong(id: String): TLong?

    fun getTFloat(id: String): TFloat?

    fun getTDouble(id: String): TDouble?

    fun getTBoolean(id: String): TBoolean?

    fun getTChar(id: String): TChar?

    fun getTString(id: String): TString?

    fun <T> getTSerializable(
        id: String,
        serializer: KSerializer<T>,
    ): TSerializable<T>?

    fun <T> TVar<T>.read(): T

    fun <T> TVar<T>.write(value: T)

    fun retry(): Nothing
}

inline fun <reified T> Stm.newTSerializable(
    id: String,
    initialValue: T,
): TSerializable<T> = newTSerializable(id = id, initialValue = initialValue, serializer = serializer())

inline fun <reified T> Stm.getTSerializable(
    id: String,
): TSerializable<T>? = getTSerializable(id = id, serializer = serializer())
