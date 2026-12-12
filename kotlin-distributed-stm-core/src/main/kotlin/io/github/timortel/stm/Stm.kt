package io.github.timortel.stm

interface Stm {
    fun newTInt(id: String, initialValue: Int = 0): TInt

    fun <T> TVar<T>.read(): T

    fun <T> TVar<T>.write(value: T)
}
