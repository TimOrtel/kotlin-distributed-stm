package io.github.timortel.stm

interface STM {
    fun <T> TVar<T>.read(): T

    fun <T> TVar<T>.write(value: T)
}
