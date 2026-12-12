package io.github.timortel.stm.internal

import io.github.timortel.stm.TInt
import io.github.timortel.stm.TVar
import java.util.concurrent.atomic.AtomicReference
import kotlin.coroutines.Continuation
import kotlin.coroutines.resume
import kotlin.random.Random

/*
Heavily based on arrow-kt STM implementation: https://github.com/arrow-kt/arrow/blob/cf5933928bb97d027ab07de00a27a81db58e53d0/arrow-libs/fx/arrow-fx-stm/src/commonMain/kotlin/arrow/fx/stm/internal/Impl.kt
 */

internal interface Waiter {
    fun getCont(): Continuation<Unit>?
}

internal class TVarState<A>(initialValue: A) {
    private val ref = AtomicReference<Any?>(initialValue)

    internal val _value: Any?
        get() = ref.get()

    internal val id: Long = Random.nextLong()

    private val waiting = AtomicReference<List<Waiter>>(emptyList())

    @Suppress("UNCHECKED_CAST")
    internal fun readI(): A = ref.get() as A

    internal fun applyWrite(newValue: A) {
        ref.set(newValue)
        notifyWaiting()
    }

    internal fun registerWaiting(waiter: Waiter, expected: A): Boolean {
        if (_value !== expected) {
            waiter.getCont()?.resume(Unit)
            return false
        }
        waiting.updateAndGet { it + waiter }
        return if (_value !== expected) {
            removeWaiting(waiter)
            waiter.getCont()?.resume(Unit)
            false
        } else {
            true
        }
    }

    internal fun removeWaiting(waiter: Waiter) {
        waiting.updateAndGet { list -> list.filter { it !== waiter } }
    }

    internal fun notifyWaiting() {
        waiting.getAndSet(emptyList()).forEach { it.getCont()?.resume(Unit) }
    }
}

@Suppress("UNCHECKED_CAST")
internal val <T> TVar<T>.state: TVarState<T>
    get() = when (this) {
        is TInt -> state as TVarState<T>
        else -> error("Unsupported TVar implementation: ${this::class}")
    }

/**
 * In some special cases it is possible to detect if a STM transaction blocks indefinitely so we can
 * abort here.
 */
class BlockedIndefinitely : Throwable("Transaction blocked indefinitely")

class RetryException : Throwable()
