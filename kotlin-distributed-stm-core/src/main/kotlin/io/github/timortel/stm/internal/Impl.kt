package io.github.timortel.stm.internal

import io.github.timortel.stm.STM
import io.github.timortel.stm.TInt
import io.github.timortel.stm.TVar
import io.github.timortel.stm.raft.RaftGroup
import kotlinx.coroutines.suspendCancellableCoroutine
import java.util.UUID
import java.util.concurrent.atomic.AtomicReference
import kotlin.contracts.ExperimentalContracts
import kotlin.contracts.InvocationKind
import kotlin.contracts.contract
import kotlin.coroutines.Continuation
import kotlin.coroutines.resume
import kotlin.random.Random

/*
Heavily based on arrow-kt STM implementation: https://github.com/arrow-kt/arrow/blob/cf5933928bb97d027ab07de00a27a81db58e53d0/arrow-libs/fx/arrow-fx-stm/src/commonMain/kotlin/arrow/fx/stm/internal/Impl.kt
 */

internal class Entry<A>(
    var initialVal: A,
    var newVal: Any?,
) {
    fun isWrite(): Boolean = newVal !== NoChange

    fun update(a: A) {
        newVal = a
    }

    @Suppress("UNCHECKED_CAST")
    fun read(): A = if (newVal === NoChange) initialVal else newVal as A

    companion object {
        val NotPresent = Any()
        val NoChange = Any()
    }
}

internal class TVarState<A>(initialValue: A) {
    private val ref = AtomicReference<Any?>(initialValue)

    internal val _value: Any?
        get() = ref.get()

    internal val id: Long = Random.nextLong()

    private val waiting = AtomicReference<List<STMTransaction>>(emptyList())

    @Suppress("UNCHECKED_CAST")
    internal fun readI(): A = ref.get() as A

    internal fun registerWaiting(trans: STMTransaction, expected: A): Boolean {
        if (_value !== expected) {
            trans.getCont()?.resume(Unit)
            return false
        }
        waiting.updateAndGet { it + trans }
        return if (_value !== expected) {
            removeWaiting(trans)
            trans.getCont()?.resume(Unit)
            false
        } else {
            true
        }
    }

    internal fun removeWaiting(trans: STMTransaction) {
        waiting.updateAndGet { list -> list.filter { it !== trans } }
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

internal class STMFrame(
    private val parent: STMFrame? = null,
) : STM {

    internal val accessMap = HashMap<TVar<Any?>, Entry<Any?>>()

    private fun readVar(v: TVar<Any?>): Any? =
        accessMap[v]?.read() ?: parent?.readVar(v) ?: Entry.NotPresent

    /**
     * First checks if we have already read this variable, if not it reads it and stores the result.
     */
    @Suppress("UNCHECKED_CAST")
    override fun <T> TVar<T>.read(): T {
        val tvar = this as TVar<Any?>
        return when (val r = readVar(tvar)) {
            Entry.NotPresent -> tvar.state.readI().also { accessMap[tvar] = Entry(it, Entry.NoChange) } as T
            else -> r as T
        }
    }

    /**
     * Add a write to the write set.
     *
     * If we have not seen this variable before we add a read which stores it in the read set as well.
     */
    @Suppress("UNCHECKED_CAST")
    override fun <T> TVar<T>.write(value: T) {
        val tvar = this as TVar<Any?>
        accessMap[tvar]?.update(value) ?: tvar.state.readI().let { accessMap[tvar] = Entry(it, value) }
    }

    internal fun validate(): Boolean =
        accessMap.all { (tv, entry) -> tv.state._value === entry.initialVal }

    internal fun mergeReads(other: STMFrame) {
        accessMap.putAll(other.accessMap.filter { (_, e) -> e.isWrite().not() })
    }

    internal fun merge(other: STMFrame) {
        accessMap.putAll(other.accessMap)
    }
}

/**
 * In some special cases it is possible to detect if a STM transaction blocks indefinitely so we can
 * abort here.
 */
class BlockedIndefinitely : Throwable("Transaction blocked indefinitely")

class RetryException : Throwable()

/**
 * Wrapper for a running transaction.
 *
 * Keeps the continuation that [TVar]s use to resume this transaction.
 */
internal class STMTransaction(
    private val raftGroup: RaftGroup,
    val id: UUID = UUID.randomUUID(),
) {
    private val cont = AtomicReference<Continuation<Unit>?>(null)

    /**
     * Any one resumption is enough, because we enqueue on all read variables this might be called multiple times.
     */
    fun getCont(): Continuation<Unit>? = cont.getAndSet(null)

    @OptIn(ExperimentalContracts::class)
    suspend fun <A> proposeCommit(f: STM.() -> A): A {
        contract {
            callsInPlace(f, InvocationKind.AT_LEAST_ONCE)
        }
        loop@ while (true) {
            val frame = STMFrame()
            try {
                val res = frame.f()

                if (frame.validate()) {
                    if (frame.accessMap.isEmpty() || forwardCommitToLeader(frame.accessMap)) {
                        return res
                    }
                }
            } catch (_: RetryException) {
                if (frame.accessMap.isEmpty()) throw BlockedIndefinitely()

                val registered = mutableListOf<TVar<Any?>>()
                suspendCancellableCoroutine<Unit> susp@{ k ->
                    cont.set(k)

                    frame.accessMap
                        .forEach { (tv, entry) ->
                            if (tv.state.registerWaiting(this, entry.initialVal)) registered.add(tv)
                            else return@susp
                        }
                }
                registered.forEach { it.state.removeWaiting(this) }
            } catch (e: Throwable) {
                if (frame.validate()) throw e
            }
        }
    }

    private suspend fun forwardCommitToLeader(accessMap: Map<TVar<Any?>, Entry<Any?>>): Boolean =
        raftGroup.forwardCommitToLeader(
            transactionId = id,
            accessMap = accessMap.mapKeys { (tv, _) -> tv.id },
        )
}
