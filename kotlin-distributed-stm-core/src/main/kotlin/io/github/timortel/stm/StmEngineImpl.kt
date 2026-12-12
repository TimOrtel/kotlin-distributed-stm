package io.github.timortel.stm

import io.github.timortel.stm.internal.BlockedIndefinitely
import io.github.timortel.stm.internal.RetryException
import io.github.timortel.stm.internal.TVarState
import io.github.timortel.stm.internal.Waiter
import io.github.timortel.stm.internal.state
import io.github.timortel.stm.raft.StmValue
import io.github.timortel.stm.raft.TransactionAccessEntry
import kotlinx.coroutines.suspendCancellableCoroutine
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicReference
import kotlin.coroutines.Continuation

internal class StmEngineImpl(
    private val forwardCommitToLeader: suspend (
        transactionId: UUID,
        accessMap: Map<String, TransactionAccessEntry>,
    ) -> Boolean,
) : StmEngine {

    private val tVars = ConcurrentHashMap<String, TVar<*>>()
    private val pendingCreatedTVars = ConcurrentHashMap<UUID, Map<String, TVar<*>>>()

    override suspend fun <A> atomically(
        transactionId: UUID,
        f: Stm.() -> A,
    ): A = STMTransaction(transactionId).proposeCommit(f)

    @Suppress("UNCHECKED_CAST")
    override fun applyCommit(
        transactionId: UUID,
        accessMap: Map<String, TransactionAccessEntry>,
    ): Boolean {
        val validated = accessMap.map { (varId, entry) ->
            if (entry.isCreation) {
                require(entry.newValue != null) {
                    "Created TVar '$varId' for transaction $transactionId must specify an initial value"
                }
                if (tVars[varId] != null) {
                    return false
                }
                ValidatedCommitEntry(varId = varId, existingVar = null, entry = entry)
            } else {
                val tvar = tVars[varId]
                    ?: error("Unknown TVar '$varId' for transaction $transactionId")
                val initialValue = entry.initialValue
                    ?: error("Missing initial value for TVar '$varId' for transaction $transactionId")
                if (tvar.state._value != initialValue.toAny()) {
                    return false
                }
                ValidatedCommitEntry(varId = varId, existingVar = tvar, entry = entry)
            }
        }

        val pendingCreated = pendingCreatedTVars.remove(transactionId)
        validated.forEach { (varId, existingVar, entry) ->
            if (entry.isCreation) {
                val newValue = entry.newValue!!
                val createdVar = pendingCreated?.get(varId) ?: createTVar(varId, newValue)
                (createdVar.state as TVarState<Any?>).applyWrite(newValue.toAny())
                val existing = tVars.putIfAbsent(createdVar.id, createdVar)
                require(existing == null) { "TVar with id '${createdVar.id}' already exists" }
            } else {
                val newValue = entry.newValue
                if (newValue != null) {
                    (existingVar!!.state as TVarState<Any?>).applyWrite(newValue.toAny())
                }
            }
        }

        return true
    }

    private fun createTVar(id: String, initialValue: StmValue): TVar<*> = when (initialValue) {
        is StmValue.IntValue -> TInt(id = id, initialValue = initialValue.value)
    }

    private class Entry<A>(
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

    private inner class StmFrame(
        private val parent: StmFrame? = null,
    ) : Stm {

        val accessMap = HashMap<TVar<Any?>, Entry<Any?>>()

        private fun readVar(v: TVar<Any?>): Any? =
            accessMap[v]?.read() ?: parent?.readVar(v) ?: Entry.NotPresent

        private fun hasLocalTVar(id: String): Boolean =
            accessMap.keys.any { it.id == id } || (parent?.hasLocalTVar(id) == true)

        @Suppress("UNCHECKED_CAST")
        override fun newTInt(id: String, initialValue: Int): TInt {
            val tInt = TInt(id = id, initialValue = initialValue)
            require(tVars[id] == null) {
                "TVar with id '$id' already exists"
            }
            require(!hasLocalTVar(id)) {
                "TVar with id '$id' already exists in this transaction"
            }
            accessMap[tInt as TVar<Any?>] = Entry(Entry.NotPresent, initialValue)
            return tInt
        }

        @Suppress("UNCHECKED_CAST")
        override fun <T> TVar<T>.read(): T {
            val tvar = this as TVar<Any?>
            return when (val r = readVar(tvar)) {
                Entry.NotPresent -> tvar.state.readI().also { accessMap[tvar] = Entry(it, Entry.NoChange) } as T
                else -> r as T
            }
        }

        @Suppress("UNCHECKED_CAST")
        override fun <T> TVar<T>.write(value: T) {
            val tvar = this as TVar<Any?>
            accessMap[tvar]?.update(value) ?: tvar.state.readI().let { accessMap[tvar] = Entry(it, value) }
        }

        fun validate(): Boolean =
            accessMap.all { (tv, entry) ->
                if (entry.initialVal === Entry.NotPresent) {
                    tVars[tv.id] == null
                } else {
                    tv.state._value === entry.initialVal
                }
            }
    }

    private inner class STMTransaction(
        val id: UUID,
    ) : Waiter {
        private val cont = AtomicReference<Continuation<Unit>?>(null)

        override fun getCont(): Continuation<Unit>? = cont.getAndSet(null)

        suspend fun <A> proposeCommit(f: Stm.() -> A): A {
            loop@ while (true) {
                val frame = StmFrame()
                try {
                    val res = frame.f()

                    if (frame.validate()) {
                        if (frame.accessMap.isEmpty() || proposeToLeader(frame.accessMap)) {
                            return res
                        }
                    }
                } catch (_: RetryException) {
                    val committedReads = frame.accessMap.filter { (_, entry) -> entry.initialVal !== Entry.NotPresent }
                    if (committedReads.isEmpty()) throw BlockedIndefinitely()

                    val registered = mutableListOf<TVar<Any?>>()
                    suspendCancellableCoroutine<Unit> susp@{ k ->
                        cont.set(k)

                        committedReads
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

        private suspend fun proposeToLeader(accessMap: Map<TVar<Any?>, Entry<Any?>>): Boolean {
            val createdTVars = mutableMapOf<String, TVar<*>>()
            val serializableAccessMap = accessMap.entries.associate { (tv, entry) ->
                val isCreation = entry.initialVal === Entry.NotPresent
                if (isCreation) {
                    createdTVars[tv.id] = tv
                }
                tv.id to TransactionAccessEntry(
                    initialValue = if (isCreation) null else StmValue.fromAny(entry.initialVal),
                    newValue = if (entry.isWrite()) StmValue.fromAny(entry.newVal) else null,
                )
            }

            if (createdTVars.isNotEmpty()) {
                pendingCreatedTVars[id] = createdTVars
            }
            val committed = try {
                forwardCommitToLeader(id, serializableAccessMap)
            } catch (t: Throwable) {
                pendingCreatedTVars.remove(id)
                throw t
            }
            if (!committed) {
                pendingCreatedTVars.remove(id)
            }
            return committed
        }
    }

    private data class ValidatedCommitEntry(
        val varId: String,
        val existingVar: TVar<*>?,
        val entry: TransactionAccessEntry,
    )
}
