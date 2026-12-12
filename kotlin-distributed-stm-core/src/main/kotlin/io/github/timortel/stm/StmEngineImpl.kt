package io.github.timortel.stm

import io.github.timortel.stm.internal.BlockedIndefinitely
import io.github.timortel.stm.internal.RetryException
import io.github.timortel.stm.internal.TVarState
import io.github.timortel.stm.internal.Waiter
import io.github.timortel.stm.internal.state
import io.github.timortel.stm.raft.StmValue
import io.github.timortel.stm.raft.TransactionAccessEntry
import kotlinx.coroutines.suspendCancellableCoroutine
import kotlinx.serialization.KSerializer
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
                if (tvar.state._value != (tvar as TVar<Any?>).fromStmValue(initialValue)) {
                    return false
                }
                ValidatedCommitEntry(varId = varId, existingVar = tvar, entry = entry)
            }
        }

        val pendingCreated = pendingCreatedTVars.remove(transactionId)
        validated.forEach { (varId, existingVar, entry) ->
            if (entry.isCreation) {
                val newValue = entry.newValue!!
                val createdVar = (pendingCreated?.get(varId) ?: createTVar(varId, newValue)) as TVar<Any?>
                createdVar.state.applyWrite(createdVar.fromStmValue(newValue))
                val existing = tVars.putIfAbsent(createdVar.id, createdVar)
                require(existing == null) { "TVar with id '${createdVar.id}' already exists" }
            } else {
                val newValue = entry.newValue
                if (newValue != null) {
                    if (existingVar is TSerializedPlaceholder) {
                        val serialized = requireNotNull(newValue as? StmValue.SerializedValue) {
                            "Expected SerializedValue for replicated TVar '$varId', got ${newValue::class}"
                        }
                        existingVar.onApplySerializedWrite(serialized)
                    } else {
                        val tvar = existingVar as TVar<Any?>
                        tvar.state.applyWrite(tvar.fromStmValue(newValue))
                    }
                }
            }
        }

        return true
    }

    private fun createTVar(id: String, initialValue: StmValue): TVar<*> = when (initialValue) {
        is StmValue.ByteValue -> TByte(id = id, initialValue = initialValue.value)
        is StmValue.ShortValue -> TShort(id = id, initialValue = initialValue.value)
        is StmValue.IntValue -> TInt(id = id, initialValue = initialValue.value)
        is StmValue.LongValue -> TLong(id = id, initialValue = initialValue.value)
        is StmValue.FloatValue -> TFloat(id = id, initialValue = initialValue.value)
        is StmValue.DoubleValue -> TDouble(id = id, initialValue = initialValue.value)
        is StmValue.BooleanValue -> TBoolean(id = id, initialValue = initialValue.value)
        is StmValue.CharValue -> TChar(id = id, initialValue = initialValue.value)
        is StmValue.StringValue -> TString(id = id, initialValue = initialValue.value)
        is StmValue.SerializedValue -> TSerializedPlaceholder(id = id, initialValue = initialValue)
    }

    private class Entry<A>(
        var initialVal: Value<A>,
        var newVal: Value<A>,
        val toStmValue: (A) -> StmValue
    ) {
        fun update(a: A) {
            newVal = Value.Change(a)
        }

        fun read(): Value<A> = when (val current = newVal) {
            is Value.Change -> current
            is Value.NoChange -> initialVal
            is Value.NotPresent -> current
        }

        fun getInitialStmValue(): StmValue = when (val v = initialVal) {
            is Value.Change -> toStmValue(v.value)
            else -> throw IllegalStateException("Unknown initial value: $v")
        }

        fun getUpdatedStmValue(): StmValue = when (val v = newVal) {
            is Value.Change -> toStmValue(v.value)
            else -> throw IllegalStateException("Unknown initial value: $v")
        }

        sealed interface Value<A> {
            class NoChange<A> : Value<A>
            class NotPresent<A> : Value<A>
            data class Change<A>(val value: A) : Value<A>
        }
    }

    private inner class StmFrame(
        private val parent: StmFrame? = null,
    ) : Stm {

        val accessMap = HashMap<TVar<Any?>, Entry<*>>()

        @Suppress("UNCHECKED_CAST")
        private fun <T> readVar(v: TVar<T>): Entry.Value<T> =
            (accessMap[v as TVar<Any?>]?.read() ?: parent?.readVar(v) ?: Entry.Value.NotPresent()) as Entry.Value<T>

        private fun findLocalTVar(id: String): TVar<*>? =
            accessMap.keys.find { it.id == id } ?: parent?.findLocalTVar(id)

        private fun hasLocalTVar(id: String): Boolean = findLocalTVar(id) != null

        private inline fun <reified V : TVar<*>> getTVar(id: String): V? {
            val local = findLocalTVar(id)
            if (local != null) {
                require(local is V) { "TVar '$id' is ${local::class.simpleName}, expected ${V::class.simpleName}" }
                return local
            }
            val committed = tVars[id] ?: return null
            require(committed is V) { "TVar '$id' is ${committed::class.simpleName}, expected ${V::class.simpleName}" }
            return committed
        }

        @Suppress("UNCHECKED_CAST")
        private fun <T, V : TVar<T>> registerNewTVar(tVar: V, initialValue: T): V {
            require(tVars[tVar.id] == null) {
                "TVar with id '${tVar.id}' already exists"
            }
            require(!hasLocalTVar(tVar.id)) {
                "TVar with id '${tVar.id}' already exists in this transaction"
            }
            accessMap[tVar as TVar<Any?>] = Entry(
                initialVal = Entry.Value.NotPresent(),
                newVal = Entry.Value.Change(initialValue),
                toStmValue = tVar.toStmValue,
            )
            return tVar
        }

        override fun newTByte(id: String, initialValue: Byte): TByte =
            registerNewTVar(TByte(id = id, initialValue = initialValue), initialValue)

        override fun newTShort(id: String, initialValue: Short): TShort =
            registerNewTVar(TShort(id = id, initialValue = initialValue), initialValue)

        override fun newTInt(id: String, initialValue: Int): TInt =
            registerNewTVar(TInt(id = id, initialValue = initialValue), initialValue)

        override fun newTLong(id: String, initialValue: Long): TLong =
            registerNewTVar(TLong(id = id, initialValue = initialValue), initialValue)

        override fun newTFloat(id: String, initialValue: Float): TFloat =
            registerNewTVar(TFloat(id = id, initialValue = initialValue), initialValue)

        override fun newTDouble(id: String, initialValue: Double): TDouble =
            registerNewTVar(TDouble(id = id, initialValue = initialValue), initialValue)

        override fun newTBoolean(id: String, initialValue: Boolean): TBoolean =
            registerNewTVar(TBoolean(id = id, initialValue = initialValue), initialValue)

        override fun newTChar(id: String, initialValue: Char): TChar =
            registerNewTVar(TChar(id = id, initialValue = initialValue), initialValue)

        override fun newTString(id: String, initialValue: String): TString =
            registerNewTVar(TString(id = id, initialValue = initialValue), initialValue)

        override fun <T> newTSerializable(
            id: String,
            initialValue: T,
            serializer: KSerializer<T>,
        ): TSerializable<T> = registerNewTVar(
            TSerializable(id = id, initialValue = initialValue, serializer = serializer),
            initialValue,
        )

        override fun getTByte(id: String): TByte? = getTVar(id)

        override fun getTShort(id: String): TShort? = getTVar(id)

        override fun getTInt(id: String): TInt? = getTVar(id)

        override fun getTLong(id: String): TLong? = getTVar(id)

        override fun getTFloat(id: String): TFloat? = getTVar(id)

        override fun getTDouble(id: String): TDouble? = getTVar(id)

        override fun getTBoolean(id: String): TBoolean? = getTVar(id)

        override fun getTChar(id: String): TChar? = getTVar(id)

        override fun getTString(id: String): TString? = getTVar(id)

        @Suppress("UNCHECKED_CAST")
        override fun <T> getTSerializable(
            id: String,
            serializer: KSerializer<T>,
        ): TSerializable<T>? {
            val local = findLocalTVar(id)
            if (local != null) {
                val typed = requireNotNull(local as? TSerializable<*>) {
                    "TVar '$id' is ${local::class.simpleName}, expected TSerializable"
                }
                require(typed.serializer.descriptor == serializer.descriptor) {
                    "TVar '$id' serializer mismatch"
                }
                return typed as TSerializable<T>
            }
            return when (val committed = tVars[id]) {
                null -> null
                is TSerializedPlaceholder -> committed.getOrCreateTyped(serializer)
                is TSerializable<*> -> {
                    require(committed.serializer.descriptor == serializer.descriptor) {
                        "TVar '$id' serializer mismatch"
                    }
                    committed as TSerializable<T>
                }
                else -> throw IllegalArgumentException(
                    "TVar '$id' is ${committed::class.simpleName}, expected TSerializable",
                )
            }
        }

        @Suppress("UNCHECKED_CAST")
        override fun <T> TVar<T>.read(): T {
            val tvar = this as TVar<Any?>
            return when (val r = readVar(tvar)) {
                is Entry.Value.NotPresent -> tvar.state.readI().also {
                    accessMap[tvar] = Entry(
                        initialVal = Entry.Value.Change(it),
                        newVal = Entry.Value.NoChange(),
                        toStmValue = toStmValue
                    )
                } as T

                is Entry.Value.Change -> r.value as T
                is Entry.Value.NoChange -> error("Unexpected NoChange value when reading TVar '${tvar.id}'")
            }
        }

        @Suppress("UNCHECKED_CAST")
        override fun <T> TVar<T>.write(value: T) {
            val tvar = this as TVar<Any?>
            (accessMap[tvar] as? Entry<T>)?.update(value) ?: tvar.state.readI().let {
                accessMap[tvar] = Entry(
                    initialVal = Entry.Value.Change(it),
                    newVal = Entry.Value.Change(value),
                    toStmValue = toStmValue
                )
            }
        }

        fun validate(): Boolean =
            accessMap.all { (tv, entry) ->
                when (val initial = entry.initialVal) {
                    is Entry.Value.NotPresent -> tVars[tv.id] == null
                    is Entry.Value.Change -> tv.state._value === initial.value
                    is Entry.Value.NoChange -> error("Unexpected NoChange initial value for TVar '${tv.id}'")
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
                    val committedReads = frame.accessMap.mapNotNull { (tv, entry) ->
                        val initial = entry.initialVal
                        if (initial is Entry.Value.Change) tv to initial.value else null
                    }
                    if (committedReads.isEmpty()) throw BlockedIndefinitely()

                    val registered = mutableListOf<TVar<Any?>>()
                    suspendCancellableCoroutine susp@{ k ->
                        cont.set(k)

                        committedReads
                            .forEach { (tv, initialValue) ->
                                if (tv.state.registerWaiting(this, initialValue)) registered.add(tv)
                                else return@susp
                            }
                    }
                    registered.forEach { it.state.removeWaiting(this) }
                } catch (e: Throwable) {
                    if (frame.validate()) throw e
                }
            }
        }

        private suspend fun proposeToLeader(accessMap: Map<TVar<Any?>, Entry<*>>): Boolean {
            val createdTVars = mutableMapOf<String, TVar<*>>()
            val serializableAccessMap = accessMap.entries.associate { (tv, entry) ->
                val initialValue = when (entry.initialVal) {
                    is Entry.Value.NotPresent -> {
                        createdTVars[tv.id] = tv
                        null
                    }

                    is Entry.Value.Change -> entry.getInitialStmValue()
                    is Entry.Value.NoChange -> error("Unexpected NoChange initial value for TVar '${tv.id}'")
                }
                val newValue = when (entry.newVal) {
                    is Entry.Value.Change -> entry.getUpdatedStmValue()
                    is Entry.Value.NoChange, is Entry.Value.NotPresent -> null
                }
                tv.id to TransactionAccessEntry(
                    initialValue = initialValue,
                    newValue = newValue,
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
