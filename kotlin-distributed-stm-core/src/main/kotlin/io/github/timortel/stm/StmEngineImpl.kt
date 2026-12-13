package io.github.timortel.stm

import io.github.timortel.stm.internal.BlockedIndefinitely
import io.github.timortel.stm.internal.RetryException
import io.github.timortel.stm.internal.Waiter
import io.github.timortel.stm.internal.state
import io.github.timortel.stm.raft.StmValue
import io.github.timortel.stm.raft.TransactionAccessEntry
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.suspendCancellableCoroutine
import kotlinx.serialization.KSerializer
import java.util.*
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicReference
import kotlin.coroutines.Continuation

internal class StmEngineImpl(
    private val isValidGroupId: (String) -> Boolean = { true },
    private val forwardCommitToLeader: suspend (
        transactionId: UUID,
        accessMap: Map<String, TransactionAccessEntry>,
    ) -> Unit,
) : StmEngine {

    private val tVars = ConcurrentHashMap<TVarKey, TVar<*>>()
    private val pendingCreatedTVars = ConcurrentHashMap<UUID, Map<TVarKey, TVar<*>>>()
    private val pendingCommits = ConcurrentHashMap<UUID, CompletableDeferred<Boolean>>()

    override suspend fun <A> atomically(
        transactionId: UUID,
        f: Stm.() -> A,
    ): A = STMTransaction(transactionId).commit(f)

    override fun applyCommit(
        transactionId: UUID,
        accessMap: Map<String, TransactionAccessEntry>,
    ): Boolean {
        return try {
            val committed = applyCommitInternal(transactionId, accessMap)
            if (!committed) {
                pendingCreatedTVars.remove(transactionId)
            }
            pendingCommits.remove(transactionId)?.complete(committed)
            committed
        } catch (t: Throwable) {
            pendingCreatedTVars.remove(transactionId)
            pendingCommits.remove(transactionId)?.completeExceptionally(t)
            throw t
        }
    }

    @Suppress("UNCHECKED_CAST")
    private fun applyCommitInternal(
        transactionId: UUID,
        accessMap: Map<String, TransactionAccessEntry>,
    ): Boolean {
        val validated = accessMap.map { (varId, entry) ->
            require(entry.groupId.isNotBlank()) {
                "GroupId for TVar '$varId' in transaction $transactionId must not be blank"
            }
            require(isValidGroupId(entry.groupId)) {
                "Unknown RaftGroup '${entry.groupId}' for TVar '$varId' in transaction $transactionId"
            }
            val key = TVarKey(groupId = entry.groupId, id = varId)
            if (entry.isCreation) {
                require(entry.newValue != null) {
                    "Created TVar '$varId' for transaction $transactionId must specify an initial value"
                }
                if (tVars[key] != null) {
                    return false
                }
                ValidatedCommitEntry(key = key, existingVar = null, entry = entry)
            } else {
                val tvar = tVars[key]
                    ?: error("Unknown TVar '$varId' in group '${entry.groupId}' for transaction $transactionId")
                val initialValue = entry.initialValue
                    ?: error("Missing initial value for TVar '$varId' for transaction $transactionId")
                if (tvar.state._value != (tvar as TVar<Any?>).fromStmValue(initialValue)) {
                    return false
                }
                ValidatedCommitEntry(key = key, existingVar = tvar, entry = entry)
            }
        }

        val pendingCreated = pendingCreatedTVars.remove(transactionId)
        validated.forEach { (key, existingVar, entry) ->
            if (entry.isCreation) {
                val newValue = entry.newValue!!
                val createdVar = (pendingCreated?.get(key) ?: createTVar(key.id, entry.groupId, newValue)) as TVar<Any?>
                createdVar.state.applyWrite(createdVar.fromStmValue(newValue))
                val existing = tVars.putIfAbsent(key, createdVar)
                require(existing == null) {
                    "TVar with id '${createdVar.id}' in group '${createdVar.groupId}' already exists"
                }
            } else {
                val newValue = entry.newValue
                if (newValue != null) {
                    if (existingVar is TSerializedPlaceholder) {
                        val serialized = requireNotNull(newValue as? StmValue.SerializedValue) {
                            "Expected SerializedValue for replicated TVar '${key.id}', got ${newValue::class}"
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

    private fun createTVar(id: String, groupId: String, initialValue: StmValue): TVar<*> = when (initialValue) {
        is StmValue.ByteValue -> TByte(id = id, groupId = groupId, initialValue = initialValue.value)
        is StmValue.ShortValue -> TShort(id = id, groupId = groupId, initialValue = initialValue.value)
        is StmValue.IntValue -> TInt(id = id, groupId = groupId, initialValue = initialValue.value)
        is StmValue.LongValue -> TLong(id = id, groupId = groupId, initialValue = initialValue.value)
        is StmValue.FloatValue -> TFloat(id = id, groupId = groupId, initialValue = initialValue.value)
        is StmValue.DoubleValue -> TDouble(id = id, groupId = groupId, initialValue = initialValue.value)
        is StmValue.BooleanValue -> TBoolean(id = id, groupId = groupId, initialValue = initialValue.value)
        is StmValue.CharValue -> TChar(id = id, groupId = groupId, initialValue = initialValue.value)
        is StmValue.StringValue -> TString(id = id, groupId = groupId, initialValue = initialValue.value)
        is StmValue.SerializedValue -> TSerializedPlaceholder(id = id, groupId = groupId, initialValue = initialValue)
    }

    private class Entry<A>(
        var initialVal: Value<A>,
        var newVal: Value<A>,
        val toStmValue: (A) -> StmValue
    ) {
        fun update(a: A) {
            newVal = Value.WithValue(a, isChanged = true)
        }

        fun read(): Value<A> = when (val current = newVal) {
            is Value.WithValue -> current
            is Value.NoValue -> initialVal
        }

        fun getInitialStmValue(): StmValue = when (val v = initialVal) {
            is Value.WithValue -> toStmValue(v.value)
            is Value.NoValue -> throw IllegalStateException("Unknown initial value: $v")
        }

        fun getUpdatedStmValue(): StmValue? = when (val v = newVal) {
            is Value.WithValue -> if (v.isChanged) toStmValue(v.value) else null
            is Value.NoValue -> null
        }

        sealed interface Value<A> {
            class NoValue<A> : Value<A>
            data class WithValue<A>(val value: A, val isChanged: Boolean) : Value<A>
        }
    }

    private inner class StmFrame(
        private val parent: StmFrame? = null,
    ) : Stm {

        val accessMap = HashMap<TVar<Any?>, Entry<*>>()

        @Suppress("UNCHECKED_CAST")
        private fun <T> readVar(v: TVar<T>): Entry.Value<T> =
            (accessMap[v as TVar<Any?>]?.read() ?: parent?.readVar(v) ?: Entry.Value.NoValue()) as Entry.Value<T>

        private fun findLocalTVar(id: String, groupId: String): TVar<*>? =
            accessMap.keys.find { it.id == id && it.groupId == groupId } ?: parent?.findLocalTVar(id, groupId)

        private fun hasLocalTVar(id: String, groupId: String): Boolean = findLocalTVar(id, groupId) != null

        private fun requireKnownGroupId(groupId: String) {
            require(groupId.isNotBlank()) { "TVar groupId must not be blank" }
            require(isValidGroupId(groupId)) { "Unknown RaftGroup '$groupId'" }
        }

        private inline fun <reified V : TVar<*>> getTVar(id: String, groupId: String): V? {
            requireKnownGroupId(groupId)
            val local = findLocalTVar(id, groupId)
            if (local != null) {
                require(local is V) { "TVar '$id' is ${local::class.simpleName}, expected ${V::class.simpleName}" }
                return local
            }
            val committed = tVars[TVarKey(groupId = groupId, id = id)] ?: return null
            require(committed is V) { "TVar '$id' is ${committed::class.simpleName}, expected ${V::class.simpleName}" }
            return committed
        }

        @Suppress("UNCHECKED_CAST")
        private fun <T, V : TVar<T>> registerNewTVar(tVar: V, initialValue: T): V {
            require(isValidGroupId(tVar.groupId)) {
                "Unknown RaftGroup '${tVar.groupId}'"
            }
            val key = TVarKey(groupId = tVar.groupId, id = tVar.id)
            require(tVars[key] == null) {
                "TVar with id '${tVar.id}' in group '${tVar.groupId}' already exists"
            }
            require(!hasLocalTVar(tVar.id, tVar.groupId)) {
                "TVar with id '${tVar.id}' in group '${tVar.groupId}' already exists in this transaction"
            }
            accessMap[tVar as TVar<Any?>] = Entry(
                initialVal = Entry.Value.NoValue(),
                newVal = Entry.Value.WithValue(initialValue, isChanged = true),
                toStmValue = tVar.toStmValue,
            )
            return tVar
        }

        override fun newTByte(id: String, groupId: String, initialValue: Byte): TByte =
            registerNewTVar(TByte(id = id, groupId = groupId, initialValue = initialValue), initialValue)

        override fun newTShort(id: String, groupId: String, initialValue: Short): TShort =
            registerNewTVar(TShort(id = id, groupId = groupId, initialValue = initialValue), initialValue)

        override fun newTInt(id: String, groupId: String, initialValue: Int): TInt =
            registerNewTVar(TInt(id = id, groupId = groupId, initialValue = initialValue), initialValue)

        override fun newTLong(id: String, groupId: String, initialValue: Long): TLong =
            registerNewTVar(TLong(id = id, groupId = groupId, initialValue = initialValue), initialValue)

        override fun newTFloat(id: String, groupId: String, initialValue: Float): TFloat =
            registerNewTVar(TFloat(id = id, groupId = groupId, initialValue = initialValue), initialValue)

        override fun newTDouble(id: String, groupId: String, initialValue: Double): TDouble =
            registerNewTVar(TDouble(id = id, groupId = groupId, initialValue = initialValue), initialValue)

        override fun newTBoolean(id: String, groupId: String, initialValue: Boolean): TBoolean =
            registerNewTVar(TBoolean(id = id, groupId = groupId, initialValue = initialValue), initialValue)

        override fun newTChar(id: String, groupId: String, initialValue: Char): TChar =
            registerNewTVar(TChar(id = id, groupId = groupId, initialValue = initialValue), initialValue)

        override fun newTString(id: String, groupId: String, initialValue: String): TString =
            registerNewTVar(TString(id = id, groupId = groupId, initialValue = initialValue), initialValue)

        override fun <T> newTSerializable(
            id: String,
            groupId: String,
            initialValue: T,
            serializer: KSerializer<T>,
        ): TSerializable<T> = registerNewTVar(
            TSerializable(id = id, groupId = groupId, initialValue = initialValue, serializer = serializer),
            initialValue,
        )

        override fun getTByte(id: String, groupId: String): TByte? = getTVar(id, groupId)

        override fun getTShort(id: String, groupId: String): TShort? = getTVar(id, groupId)

        override fun getTInt(id: String, groupId: String): TInt? = getTVar(id, groupId)

        override fun getTLong(id: String, groupId: String): TLong? = getTVar(id, groupId)

        override fun getTFloat(id: String, groupId: String): TFloat? = getTVar(id, groupId)

        override fun getTDouble(id: String, groupId: String): TDouble? = getTVar(id, groupId)

        override fun getTBoolean(id: String, groupId: String): TBoolean? = getTVar(id, groupId)

        override fun getTChar(id: String, groupId: String): TChar? = getTVar(id, groupId)

        override fun getTString(id: String, groupId: String): TString? = getTVar(id, groupId)

        @Suppress("UNCHECKED_CAST")
        override fun <T> getTSerializable(
            id: String,
            groupId: String,
            serializer: KSerializer<T>,
        ): TSerializable<T>? {
            requireKnownGroupId(groupId)
            val local = findLocalTVar(id, groupId)
            if (local != null) {
                val typed = requireNotNull(local as? TSerializable<*>) {
                    "TVar '$id' is ${local::class.simpleName}, expected TSerializable"
                }
                require(typed.serializer.descriptor == serializer.descriptor) {
                    "TVar '$id' serializer mismatch"
                }
                return typed as TSerializable<T>
            }
            return when (val committed = tVars[TVarKey(groupId = groupId, id = id)]) {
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
                is Entry.Value.NoValue -> tvar.state.readI().also {
                    accessMap[tvar] = Entry(
                        initialVal = Entry.Value.WithValue(it, isChanged = false),
                        newVal = Entry.Value.WithValue(it, isChanged = false),
                        toStmValue = toStmValue
                    )
                } as T

                is Entry.Value.WithValue -> r.value as T
            }
        }

        @Suppress("UNCHECKED_CAST")
        override fun <T> TVar<T>.write(value: T) {
            val tvar = this as TVar<Any?>
            (accessMap[tvar] as? Entry<T>)?.update(value) ?: tvar.state.readI().let {
                accessMap[tvar] = Entry(
                    initialVal = Entry.Value.WithValue(it, isChanged = false),
                    newVal = Entry.Value.WithValue(value, isChanged = true),
                    toStmValue = toStmValue
                )
            }
        }

        override fun retry(): Nothing = throw RetryException()

        fun validate(): Boolean =
            accessMap.all { (tv, entry) ->
                when (val initial = entry.initialVal) {
                    is Entry.Value.NoValue -> tVars[TVarKey(groupId = tv.groupId, id = tv.id)] == null
                    is Entry.Value.WithValue -> tv.state._value === initial.value
                }
            }
    }

    private inner class STMTransaction(
        val id: UUID,
    ) : Waiter {
        private val cont = AtomicReference<Continuation<Unit>?>(null)

        override fun getCont(): Continuation<Unit>? = cont.getAndSet(null)

        suspend fun <A> commit(f: Stm.() -> A): A {
            while (true) {
                val frame = StmFrame()
                val res = try {
                    frame.f()
                } catch (_: RetryException) {
                    awaitRetry(frame)
                    continue
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Throwable) {
                    if (frame.validate()) throw e
                    continue
                }

                if (!frame.validate()) continue
                if (frame.accessMap.isEmpty()) return res

                val commitDeferred = proposeCommit(frame.accessMap)
                val committed = try {
                    commitDeferred.await()
                } catch (t: Throwable) {
                    pendingCommits.remove(id, commitDeferred)
                    pendingCreatedTVars.remove(id)
                    throw t
                }
                if (committed) {
                    return res
                }
            }
        }

        private suspend fun awaitRetry(frame: StmFrame) {
            val committedReads = frame.accessMap.mapNotNull { (tv, entry) ->
                val initial = entry.initialVal
                if (initial is Entry.Value.WithValue) tv to initial.value else null
            }
            if (committedReads.isEmpty()) throw BlockedIndefinitely()

            val registered = mutableListOf<TVar<Any?>>()
            try {
                suspendCancellableCoroutine susp@{ k ->
                    cont.set(k)

                    committedReads
                        .forEach { (tv, initialValue) ->
                            if (tv.state.registerWaiting(this, initialValue)) registered.add(tv)
                            else return@susp
                        }
                }
            } finally {
                cont.set(null)
                registered.forEach { it.state.removeWaiting(this) }
            }
        }

        private suspend fun proposeCommit(accessMap: Map<TVar<Any?>, Entry<*>>): CompletableDeferred<Boolean> {
            val createdTVars = mutableMapOf<TVarKey, TVar<*>>()
            val serializableAccessMap = accessMap.entries.associate { (tv, entry) ->
                val initialValue = when (entry.initialVal) {
                    is Entry.Value.NoValue -> {
                        createdTVars[TVarKey(groupId = tv.groupId, id = tv.id)] = tv
                        null
                    }

                    is Entry.Value.WithValue -> entry.getInitialStmValue()
                }
                tv.id to TransactionAccessEntry(
                    groupId = tv.groupId,
                    initialValue = initialValue,
                    newValue = entry.getUpdatedStmValue(),
                )
            }

            val commitDeferred = CompletableDeferred<Boolean>()
            require(pendingCommits.putIfAbsent(id, commitDeferred) == null) {
                "Transaction $id is already in progress"
            }
            if (createdTVars.isNotEmpty()) {
                pendingCreatedTVars[id] = createdTVars
            }
            try {
                forwardCommitToLeader(id, serializableAccessMap)
            } catch (t: Throwable) {
                pendingCommits.remove(id, commitDeferred)
                pendingCreatedTVars.remove(id)
                throw t
            }
            return commitDeferred
        }
    }

    private data class TVarKey(
        val groupId: String,
        val id: String,
    )

    private data class ValidatedCommitEntry(
        val key: TVarKey,
        val existingVar: TVar<*>?,
        val entry: TransactionAccessEntry,
    )
}
