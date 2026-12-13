package io.github.timortel.stm

import io.github.timortel.stm.internal.BlockedIndefinitely
import io.github.timortel.stm.raft.RaftGroup
import io.github.timortel.stm.raft.RaftGroupId
import io.github.timortel.stm.raft.RaftPeer
import io.github.timortel.stm.raft.RaftPeerId
import io.github.timortel.stm.raft.RaftServer
import io.github.timortel.stm.raft.StmValue
import io.github.timortel.stm.raft.TransactionAccessEntry
import io.github.timortel.stm.raft.TransactionCommit
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.Serializable
import java.util.UUID
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotEquals
import kotlin.test.assertTrue

class StmTest {

    @Serializable
    private data class AccountState(
        val owner: String,
        val balance: Int,
        val tags: List<String> = emptyList(),
    )

    private class TestRaftServer(
        override val id: RaftPeerId = RaftPeerId("n1"),
        initialGroup: RaftGroup = RaftGroup(
            id = RaftGroupId.random(),
            peers = listOf(RaftPeer(id, "127.0.0.1", 6000)),
        ),
    ) : RaftServer() {
        override var group: RaftGroup = initialGroup
            private set

        private data class QueuedCommit(
            val transactionId: UUID,
            val accessMap: Map<String, TransactionAccessEntry>,
            val result: CompletableDeferred<Boolean>,
        )

        private val commitQueue = Channel<QueuedCommit>(Channel.UNLIMITED)
        private val workerScope = CoroutineScope(Dispatchers.Default + SupervisorJob())
        private var workerJob: Job? = null

        val forwardedCommits = CopyOnWriteArrayList<Pair<UUID, Map<String, TransactionAccessEntry>>>()
        val maxConcurrentApplyCommits = AtomicInteger(0)
        private val activeApplyCommits = AtomicInteger(0)

        override suspend fun start() {
            if (workerJob != null) return
            workerJob = workerScope.launch {
                for ((transactionId, accessMap, result) in commitQueue) {
                    forwardedCommits.add(transactionId to accessMap)
                    val concurrent = activeApplyCommits.incrementAndGet()
                    maxConcurrentApplyCommits.updateAndGet { max -> maxOf(max, concurrent) }
                    try {
                        val committed = stmEngine.applyCommit(transactionId, accessMap)
                        result.complete(committed)
                    } catch (t: Throwable) {
                        result.completeExceptionally(t)
                    } finally {
                        activeApplyCommits.decrementAndGet()
                    }
                }
            }
        }

        override suspend fun stop() {
            commitQueue.close()
            workerJob?.cancelAndJoin()
            workerJob = null
            workerScope.cancel()
        }

        override suspend fun addPeer(peer: RaftPeer) {
            if (group.peers.any { it.id == peer.id }) return
            group = group.copy(peers = group.peers + peer)
        }

        override suspend fun removePeer(peerId: RaftPeerId) {
            require(group.peers.any { it.id == peerId }) { "Peer $peerId not in group" }
            val remaining = group.peers.filterNot { it.id == peerId }
            require(remaining.isNotEmpty()) { "Cannot remove last remaining peer" }
            group = group.copy(peers = remaining)
        }

        public override suspend fun forwardCommitToLeader(
            transactionId: UUID,
            accessMap: Map<String, TransactionAccessEntry>,
        ): Boolean {
            check(workerJob != null) { "TestRaftServer must be started before forwarding commits" }
            val result = CompletableDeferred<Boolean>()
            commitQueue.send(QueuedCommit(transactionId, accessMap, result))
            return result.await()
        }
    }

    private fun withTestServer(block: suspend (TestRaftServer) -> Unit) {
        runBlocking {
            val server = TestRaftServer()
            server.start()
            try {
                block(server)
            } finally {
                server.stop()
            }
        }
    }

    @Test
    fun `atomically creates and reads initial TInt value`() = withTestServer { server ->
        val counter = server.atomically {
            newTInt("counter-read", 42)
        }

        val result = server.atomically {
            counter.read()
        }

        assertEquals("counter-read", counter.id)
        assertEquals(42, result)
    }

    @Test
    fun `atomically buffers writes for newly created TInt within the same transaction`() = withTestServer { server ->
        val counter = server.atomically {
            val c = newTInt("counter-write", 10)
            c.write(20)
            c.write(c.read() + 5)
            assertEquals(25, c.read())
            c
        }

        assertEquals(25, server.atomically { counter.read() })
    }

    @Test
    fun `newTInt rejects blank or duplicate ids`() = withTestServer { server ->
        assertFailsWith<IllegalArgumentException> {
            server.atomically {
                newTInt(" ")
            }
        }

        server.atomically {
            newTInt("unique-id")
        }
        assertFailsWith<IllegalArgumentException> {
            server.atomically {
                newTInt("unique-id")
            }
        }
        assertFailsWith<IllegalArgumentException> {
            server.atomically {
                newTInt("dup-in-tx", 1)
                newTInt("dup-in-tx", 2)
            }
        }
    }

    @Test
    fun `transactions default to unique random uuids and accept custom ids`() = withTestServer { server ->
        val counter = server.atomically {
            newTInt("counter-custom-tx-id", 7)
        }
        server.atomically { counter.read() }
        server.atomically { counter.read() }

        val firstReadTxId = server.forwardedCommits[1].first
        val secondReadTxId = server.forwardedCommits[2].first
        assertNotEquals(firstReadTxId, secondReadTxId)

        val customId = UUID.randomUUID()
        val value = server.atomically(transactionId = customId) {
            counter.read()
        }
        assertEquals(7, value)
        assertEquals(
            customId to mapOf("counter-custom-tx-id" to TransactionAccessEntry(StmValue.IntValue(7), null)),
            server.forwardedCommits.last(),
        )
    }

    @Test
    fun `StmEngineImpl invokes forwardCommitToLeader lambda and applies commits via applyCommit`() = runBlocking {
        val seenCommits = mutableListOf<Pair<UUID, Map<String, TransactionAccessEntry>>>()
        lateinit var engine: StmEngine
        engine = StmEngineImpl { transactionId, accessMap ->
            seenCommits.add(transactionId to accessMap)
            engine.applyCommit(transactionId, accessMap)
        }

        val x = engine.atomically { newTInt("x", 3) }
        val updated = engine.atomically {
            val v = x.read() * 2
            x.write(v)
            v
        }

        assertEquals(6, updated)
        assertEquals(6, engine.atomically { x.read() })
        assertEquals(3, seenCommits.size)
    }

    @Test
    fun `commit awaits applyCommit and retries when applyCommit rejects`() = runBlocking {
        val proposals = Channel<Pair<UUID, Map<String, TransactionAccessEntry>>>(Channel.UNLIMITED)
        val engine = StmEngineImpl { transactionId, accessMap ->
            proposals.send(transactionId to accessMap)
            true
        }

        // Seed an initial TVar asynchronously through applyCommit
        val initDeferred = async(Dispatchers.Default) {
            engine.atomically { newTInt("counter-async", 1) }
        }
        val (initTxId, initAccessMap) = proposals.receive()
        assertFalse(initDeferred.isCompleted)
        assertTrue(engine.applyCommit(initTxId, initAccessMap))
        val counter = initDeferred.await()

        // Propose an increment that is rejected on first applyCommit due to a concurrent update, then retried
        var attempts = 0
        val txDeferred = async(Dispatchers.Default) {
            engine.atomically {
                attempts++
                val next = counter.read() + 5
                counter.write(next)
                next
            }
        }

        val (firstTxId, firstAccessMap) = proposals.receive()
        assertFalse(txDeferred.isCompleted)

        // Simulate another transaction modifying counter first so firstTxId is rejected by applyCommit
        assertTrue(
            engine.applyCommit(
                transactionId = UUID.randomUUID(),
                accessMap = mapOf(
                    "counter-async" to TransactionAccessEntry(StmValue.IntValue(1), StmValue.IntValue(10)),
                ),
            ),
        )
        assertFalse(engine.applyCommit(firstTxId, firstAccessMap))

        val (secondTxId, secondAccessMap) = proposals.receive()
        assertTrue(engine.applyCommit(secondTxId, secondAccessMap))

        assertEquals(15, txDeferred.await())
        assertEquals(2, attempts)
    }

    @Test
    fun `forwardCommitToLeader accepts transaction id and variable access map`() = withTestServer { server ->
        server.atomically { newTInt("counter", 0) }
        val txId = UUID.randomUUID()
        val expectedAccessMap = mapOf(
            "counter" to TransactionAccessEntry(StmValue.IntValue(0), StmValue.IntValue(1)),
        )
        val committed = server.forwardCommitToLeader(
            transactionId = txId,
            accessMap = expectedAccessMap,
        )

        assertTrue(committed)
        assertEquals(txId to expectedAccessMap, server.forwardedCommits.last())
    }

    @Test
    fun `transaction commit round-trips through protobuf serialization`() {
        val original = TransactionCommit(
            transactionId = UUID.randomUUID().toString(),
            accessMap = mapOf(
                "byte" to TransactionAccessEntry(StmValue.ByteValue(1), StmValue.ByteValue(2)),
                "short" to TransactionAccessEntry(StmValue.ShortValue(3), StmValue.ShortValue(4)),
                "int" to TransactionAccessEntry(StmValue.IntValue(1), StmValue.IntValue(2)),
                "long" to TransactionAccessEntry(StmValue.LongValue(100L), StmValue.LongValue(200L)),
                "float" to TransactionAccessEntry(StmValue.FloatValue(1.5f), StmValue.FloatValue(2.5f)),
                "double" to TransactionAccessEntry(StmValue.DoubleValue(3.25), StmValue.DoubleValue(4.75)),
                "boolean" to TransactionAccessEntry(StmValue.BooleanValue(false), StmValue.BooleanValue(true)),
                "char" to TransactionAccessEntry(StmValue.CharValue('a'), StmValue.CharValue('z')),
                "string-created" to TransactionAccessEntry(initialValue = null, newValue = StmValue.StringValue("hello")),
                "serialized" to TransactionAccessEntry(
                    initialValue = StmValue.SerializedValue(byteArrayOf(1, 2, 3)),
                    newValue = StmValue.SerializedValue(byteArrayOf(4, 5, 6)),
                ),
                "read-only" to TransactionAccessEntry(StmValue.IntValue(42)),
            ),
        )

        val decoded = TransactionCommit.decodeFromByteArray(original.encodeToByteArray())
        assertEquals(original, decoded)
    }

    @Test
    fun `TSerializable creates, updates, replicates, and detects conflicts using supplied serializer`() =
        withTestServer { server ->
            val explicitAccount = server.atomically {
                val created = newTSerializable(
                    id = "account-explicit",
                    initialValue = AccountState(owner = "Alice", balance = 100),
                    serializer = AccountState.serializer(),
                )
                created.write(created.read().copy(balance = 150, tags = listOf("vip")))
                created
            }
            val reifiedAccount = server.atomically {
                newTSerializable("account-reified", AccountState(owner = "Bob", balance = 50))
            }

            assertEquals(
                AccountState(owner = "Alice", balance = 150, tags = listOf("vip")),
                server.atomically { explicitAccount.read() },
            )
            assertEquals(
                AccountState(owner = "Bob", balance = 50),
                server.atomically { reifiedAccount.read() },
            )

            // Update and conflict detection on proposer
            server.atomically {
                val current = explicitAccount.read()
                explicitAccount.write(current.copy(balance = current.balance + 25))
            }
            assertEquals(175, server.atomically { explicitAccount.read().balance })

            val staleEntry = explicitAccount.toStmValue(AccountState(owner = "Alice", balance = 150, tags = listOf("vip")))
            val updatedEntry = explicitAccount.toStmValue(AccountState(owner = "Alice", balance = 999))
            assertFalse(
                server.forwardCommitToLeader(
                    transactionId = UUID.randomUUID(),
                    accessMap = mapOf(
                        "account-explicit" to TransactionAccessEntry(staleEntry, updatedEntry),
                    ),
                ),
            )
            assertEquals(175, server.atomically { explicitAccount.read().balance })

            // Replicate SerializedValue commits onto a follower without local KSerializer
            val replica = TestRaftServer()
            replica.start()
            try {
                val initialWire = explicitAccount.toStmValue(AccountState(owner = "Alice", balance = 100))
                val nextWire = explicitAccount.toStmValue(AccountState(owner = "Alice", balance = 200))
                assertTrue(
                    replica.forwardCommitToLeader(
                        transactionId = UUID.randomUUID(),
                        accessMap = mapOf(
                            "account-explicit" to TransactionAccessEntry(null, initialWire),
                        ),
                    ),
                )
                assertFalse(
                    replica.forwardCommitToLeader(
                        transactionId = UUID.randomUUID(),
                        accessMap = mapOf(
                            "account-explicit" to TransactionAccessEntry(staleEntry, nextWire),
                        ),
                    ),
                )
                assertTrue(
                    replica.forwardCommitToLeader(
                        transactionId = UUID.randomUUID(),
                        accessMap = mapOf(
                            "account-explicit" to TransactionAccessEntry(initialWire, nextWire),
                        ),
                    ),
                )
                val boundReplicaVar = replica.atomically {
                    getTSerializable<AccountState>("account-explicit")!!
                }
                assertEquals(200, replica.atomically { boundReplicaVar.read().balance })
            } finally {
                replica.stop()
            }
        }

    @Test
    fun `basic TVar types support creation with defaults, reading, writing, and replication`() =
        withTestServer { server ->
            val vars = server.atomically {
                val b = newTByte("b")
                val s = newTShort("s")
                val i = newTInt("i")
                val l = newTLong("l")
                val f = newTFloat("f")
                val d = newTDouble("d")
                val bool = newTBoolean("bool")
                val c = newTChar("c")
                val str = newTString("str")

                assertEquals(0.toByte(), b.read())
                assertEquals(0.toShort(), s.read())
                assertEquals(0, i.read())
                assertEquals(0L, l.read())
                assertEquals(0f, f.read())
                assertEquals(0.0, d.read())
                assertEquals(false, bool.read())
                assertEquals('\u0000', c.read())
                assertEquals("", str.read())

                b.write(7)
                s.write(12)
                i.write(42)
                l.write(999_999_999_999L)
                f.write(1.25f)
                d.write(3.5)
                bool.write(true)
                c.write('K')
                str.write("distributed")

                listOf(b, s, i, l, f, d, bool, c, str)
            }

            server.atomically {
                assertEquals(7.toByte(), (vars[0] as TByte).read())
                assertEquals(12.toShort(), (vars[1] as TShort).read())
                assertEquals(42, (vars[2] as TInt).read())
                assertEquals(999_999_999_999L, (vars[3] as TLong).read())
                assertEquals(1.25f, (vars[4] as TFloat).read())
                assertEquals(3.5, (vars[5] as TDouble).read())
                assertEquals(true, (vars[6] as TBoolean).read())
                assertEquals('K', (vars[7] as TChar).read())
                assertEquals("distributed", (vars[8] as TString).read())
            }

            // Verify replicated creation + update directly via applyCommit on a replica server
            val replica = TestRaftServer()
            replica.start()
            try {
                assertTrue(
                    replica.forwardCommitToLeader(
                        transactionId = UUID.randomUUID(),
                        accessMap = mapOf(
                            "rb" to TransactionAccessEntry(null, StmValue.ByteValue(1)),
                            "rs" to TransactionAccessEntry(null, StmValue.ShortValue(2)),
                            "ri" to TransactionAccessEntry(null, StmValue.IntValue(3)),
                            "rl" to TransactionAccessEntry(null, StmValue.LongValue(4L)),
                            "rf" to TransactionAccessEntry(null, StmValue.FloatValue(5.5f)),
                            "rd" to TransactionAccessEntry(null, StmValue.DoubleValue(6.5)),
                            "rbool" to TransactionAccessEntry(null, StmValue.BooleanValue(true)),
                            "rc" to TransactionAccessEntry(null, StmValue.CharValue('X')),
                            "rstr" to TransactionAccessEntry(null, StmValue.StringValue("ok")),
                        ),
                    ),
                )
                assertFalse(
                    replica.forwardCommitToLeader(
                        transactionId = UUID.randomUUID(),
                        accessMap = mapOf(
                            "rstr" to TransactionAccessEntry(StmValue.StringValue("wrong"), StmValue.StringValue("fail")),
                        ),
                    ),
                )
                assertTrue(
                    replica.forwardCommitToLeader(
                        transactionId = UUID.randomUUID(),
                        accessMap = mapOf(
                            "rstr" to TransactionAccessEntry(StmValue.StringValue("ok"), StmValue.StringValue("updated")),
                            "rbool" to TransactionAccessEntry(StmValue.BooleanValue(true), StmValue.BooleanValue(false)),
                        ),
                    ),
                )
            } finally {
                replica.stop()
            }
        }

    @Test
    fun `applyCommit creates TVars, updates on matching initial values, and aborts atomically on conflict`() =
        withTestServer { server ->
            val a = server.atomically { newTInt("a", 1) }
            val b = server.atomically { newTInt("b", 2) }

            val duplicateCreation = server.forwardCommitToLeader(
                transactionId = UUID.randomUUID(),
                accessMap = mapOf(
                    "a" to TransactionAccessEntry(initialValue = null, newValue = StmValue.IntValue(99)),
                    "c" to TransactionAccessEntry(initialValue = null, newValue = StmValue.IntValue(3)),
                ),
            )
            assertFalse(duplicateCreation)
            assertEquals(1, server.atomically { a.read() })

            val committed = server.forwardCommitToLeader(
                transactionId = UUID.randomUUID(),
                accessMap = mapOf(
                    "a" to TransactionAccessEntry(StmValue.IntValue(1), StmValue.IntValue(10)),
                    "b" to TransactionAccessEntry(StmValue.IntValue(2), StmValue.IntValue(20)),
                    "c" to TransactionAccessEntry(initialValue = null, newValue = StmValue.IntValue(30)),
                ),
            )
            assertTrue(committed)
            assertEquals(10, server.atomically { a.read() })
            assertEquals(20, server.atomically { b.read() })

            val conflicted = server.forwardCommitToLeader(
                transactionId = UUID.randomUUID(),
                accessMap = mapOf(
                    "a" to TransactionAccessEntry(StmValue.IntValue(10), StmValue.IntValue(100)),
                    "b" to TransactionAccessEntry(StmValue.IntValue(999), StmValue.IntValue(200)),
                ),
            )
            assertFalse(conflicted)
            assertEquals(10, server.atomically { a.read() })
            assertEquals(20, server.atomically { b.read() })
        }

    @Test
    fun `atomically retries when concurrent transaction commits first`() = withTestServer { server ->
        val counter = server.atomically { newTInt("counter-retry", 5) }
        val readLatch = CountDownLatch(1)
        val updateLatch = CountDownLatch(1)
        var attempts = 0

        coroutineScope {
            val delayedTx = async(Dispatchers.Default) {
                server.atomically {
                    attempts++
                    val current = counter.read()
                    if (attempts == 1) {
                        readLatch.countDown()
                        updateLatch.await()
                    }
                    val next = current + 3
                    counter.write(next)
                    next
                }
            }

            readLatch.await()
            server.atomically { counter.write(10) }
            updateLatch.countDown()

            assertEquals(13, delayedTx.await())
        }

        assertEquals(2, attempts)
        assertEquals(13, server.atomically { counter.read() })
    }

    @Test
    fun `concurrent transactions commit sequentially through queue without lost updates`() =
        withTestServer { server ->
            val counter = server.atomically { newTInt("concurrent-counter", 0) }
            val workers = 8
            val incrementsPerWorker = 25

            coroutineScope {
                repeat(workers) {
                    launch(Dispatchers.Default) {
                        repeat(incrementsPerWorker) {
                            server.atomically {
                                counter.write(counter.read() + 1)
                            }
                        }
                    }
                }
            }

            assertEquals(workers * incrementsPerWorker, server.atomically { counter.read() })
            assertEquals(1, server.maxConcurrentApplyCommits.get())
        }

    @Test
    fun `retry suspends transaction until a read TVar is modified and committed`() = withTestServer { server ->
        val gate = server.atomically { newTInt("gate", 0) }
        val waitingStarted = CompletableDeferred<Unit>()
        var attempts = 0

        coroutineScope {
            val waiter = async(Dispatchers.Default) {
                server.atomically {
                    attempts++
                    val current = gate.read()
                    if (current < 10) {
                        waitingStarted.complete(Unit)
                        retry()
                    }
                    gate.write(current + 5)
                    current + 5
                }
            }

            waitingStarted.await()
            assertFalse(waiter.isCompleted)

            // Updating an unrelated variable should not satisfy the condition (or keep waiting if still < 10)
            server.atomically { gate.write(3) }
            server.atomically { gate.write(10) }

            assertEquals(15, waiter.await())
        }

        assertTrue(attempts >= 2)
        assertEquals(15, server.atomically { gate.read() })
    }

    @Test
    fun `retry throws BlockedIndefinitely when no committed TVars were read`() = withTestServer { server ->
        assertFailsWith<BlockedIndefinitely> {
            server.atomically {
                retry()
            }
        }

        assertFailsWith<BlockedIndefinitely> {
            server.atomically {
                val transient = newTInt("never-committed", 1)
                if (transient.read() == 1) {
                    retry()
                }
            }
        }
    }
}
