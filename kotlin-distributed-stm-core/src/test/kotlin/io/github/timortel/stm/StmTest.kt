package io.github.timortel.stm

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

    private class TestRaftServer(
        override val id: RaftPeerId = RaftPeerId("n1"),
        override val group: RaftGroup = RaftGroup(
            id = RaftGroupId.random(),
            peers = listOf(RaftPeer(id, "127.0.0.1", 6000)),
        ),
    ) : RaftServer() {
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
                "created" to TransactionAccessEntry(initialValue = null, newValue = StmValue.IntValue(10)),
                "read-only" to TransactionAccessEntry(StmValue.IntValue(42)),
                "read-write" to TransactionAccessEntry(StmValue.IntValue(1), StmValue.IntValue(2)),
            ),
        )

        val decoded = TransactionCommit.decodeFromByteArray(original.encodeToByteArray())
        assertEquals(original, decoded)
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
}
