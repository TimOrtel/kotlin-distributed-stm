package io.github.timortel.stm.raft.ratis

import io.github.timortel.stm.raft.RaftGroupConfig
import io.github.timortel.stm.raft.RaftPeer
import io.github.timortel.stm.raft.RaftPeerId
import io.github.timortel.stm.raft.StmValue
import io.github.timortel.stm.raft.TransactionAccessEntry
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.io.TempDir
import java.net.ServerSocket
import java.nio.file.Path
import java.util.UUID
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

class RatisRaftServerTest {

    @TempDir
    lateinit var tempDir: Path

    @Test
    fun `starts and stops single peer ratis server`() {
        runBlocking {
            val port = findFreePort()
            val peerId = RaftPeerId("n1")
            val group = RaftGroupConfig(
                id = "g1",
                peers = listOf(RaftPeer(peerId, "127.0.0.1", port)),
            )

            val factory = RatisRaftServerFactory(storageDirProvider = { id -> tempDir.resolve(id.value) })
            val server = factory.create(peerId, group)

            assertEquals(listOf("g1"), server.groups.map { it.id })
            assertNull(server.getRaftGroup("missing"))

            server.start()
            try {
                assertFailsWith<IllegalStateException> {
                    server.start()
                }
            } finally {
                server.stop()
                server.stop()
            }
        }
    }

    @Test
    fun `starts multi-group ratis server and routes commits per group`() {
        runBlocking {
            val port = findFreePort()
            val peerId = RaftPeerId("n1")
            val peers = listOf(RaftPeer(peerId, "127.0.0.1", port))
            val groupConfigs = listOf(
                RaftGroupConfig(id = "group-1", peers = peers),
                RaftGroupConfig(id = "group-2", peers = peers),
            )

            val appliedByGroup = mutableMapOf<String, MutableList<Pair<UUID, Map<String, TransactionAccessEntry>>>>()
            val server = RatisRaftServer(
                id = peerId,
                groups = groupConfigs,
                storageDir = tempDir.resolve(peerId.value),
                stateMachineFactory = { groupId ->
                    object : RatisStateMachine() {
                        override fun applyCommit(
                            transactionId: UUID,
                            accessMap: Map<String, TransactionAccessEntry>,
                        ): Boolean {
                            appliedByGroup.getOrPut(groupId) { mutableListOf() }.add(transactionId to accessMap)
                            return super.applyCommit(transactionId, accessMap)
                        }
                    }
                },
            )

            val tx1 = UUID.randomUUID()
            val tx2 = UUID.randomUUID()
            val tx3 = UUID.randomUUID()

            server.start()
            try {
                val g1 = server.getRaftGroup("group-1")!!
                val g2 = server.getRaftGroup("group-2")!!
                assertNull(server.getRaftGroup("unknown"))

                val createCounter = mapOf("counter-1" to TransactionAccessEntry("group-1", null, StmValue.IntValue(10)))
                val updateCounter = mapOf("counter-1" to TransactionAccessEntry("group-1", StmValue.IntValue(10), StmValue.IntValue(15)))
                val createLabel = mapOf("label-2" to TransactionAccessEntry("group-2", null, StmValue.StringValue("hello")))

                assertTrue(g1.forwardCommitToLeader(tx1, createCounter))
                assertTrue(g2.forwardCommitToLeader(tx2, createLabel))
                assertTrue(g1.forwardCommitToLeader(tx3, updateCounter))

                assertEquals(listOf(tx1 to createCounter, tx3 to updateCounter), appliedByGroup["group-1"]?.toList())
                assertEquals(listOf(tx2 to createLabel), appliedByGroup["group-2"]?.toList())

                // Verify stmEngine state updated accurately for both groups
                assertFalse(
                    g1.forwardCommitToLeader(
                        UUID.randomUUID(),
                        mapOf("counter-1" to TransactionAccessEntry("group-1", StmValue.IntValue(10), StmValue.IntValue(99))),
                    ),
                )
                assertTrue(
                    g1.forwardCommitToLeader(
                        UUID.randomUUID(),
                        mapOf("counter-1" to TransactionAccessEntry("group-1", StmValue.IntValue(15), StmValue.IntValue(20))),
                    ),
                )
            } finally {
                server.stop()
            }
        }
    }

    @Test
    fun `stale commit through ratis returns false and does not overwrite current value`() {
        runBlocking {
            val port = findFreePort()
            val peerId = RaftPeerId("n1")
            val groupConfig = RaftGroupConfig(
                id = "g1",
                peers = listOf(RaftPeer(peerId, "127.0.0.1", port)),
            )

            val server = RatisRaftServer(
                id = peerId,
                group = groupConfig,
                storageDir = tempDir.resolve(peerId.value),
            )

            server.start()
            try {
                val group = server.getRaftGroup("g1")!!
                assertTrue(
                    group.forwardCommitToLeader(
                        transactionId = UUID.randomUUID(),
                        accessMap = mapOf("counter" to TransactionAccessEntry("g1", null, StmValue.IntValue(10))),
                    ),
                )

                assertFalse(
                    group.forwardCommitToLeader(
                        transactionId = UUID.randomUUID(),
                        accessMap = mapOf(
                            "counter" to TransactionAccessEntry(
                                groupId = "g1",
                                initialValue = null,
                                newValue = StmValue.IntValue(50),
                            ),
                        ),
                    ),
                )
                assertFalse(
                    group.forwardCommitToLeader(
                        transactionId = UUID.randomUUID(),
                        accessMap = mapOf(
                            "counter" to TransactionAccessEntry(
                                groupId = "g1",
                                initialValue = StmValue.IntValue(9),
                                newValue = StmValue.IntValue(99),
                            ),
                        ),
                    ),
                )

                // Original value 10 is still intact
                assertTrue(
                    group.forwardCommitToLeader(
                        transactionId = UUID.randomUUID(),
                        accessMap = mapOf(
                            "counter" to TransactionAccessEntry("g1", StmValue.IntValue(10), StmValue.IntValue(11)),
                        ),
                    ),
                )
            } finally {
                server.stop()
            }
        }
    }

    @Test
    fun `rejects removing unknown or last peer`() {
        runBlocking {
            val port = findFreePort()
            val peerId = RaftPeerId("n1")
            val groupConfig = RaftGroupConfig(
                id = "g1",
                peers = listOf(RaftPeer(peerId, "127.0.0.1", port)),
            )
            val server = RatisRaftServer(
                id = peerId,
                group = groupConfig,
                storageDir = tempDir.resolve(peerId.value),
            )
            server.start()
            try {
                val group = server.getRaftGroup("g1")!!
                assertFailsWith<IllegalArgumentException> {
                    group.removePeer(RaftPeerId("missing"))
                }
                assertFailsWith<IllegalArgumentException> {
                    group.removePeer(peerId)
                }
            } finally {
                server.stop()
            }
        }
    }

    @Test
    fun `rejects invalid group configurations on RatisRaftServer`() {
        val peerId = RaftPeerId("n1")
        val groupConfig = RaftGroupConfig(
            id = "g1",
            peers = listOf(RaftPeer(peerId, "127.0.0.1", 6000)),
        )

        assertFailsWith<IllegalArgumentException> {
            RatisRaftServer(
                id = RaftPeerId("unknown"),
                group = groupConfig,
                storageDir = tempDir.resolve("unknown"),
            )
        }
        assertFailsWith<IllegalArgumentException> {
            RatisRaftServer(
                id = peerId,
                groups = emptyList(),
                storageDir = tempDir.resolve("empty"),
            )
        }
        assertFailsWith<IllegalArgumentException> {
            RatisRaftServer(
                id = peerId,
                groups = listOf(groupConfig, groupConfig),
                storageDir = tempDir.resolve("duplicate"),
            )
        }
        assertFailsWith<IllegalArgumentException> {
            RatisRaftServer(
                id = peerId,
                groups = listOf(
                    groupConfig,
                    RaftGroupConfig("g2", listOf(RaftPeer(peerId, "127.0.0.1", 6001))),
                ),
                storageDir = tempDir.resolve("port-mismatch"),
            )
        }
    }

    private fun findFreePort(): Int =
        ServerSocket(0).use { it.localPort }
}
