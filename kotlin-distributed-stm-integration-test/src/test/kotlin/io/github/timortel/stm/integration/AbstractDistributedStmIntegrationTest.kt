package io.github.timortel.stm.integration

import io.github.timortel.stm.raft.RaftGroup
import io.github.timortel.stm.raft.RaftGroupConfig
import io.github.timortel.stm.raft.RaftPeer
import io.github.timortel.stm.raft.RaftPeerId
import io.github.timortel.stm.raft.RaftServer
import io.github.timortel.stm.raft.RaftServerFactory
import io.github.timortel.stm.raft.StmValue
import io.github.timortel.stm.raft.TransactionAccessEntry
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.io.TempDir
import java.net.ServerSocket
import java.nio.file.Path
import java.util.UUID
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.milliseconds

abstract class AbstractDistributedStmIntegrationTest {

    @TempDir
    lateinit var tempDir: Path

    protected abstract fun createRaftServerFactory(baseDir: Path): RaftServerFactory

    @Test
    fun `executes commits across multiple raft groups on three servers and converges state`() {
        withThreeNodeMultiGroupCluster(groupIds = listOf("group-a", "group-b")) { servers ->
            val (server1, server2, server3) = servers

            servers.forEach { server ->
                assertEquals(setOf("group-a", "group-b"), server.groups.map { it.id }.toSet())
                assertNull(server.getRaftGroup("missing"))
            }

            assertTrue(
                server1.getRaftGroup("group-a")!!.forwardCommitToLeader(
                    transactionId = UUID.randomUUID(),
                    accessMap = mapOf(
                        "counter" to TransactionAccessEntry("group-a", null, StmValue.IntValue(0)),
                        "label" to TransactionAccessEntry("group-a", null, StmValue.StringValue("init")),
                    ),
                ),
            )
            assertTrue(
                server2.getRaftGroup("group-b")!!.forwardCommitToLeader(
                    transactionId = UUID.randomUUID(),
                    accessMap = mapOf(
                        "flag" to TransactionAccessEntry("group-b", null, StmValue.BooleanValue(false)),
                    ),
                ),
            )

            // Wait for variable creation replication across all three nodes before mutating from other nodes
            servers.forEach { server ->
                awaitCommittedInt(server.getRaftGroup("group-a")!!, "counter", 0)
                awaitCommittedBoolean(server.getRaftGroup("group-b")!!, "flag", false)
            }

            assertTrue(
                server2.getRaftGroup("group-a")!!.forwardCommitToLeader(
                    transactionId = UUID.randomUUID(),
                    accessMap = mapOf(
                        "counter" to TransactionAccessEntry("group-a", StmValue.IntValue(0), StmValue.IntValue(10)),
                        "label" to TransactionAccessEntry("group-a", StmValue.StringValue("init"), StmValue.StringValue("s2")),
                    ),
                ),
            )
            awaitCommittedInt(server3.getRaftGroup("group-a")!!, "counter", 10)

            assertTrue(
                server3.getRaftGroup("group-a")!!.forwardCommitToLeader(
                    transactionId = UUID.randomUUID(),
                    accessMap = mapOf(
                        "counter" to TransactionAccessEntry("group-a", StmValue.IntValue(10), StmValue.IntValue(60)),
                        "label" to TransactionAccessEntry("group-a", StmValue.StringValue("s2"), StmValue.StringValue("s2-s3")),
                    ),
                ),
            )
            assertTrue(
                server3.getRaftGroup("group-b")!!.forwardCommitToLeader(
                    transactionId = UUID.randomUUID(),
                    accessMap = mapOf(
                        "flag" to TransactionAccessEntry("group-b", StmValue.BooleanValue(false), StmValue.BooleanValue(true)),
                    ),
                ),
            )

            // Every server must observe the identical final committed state in both groups
            servers.forEach { server ->
                val groupA = server.getRaftGroup("group-a")!!
                val groupB = server.getRaftGroup("group-b")!!

                assertFalse(
                    groupA.forwardCommitToLeader(
                        UUID.randomUUID(),
                        mapOf("counter" to TransactionAccessEntry("group-a", StmValue.IntValue(10), StmValue.IntValue(999))),
                    ),
                )
                assertTrue(
                    groupA.forwardCommitToLeader(
                        UUID.randomUUID(),
                        mapOf(
                            "counter" to TransactionAccessEntry("group-a", StmValue.IntValue(60), StmValue.IntValue(60)),
                            "label" to TransactionAccessEntry("group-a", StmValue.StringValue("s2-s3"), StmValue.StringValue("s2-s3")),
                        ),
                    ),
                )
                assertTrue(
                    groupB.forwardCommitToLeader(
                        UUID.randomUUID(),
                        mapOf("flag" to TransactionAccessEntry("group-b", StmValue.BooleanValue(true), StmValue.BooleanValue(true))),
                    ),
                )
            }
        }
    }

    @Test
    fun `concurrent commits across three servers serialize cleanly per raft group`() {
        withThreeNodeMultiGroupCluster(groupIds = listOf("g1")) { servers ->
            val groupOnFirst = servers.first().getRaftGroup("g1")!!
            assertTrue(
                groupOnFirst.forwardCommitToLeader(
                    transactionId = UUID.randomUUID(),
                    accessMap = mapOf("shared" to TransactionAccessEntry("g1", null, StmValue.IntValue(0))),
                ),
            )
            servers.forEach { server ->
                awaitCommittedInt(server.getRaftGroup("g1")!!, "shared", 0)
            }

            // Concurrent CAS increments submitted across all 3 servers
            val incrementsPerServer = 5
            coroutineScope {
                servers.forEach { server ->
                    launch(Dispatchers.Default) {
                        val group = server.getRaftGroup("g1")!!
                        repeat(incrementsPerServer) {
                            var expected = 0
                            while (true) {
                                val applied = group.forwardCommitToLeader(
                                    transactionId = UUID.randomUUID(),
                                    accessMap = mapOf(
                                        "shared" to TransactionAccessEntry(
                                            "g1",
                                            StmValue.IntValue(expected),
                                            StmValue.IntValue(expected + 1),
                                        ),
                                    ),
                                )
                                if (applied) break
                                expected++
                                if (expected > servers.size * incrementsPerServer) {
                                    expected = 0
                                    delay(5.milliseconds)
                                }
                            }
                        }
                    }
                }
            }

            val finalExpected = servers.size * incrementsPerServer
            servers.forEach { server ->
                val group = server.getRaftGroup("g1")!!
                assertTrue(
                    group.forwardCommitToLeader(
                        UUID.randomUUID(),
                        mapOf(
                            "shared" to TransactionAccessEntry(
                                "g1",
                                StmValue.IntValue(finalExpected),
                                StmValue.IntValue(finalExpected),
                            ),
                        ),
                    ),
                    "Final count mismatch on ${server.id}",
                )
            }
        }
    }

    @Test
    fun `late-joining peer catches up to cluster state and cluster continues after peer removal`() {
        runBlocking {
            withTimeout(45_000L) {
                val ports = findFreePorts(3)
                val peer1 = RaftPeer(RaftPeerId("n1"), "127.0.0.1", ports[0])
                val peer2 = RaftPeer(RaftPeerId("n2"), "127.0.0.1", ports[1])
                val peer3 = RaftPeer(RaftPeerId("n3"), "127.0.0.1", ports[2])

                val initialGroupConfig = RaftGroupConfig(id = "group-1", peers = listOf(peer1, peer2))
                val factory = createRaftServerFactory(tempDir)
                val server1 = factory.create(peer1.id, listOf(initialGroupConfig))
                val server2 = factory.create(peer2.id, listOf(initialGroupConfig))
                var server3: RaftServer? = null

                server1.start()
                server2.start()
                try {
                    val g1OnServer1 = server1.getRaftGroup("group-1")!!
                    val g1OnServer2 = server2.getRaftGroup("group-1")!!

                    assertTrue(
                        g1OnServer1.forwardCommitToLeader(
                            transactionId = UUID.randomUUID(),
                            accessMap = mapOf(
                                "counter" to TransactionAccessEntry("group-1", null, StmValue.IntValue(1)),
                                "stage" to TransactionAccessEntry("group-1", null, StmValue.StringValue("two-nodes")),
                            ),
                        ),
                    )
                    awaitCommittedInt(g1OnServer2, "counter", 1)

                    assertTrue(
                        g1OnServer2.forwardCommitToLeader(
                            transactionId = UUID.randomUUID(),
                            accessMap = mapOf(
                                "counter" to TransactionAccessEntry("group-1", StmValue.IntValue(1), StmValue.IntValue(42)),
                                "stage" to TransactionAccessEntry(
                                    "group-1",
                                    StmValue.StringValue("two-nodes"),
                                    StmValue.StringValue("two-nodes-updated"),
                                ),
                            ),
                        ),
                    )

                    // Start a late third server and add it to the RaftGroup at runtime
                    val expandedConfig = RaftGroupConfig(id = "group-1", peers = listOf(peer1, peer2, peer3))
                    val lateServer = factory.create(peer3.id, listOf(expandedConfig)).also {
                        server3 = it
                        it.start()
                    }
                    g1OnServer1.addPeer(peer3)

                    val g1OnServer3 = lateServer.getRaftGroup("group-1")!!
                    awaitCommittedInt(g1OnServer3, "counter", 42)

                    listOf(server1, server2, lateServer).forEach { server ->
                        val group = server.getRaftGroup("group-1")!!
                        assertEquals(
                            setOf(peer1.id, peer2.id, peer3.id),
                            group.peers.map { it.id }.toSet(),
                            "Peer list mismatch on ${server.id} after addPeer",
                        )
                    }

                    // Late-joined server executes a commit and rejects stale initial values
                    assertFalse(
                        g1OnServer3.forwardCommitToLeader(
                            UUID.randomUUID(),
                            mapOf("counter" to TransactionAccessEntry("group-1", StmValue.IntValue(1), StmValue.IntValue(99))),
                        ),
                    )
                    assertTrue(
                        g1OnServer3.forwardCommitToLeader(
                            UUID.randomUUID(),
                            mapOf(
                                "counter" to TransactionAccessEntry("group-1", StmValue.IntValue(42), StmValue.IntValue(50)),
                                "stage" to TransactionAccessEntry(
                                    "group-1",
                                    StmValue.StringValue("two-nodes-updated"),
                                    StmValue.StringValue("n3-joined"),
                                ),
                            ),
                        ),
                    )

                    // Remove peer2 at runtime and verify remaining nodes continue and converge
                    g1OnServer1.removePeer(peer2.id)
                    server2.stop()

                    assertEquals(
                        setOf(peer1.id, peer3.id),
                        g1OnServer1.peers.map { it.id }.toSet(),
                    )

                    assertTrue(
                        g1OnServer3.forwardCommitToLeader(
                            UUID.randomUUID(),
                            mapOf(
                                "counter" to TransactionAccessEntry("group-1", StmValue.IntValue(50), StmValue.IntValue(100)),
                                "stage" to TransactionAccessEntry(
                                    "group-1",
                                    StmValue.StringValue("n3-joined"),
                                    StmValue.StringValue("post-removal"),
                                ),
                            ),
                        ),
                    )

                    listOf(g1OnServer1, g1OnServer3).forEach { group ->
                        assertTrue(
                            group.forwardCommitToLeader(
                                UUID.randomUUID(),
                                mapOf(
                                    "counter" to TransactionAccessEntry("group-1", StmValue.IntValue(100), StmValue.IntValue(100)),
                                    "stage" to TransactionAccessEntry(
                                        "group-1",
                                        StmValue.StringValue("post-removal"),
                                        StmValue.StringValue("post-removal"),
                                    ),
                                ),
                            ),
                        )
                    }
                } finally {
                    server3?.stop()
                    server2.stop()
                    server1.stop()
                }
            }
        }
    }

    private suspend fun awaitCommittedInt(
        group: RaftGroup,
        varId: String,
        expected: Int,
        timeoutMs: Long = 10_000L,
    ) {
        withTimeout(timeoutMs) {
            while (true) {
                val matched = runCatching {
                    group.forwardCommitToLeader(
                        transactionId = UUID.randomUUID(),
                        accessMap = mapOf(
                            varId to TransactionAccessEntry(group.id, StmValue.IntValue(expected), StmValue.IntValue(expected)),
                        ),
                    )
                }.getOrDefault(false)
                if (matched) return@withTimeout
                delay(25.milliseconds)
            }
        }
    }

    private suspend fun awaitCommittedBoolean(
        group: RaftGroup,
        varId: String,
        expected: Boolean,
        timeoutMs: Long = 10_000L,
    ) {
        withTimeout(timeoutMs) {
            while (true) {
                val matched = runCatching {
                    group.forwardCommitToLeader(
                        transactionId = UUID.randomUUID(),
                        accessMap = mapOf(
                            varId to TransactionAccessEntry(
                                group.id,
                                StmValue.BooleanValue(expected),
                                StmValue.BooleanValue(expected),
                            ),
                        ),
                    )
                }.getOrDefault(false)
                if (matched) return@withTimeout
                delay(25.milliseconds)
            }
        }
    }

    private fun withThreeNodeMultiGroupCluster(
        groupIds: List<String>,
        block: suspend (List<RaftServer>) -> Unit,
    ) {
        runBlocking {
            withTimeout(30_000L) {
                val ports = findFreePorts(3)
                val peers = listOf(
                    RaftPeer(RaftPeerId("n1"), "127.0.0.1", ports[0]),
                    RaftPeer(RaftPeerId("n2"), "127.0.0.1", ports[1]),
                    RaftPeer(RaftPeerId("n3"), "127.0.0.1", ports[2]),
                )
                val groupConfigs = groupIds.map { groupId -> RaftGroupConfig(id = groupId, peers = peers) }
                val factory = createRaftServerFactory(tempDir)
                val servers = peers.map { peer -> factory.create(peer.id, groupConfigs) }

                servers.forEach { it.start() }
                try {
                    block(servers)
                } finally {
                    servers.reversed().forEach { it.stop() }
                }
            }
        }
    }

    private fun findFreePorts(count: Int): List<Int> {
        val sockets = List(count) { ServerSocket(0) }
        return try {
            sockets.map { it.localPort }
        } finally {
            sockets.forEach { it.close() }
        }
    }
}
