package io.github.timortel.stm.raft.ratis

import io.github.timortel.stm.raft.RaftGroup
import io.github.timortel.stm.raft.RaftGroupId
import io.github.timortel.stm.raft.RaftPeer
import io.github.timortel.stm.raft.RaftPeerId
import io.github.timortel.stm.raft.StmValue
import io.github.timortel.stm.raft.TransactionAccessEntry
import io.github.timortel.stm.raft.TransactionCommit
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import org.apache.ratis.client.RaftClient
import org.apache.ratis.conf.RaftProperties
import org.apache.ratis.protocol.Message
import org.apache.ratis.protocol.RaftGroup as RatisGroup
import org.apache.ratis.protocol.RaftGroupId as RatisGroupId
import org.apache.ratis.protocol.RaftPeer as RatisPeer
import org.apache.ratis.protocol.RaftPeerId as RatisPeerId
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString
import org.junit.jupiter.api.io.TempDir
import java.net.ServerSocket
import java.nio.file.Path
import java.util.UUID
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class RatisRaftServerTest {

    @TempDir
    lateinit var tempDir: Path

    @Test
    fun `starts and stops single peer ratis server`() {
        runBlocking {
            val port = findFreePort()
            val peerId = RaftPeerId("n1")
            val group = RaftGroup(
                id = RaftGroupId.random(),
                peers = listOf(RaftPeer(peerId, "127.0.0.1", port)),
            )

            val factory = RatisRaftServerFactory(storageDirProvider = { id -> tempDir.resolve(id.value) })
            val server = factory.create(peerId, group)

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
    fun `atomically forwards commit to leader and invokes state machine`() {
        runBlocking {
            val port = findFreePort()
            val peerId = RaftPeerId("n1")
            val group = RaftGroup(
                id = RaftGroupId.random(),
                peers = listOf(RaftPeer(peerId, "127.0.0.1", port)),
            )

            val appliedCommits = mutableListOf<Pair<UUID, Map<String, TransactionAccessEntry>>>()
            val spyStateMachine = object : RatisStateMachine() {
                override fun applyCommit(
                    transactionId: UUID,
                    accessMap: Map<String, TransactionAccessEntry>,
                ): Boolean {
                    appliedCommits.add(transactionId to accessMap)
                    return super.applyCommit(transactionId, accessMap)
                }
            }

            val server = RatisRaftServer(
                id = peerId,
                group = group,
                storageDir = tempDir.resolve(peerId.value),
                stateMachine = spyStateMachine,
            )

            val txId0 = UUID.randomUUID()
            val txId1 = UUID.randomUUID()
            val txId2 = UUID.randomUUID()

            server.start()
            try {
                val counter = server.atomically(transactionId = txId0) {
                    newTInt("counter", 10)
                }
                val result1 = server.atomically(transactionId = txId1) {
                    val next = counter.read() + 5
                    counter.write(next)
                    next
                }
                val result2 = server.atomically(transactionId = txId2) {
                    counter.read() + 1
                }

                assertEquals(15, result1)
                assertEquals(16, result2)
                assertEquals(
                    listOf(
                        txId0 to mapOf(
                            "counter" to TransactionAccessEntry(
                                initialValue = null,
                                newValue = StmValue.IntValue(10),
                            ),
                        ),
                        txId1 to mapOf(
                            "counter" to TransactionAccessEntry(
                                initialValue = StmValue.IntValue(10),
                                newValue = StmValue.IntValue(15),
                            ),
                        ),
                        txId2 to mapOf(
                            "counter" to TransactionAccessEntry(
                                initialValue = StmValue.IntValue(15),
                                newValue = null,
                            ),
                        ),
                    ),
                    appliedCommits,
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
            val group = RaftGroup(
                id = RaftGroupId.random(),
                peers = listOf(RaftPeer(peerId, "127.0.0.1", port)),
            )

            val server = RatisRaftServer(
                id = peerId,
                group = group,
                storageDir = tempDir.resolve(peerId.value),
            )

            server.start()
            try {
                val counter = server.atomically {
                    newTInt("counter", 10)
                }

                val ratisPeerId = RatisPeerId.valueOf(peerId.value)
                val ratisGroup = RatisGroup.valueOf(
                    RatisGroupId.valueOf(group.id.value),
                    listOf(
                        RatisPeer.newBuilder()
                            .setId(ratisPeerId)
                            .setAddress("127.0.0.1:$port")
                            .build(),
                    ),
                )

                withContext(Dispatchers.IO) {
                    RaftClient.newBuilder()
                        .setProperties(RaftProperties())
                        .setRaftGroup(ratisGroup)
                        .setLeaderId(ratisPeerId)
                        .build()
                        .use { client ->
                            val duplicateCreateReply = client.io().send(
                                Message.valueOf(
                                    ByteString.copyFrom(
                                        TransactionCommit(
                                            transactionId = UUID.randomUUID().toString(),
                                            accessMap = mapOf(
                                                "counter" to TransactionAccessEntry(
                                                    initialValue = null,
                                                    newValue = StmValue.IntValue(50),
                                                ),
                                            ),
                                        ).encodeToByteArray(),
                                    ),
                                ),
                            )
                            assertEquals(0.toByte(), duplicateCreateReply.message.content.byteAt(0))

                            val staleUpdateReply = client.io().send(
                                Message.valueOf(
                                    ByteString.copyFrom(
                                        TransactionCommit(
                                            transactionId = UUID.randomUUID().toString(),
                                            accessMap = mapOf(
                                                "counter" to TransactionAccessEntry(
                                                    initialValue = StmValue.IntValue(9),
                                                    newValue = StmValue.IntValue(99),
                                                ),
                                            ),
                                        ).encodeToByteArray(),
                                    ),
                                ),
                            )
                            assertEquals(0.toByte(), staleUpdateReply.message.content.byteAt(0))
                        }
                }

                assertEquals(10, server.atomically { counter.read() })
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
            val group = RaftGroup(
                id = RaftGroupId.random(),
                peers = listOf(RaftPeer(peerId, "127.0.0.1", port)),
            )
            val server = RatisRaftServer(
                id = peerId,
                group = group,
                storageDir = tempDir.resolve(peerId.value),
            )
            server.start()
            try {
                assertFailsWith<IllegalArgumentException> {
                    server.removePeer(RaftPeerId("missing"))
                }
                assertFailsWith<IllegalArgumentException> {
                    server.removePeer(peerId)
                }
            } finally {
                server.stop()
            }
        }
    }

    @Test
    fun `rejects server id not present in group`() {
        val peerId = RaftPeerId("n1")
        val group = RaftGroup(
            id = RaftGroupId.random(),
            peers = listOf(RaftPeer(peerId, "127.0.0.1", 6000)),
        )

        assertFailsWith<IllegalArgumentException> {
            RatisRaftServer(
                id = RaftPeerId("unknown"),
                group = group,
                storageDir = tempDir.resolve("unknown"),
            )
        }
    }

    private fun findFreePort(): Int =
        ServerSocket(0).use { it.localPort }
}
