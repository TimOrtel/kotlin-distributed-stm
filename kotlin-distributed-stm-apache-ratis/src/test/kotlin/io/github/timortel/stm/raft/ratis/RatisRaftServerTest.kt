package io.github.timortel.stm.raft.ratis

import io.github.timortel.stm.raft.RaftGroup
import io.github.timortel.stm.raft.RaftGroupId
import io.github.timortel.stm.raft.RaftPeer
import io.github.timortel.stm.raft.RaftPeerId
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.io.TempDir
import java.net.ServerSocket
import java.nio.file.Path
import kotlin.test.Test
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
