package io.github.timortel.stm.integration

import io.github.timortel.stm.Stm
import io.github.timortel.stm.TVar
import io.github.timortel.stm.getTSerializable
import io.github.timortel.stm.newTSerializable
import io.github.timortel.stm.raft.RaftGroup
import io.github.timortel.stm.raft.RaftGroupId
import io.github.timortel.stm.raft.RaftPeer
import io.github.timortel.stm.raft.RaftPeerId
import io.github.timortel.stm.raft.RaftServer
import io.github.timortel.stm.raft.RaftServerFactory
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.serialization.Serializable
import org.junit.jupiter.api.io.TempDir
import java.net.ServerSocket
import java.nio.file.Path
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.time.Duration.Companion.milliseconds

abstract class AbstractDistributedStmIntegrationTest {

    @TempDir
    lateinit var tempDir: Path

    @Serializable
    protected data class AuditState(
        val updates: Int,
        val lastActor: String = "",
    )

    protected abstract fun createRaftServerFactory(baseDir: Path): RaftServerFactory

    @Test
    fun `executes transactions across all three servers and converges basic TVars to identical state`() {
        withThreeNodeCluster { (server1, server2, server3) ->
            server1.atomically {
                newTInt("counter", 0)
                newTString("label", "init")
                newTBoolean("active", false)
            }

            // Ensure all three servers have replicated the newly created TVars before transacting on each
            listOf(server1, server2, server3).forEach { server ->
                awaitTVar(server) { getTInt("counter") }
                awaitTVar(server) { getTString("label") }
                awaitTVar(server) { getTBoolean("active") }
            }

            server1.atomically {
                val counter = getTInt("counter")!!
                val label = getTString("label")!!
                val active = getTBoolean("active")!!

                counter.write(counter.read() + 10)
                label.write("s1")
                active.write(true)
            }

            server2.atomically {
                val counter = getTInt("counter")!!
                val label = getTString("label")!!

                counter.write(counter.read() + 20)
                label.write("${label.read()}-s2")
            }

            server3.atomically {
                val counter = getTInt("counter")!!
                val label = getTString("label")!!
                val active = getTBoolean("active")!!

                counter.write(counter.read() + 30)
                label.write("${label.read()}-s3")
                active.write(!active.read())
            }

            val expected = Triple(60, "s1-s2-s3", false)
            listOf(server1, server2, server3).forEach { server ->
                val state = server.atomically {
                    Triple(
                        getTInt("counter")!!.read(),
                        getTString("label")!!.read(),
                        getTBoolean("active")!!.read(),
                    )
                }
                assertEquals(expected, state, "Server ${server.id} converged to unexpected state")
            }
        }
    }

    @Test
    fun `executes transactions creating distinct TVars on each server and verifies identical cluster state`() {
        withThreeNodeCluster { (server1, server2, server3) ->
            server1.atomically { newTLong("from-n1", 100L) }
            server2.atomically { newTDouble("from-n2", 2.5) }
            server3.atomically { newTString("from-n3", "hello") }

            listOf(server1, server2, server3).forEach { server ->
                awaitTVar(server) { getTLong("from-n1") }
                awaitTVar(server) { getTDouble("from-n2") }
                awaitTVar(server) { getTString("from-n3") }
            }

            server2.atomically {
                val v1 = getTLong("from-n1")!!
                v1.write(v1.read() + 50L)
            }
            server3.atomically {
                val v2 = getTDouble("from-n2")!!
                v2.write(v2.read() * 3.0)
            }
            server1.atomically {
                val v3 = getTString("from-n3")!!
                v3.write("${v3.read()}-cluster")
            }

            val expected = Triple(150L, 7.5, "hello-cluster")
            listOf(server1, server2, server3).forEach { server ->
                val state = server.atomically {
                    Triple(
                        getTLong("from-n1")!!.read(),
                        getTDouble("from-n2")!!.read(),
                        getTString("from-n3")!!.read(),
                    )
                }
                assertEquals(expected, state, "Server ${server.id} diverged")
            }
        }
    }

    @Test
    fun `executes concurrent transactions across all three servers without lost updates`() {
        withThreeNodeCluster { (server1, server2, server3) ->
            server1.atomically {
                newTInt("shared-counter", 0)
                newTSerializable("audit", AuditState(updates = 0, lastActor = "init"))
            }

            listOf(server1, server2, server3).forEach { server ->
                awaitTVar(server) { getTInt("shared-counter") }
                awaitTVar(server) { getTSerializable<AuditState>("audit") }
            }

            val incrementsPerServer = 5
            val servers = listOf(server1, server2, server3)
            coroutineScope {
                servers.forEach { server ->
                    launch(Dispatchers.Default) {
                        repeat(incrementsPerServer) {
                            server.atomically {
                                val counter = getTInt("shared-counter")!!
                                val audit = getTSerializable<AuditState>("audit")!!

                                counter.write(counter.read() + 1)
                                val currentAudit = audit.read()
                                audit.write(currentAudit.copy(updates = currentAudit.updates + 1))
                            }
                        }
                    }
                }
            }

            val expectedCount = servers.size * incrementsPerServer
            servers.forEach { server ->
                val (counterValue, auditValue) = server.atomically {
                    getTInt("shared-counter")!!.read() to getTSerializable<AuditState>("audit")!!.read()
                }
                assertEquals(expectedCount, counterValue, "Counter mismatch on ${server.id}")
                assertEquals(expectedCount, auditValue.updates, "Audit mismatch on ${server.id}")
            }
        }
    }

    private suspend fun <T, V : TVar<T>> awaitTVar(
        server: RaftServer,
        timeoutMs: Long = 10_000L,
        lookup: Stm.() -> V?,
    ): V = withTimeout(timeoutMs.milliseconds) {
        while (true) {
            val found = server.atomically { lookup() }
            if (found != null) return@withTimeout found
            delay(25.milliseconds)
        }
        @Suppress("UNREACHABLE_CODE")
        error("Unreachable")
    }

    private fun withThreeNodeCluster(block: suspend (List<RaftServer>) -> Unit) {
        runBlocking {
            withTimeout(30_000L) {
                val ports = findFreePorts(3)
                val peers = listOf(
                    RaftPeer(RaftPeerId("n1"), "127.0.0.1", ports[0]),
                    RaftPeer(RaftPeerId("n2"), "127.0.0.1", ports[1]),
                    RaftPeer(RaftPeerId("n3"), "127.0.0.1", ports[2]),
                )
                val group = RaftGroup(
                    id = RaftGroupId.random(),
                    peers = peers,
                )
                val factory = createRaftServerFactory(tempDir)
                val servers = peers.map { peer -> factory.create(peer.id, group) }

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
