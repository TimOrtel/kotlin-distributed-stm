package io.github.timortel.stm.raft.ratis

import io.github.timortel.stm.raft.RaftGroup
import io.github.timortel.stm.raft.RaftPeer
import io.github.timortel.stm.raft.RaftPeerId
import io.github.timortel.stm.raft.RaftServer
import io.github.timortel.stm.raft.TransactionAccessEntry
import io.github.timortel.stm.raft.TransactionCommit
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import org.apache.ratis.client.RaftClient
import org.apache.ratis.conf.RaftProperties
import org.apache.ratis.grpc.GrpcConfigKeys
import org.apache.ratis.protocol.Message
import org.apache.ratis.server.RaftServerConfigKeys
import org.apache.ratis.statemachine.StateMachine
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString
import java.nio.file.Path
import java.util.UUID
import kotlin.time.Duration.Companion.milliseconds
import org.apache.ratis.protocol.RaftGroup as RatisGroup
import org.apache.ratis.protocol.RaftGroupId as RatisGroupId
import org.apache.ratis.protocol.RaftPeer as RatisPeer
import org.apache.ratis.protocol.RaftPeerId as RatisPeerId
import org.apache.ratis.server.RaftServer as ApacheRatisServer

class RatisRaftServer(
    override val id: RaftPeerId,
    override val group: RaftGroup,
    private val storageDir: Path,
    private val properties: RaftProperties = RaftProperties(),
    private val stateMachine: StateMachine = RatisStateMachine(),
) : RaftServer() {

    private val selfPeer: RaftPeer = group.peers.find { it.id == id }
        ?: throw IllegalArgumentException("Server peer $id is not part of group ${group.id}")

    init {
        if (stateMachine is RatisStateMachine) {
            stateMachine.commitHandler = stmEngine::applyCommit
        }
    }

    private val lifecycleMutex = Mutex()
    private val clientMutex = Mutex()
    private var ratisServer: ApacheRatisServer? = null
    private var cachedClient: Pair<RatisPeerId, RaftClient>? = null

    private val ratisGroupId: RatisGroupId = RatisGroupId.valueOf(group.id.value)
    private val ratisGroup: RatisGroup = RatisGroup.valueOf(
        ratisGroupId,
        group.peers.map { it.toRatisPeer() },
    )

    override suspend fun start() {
        lifecycleMutex.withLock {
            check(ratisServer == null) { "RaftServer $id is already started" }

            val configuredProperties = RaftProperties(properties).apply {
                RaftServerConfigKeys.setStorageDir(this, listOf(storageDir.toFile()))
                GrpcConfigKeys.Server.setPort(this, selfPeer.port)
            }

            val builtServer = withContext(Dispatchers.IO) {
                ApacheRatisServer.newBuilder()
                    .setGroup(ratisGroup)
                    .setServerId(RatisPeerId.valueOf(id.value))
                    .setProperties(configuredProperties)
                    .setStateMachine(stateMachine)
                    .build()
                    .also { it.start() }
            }

            ratisServer = builtServer
        }
    }

    override suspend fun stop() {
        lifecycleMutex.withLock {
            val runningServer = ratisServer ?: return
            ratisServer = null
            val clientToClose = clientMutex.withLock {
                cachedClient?.second.also { cachedClient = null }
            }
            withContext(Dispatchers.IO) {
                clientToClose?.close()
                runningServer.close()
            }
        }
    }

    override suspend fun forwardCommitToLeader(
        transactionId: UUID,
        accessMap: Map<String, TransactionAccessEntry>,
    ): Boolean {
        val server = ratisServer ?: error("RaftServer $id is not started")
        val division = withContext(Dispatchers.IO) {
            server.getDivision(ratisGroupId)
        }
        val leaderId = awaitLeaderId(division)
        val client = getOrCreateClient(leaderId)

        val payload = TransactionCommit(
            transactionId = transactionId.toString(),
            accessMap = accessMap,
        ).encodeToByteArray()

        val reply = withContext(Dispatchers.IO) {
            client.io().send(Message.valueOf(ByteString.copyFrom(payload)))
        }

        reply.exception?.let { throw it }
        if (!reply.isSuccess) return false
        val content = reply.message.content
        return !content.isEmpty && content.byteAt(0) == 1.toByte()
    }

    private suspend fun getOrCreateClient(leaderId: RatisPeerId): RaftClient =
        clientMutex.withLock {
            val existing = cachedClient
            if (existing != null && existing.first == leaderId) {
                return existing.second
            }

            withContext(Dispatchers.IO) {
                existing?.second?.close()
                RaftClient.newBuilder()
                    .setProperties(RaftProperties(properties))
                    .setRaftGroup(ratisGroup)
                    .setLeaderId(leaderId)
                    .build()
            }.also { newClient ->
                cachedClient = leaderId to newClient
            }
        }

    private suspend fun awaitLeaderId(
        division: ApacheRatisServer.Division,
        timeoutMs: Long = 5_000L,
    ): RatisPeerId {
        val deadline = System.currentTimeMillis() + timeoutMs
        while (true) {
            division.info.leaderId?.let { return it }
            if (System.currentTimeMillis() >= deadline) {
                error("No leader elected for RaftGroup ${group.id} within ${timeoutMs}ms")
            }
            delay(50.milliseconds)
        }
    }

    private fun RaftPeer.toRatisPeer(): RatisPeer =
        RatisPeer.newBuilder()
            .setId(RatisPeerId.valueOf(id.value))
            .setAddress(address)
            .build()
}
