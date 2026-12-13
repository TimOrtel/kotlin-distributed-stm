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
import org.apache.ratis.proto.RaftProtos
import org.apache.ratis.protocol.Message
import org.apache.ratis.protocol.SetConfigurationRequest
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
    group: RaftGroup,
    private val storageDir: Path,
    private val properties: RaftProperties = RaftProperties(),
    private val stateMachine: StateMachine = RatisStateMachine(),
) : RaftServer() {

    private data class CachedClient(
        val leaderId: RatisPeerId,
        val group: RatisGroup,
        val client: RaftClient,
    )

    private val initialGroup: RaftGroup = group

    private val selfPeer: RaftPeer = initialGroup.peers.find { it.id == id }
        ?: throw IllegalArgumentException("Server peer $id is not part of group ${initialGroup.id}")

    override val group: RaftGroup
        get() = ratisServer?.let { server ->
            runCatching { server.getDivision(ratisGroupId).group.toRaftGroup() }.getOrNull()
        } ?: initialGroup

    init {
        if (stateMachine is RatisStateMachine) {
            stateMachine.commitHandler = stmEngine::applyCommit
        }
    }

    private val lifecycleMutex = Mutex()
    private val clientMutex = Mutex()
    private var ratisServer: ApacheRatisServer? = null
    private var cachedClient: CachedClient? = null

    private val ratisGroupId: RatisGroupId = RatisGroupId.valueOf(initialGroup.id.value)
    private val initialRatisGroup: RatisGroup = RatisGroup.valueOf(
        ratisGroupId,
        initialGroup.peers.map { it.toRatisPeer() },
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
                    .setGroup(initialRatisGroup)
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
                cachedClient?.client.also { cachedClient = null }
            }
            withContext(Dispatchers.IO) {
                clientToClose?.close()
                runningServer.close()
            }
        }
    }

    override suspend fun addPeer(peer: RaftPeer) {
        val server = ratisServer ?: error("RaftServer $id is not started")
        val division = withContext(Dispatchers.IO) {
            server.getDivision(ratisGroupId)
        }
        val ratisPeer = peer.toRatisPeer()
        val existingPeers = division.raftConf.getAllPeers(RaftProtos.RaftPeerRole.FOLLOWER)
        if (existingPeers.any { it.id == ratisPeer.id && it.address == ratisPeer.address }) {
            return
        }

        val leaderId = awaitLeaderId(division)
        val client = getOrCreateClient(division, leaderId)
        val arguments = SetConfigurationRequest.Arguments.newBuilder()
            .setMode(SetConfigurationRequest.Mode.ADD)
            .setServersInNewConf(listOf(ratisPeer))
            .build()

        val reply = withContext(Dispatchers.IO) {
            client.admin().setConfiguration(arguments)
        }

        reply.exception?.let { throw it }
        check(reply.isSuccess) { "Failed to add peer $peer to group ${initialGroup.id}" }
    }

    override suspend fun removePeer(peerId: RaftPeerId) {
        val server = ratisServer ?: error("RaftServer $id is not started")
        val division = withContext(Dispatchers.IO) {
            server.getDivision(ratisGroupId)
        }
        val ratisPeerId = RatisPeerId.valueOf(peerId.value)
        val currentPeers = division.raftConf.getAllPeers(RaftProtos.RaftPeerRole.FOLLOWER).toList()
        require(currentPeers.any { it.id == ratisPeerId }) {
            "Peer $peerId is not a member of group ${initialGroup.id}"
        }
        val remainingPeers = currentPeers.filterNot { it.id == ratisPeerId }
        require(remainingPeers.isNotEmpty()) {
            "Cannot remove the last remaining peer $peerId from group ${initialGroup.id}"
        }

        val leaderId = awaitLeaderId(division)
        val client = getOrCreateClient(division, leaderId)
        val arguments = SetConfigurationRequest.Arguments.newBuilder()
            .setMode(SetConfigurationRequest.Mode.COMPARE_AND_SET)
            .setServersInCurrentConf(currentPeers)
            .setServersInNewConf(remainingPeers)
            .build()

        val reply = withContext(Dispatchers.IO) {
            client.admin().setConfiguration(arguments)
        }

        reply.exception?.let { throw it }
        check(reply.isSuccess) { "Failed to remove peer $peerId from group ${initialGroup.id}" }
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
        val client = getOrCreateClient(division, leaderId)

        val payload = TransactionCommit(
            transactionId = transactionId.toString(),
            accessMap = accessMap,
        ).encodeToByteArray()

        val reply = withContext(Dispatchers.IO) {
            client.io().send(Message.valueOf(ByteString.copyFrom(payload)))
        }

        reply.exception?.let { throw it }
        check(reply.isSuccess) { "Raft commit proposal failed for transaction $transactionId" }
        val content = reply.message.content
        return !content.isEmpty && content.byteAt(0) == 1.toByte()
    }

    private suspend fun getOrCreateClient(
        division: ApacheRatisServer.Division,
        leaderId: RatisPeerId,
    ): RaftClient =
        clientMutex.withLock {
            val currentRatisGroup = division.group
            val existing = cachedClient
            if (existing != null && existing.leaderId == leaderId && existing.group == currentRatisGroup) {
                return existing.client
            }

            withContext(Dispatchers.IO) {
                existing?.client?.close()
                RaftClient.newBuilder()
                    .setProperties(RaftProperties(properties))
                    .setRaftGroup(currentRatisGroup)
                    .setLeaderId(leaderId)
                    .build()
            }.also { newClient ->
                cachedClient = CachedClient(leaderId, currentRatisGroup, newClient)
            }
        }

    private suspend fun awaitLeaderId(
        division: ApacheRatisServer.Division,
        timeoutMs: Long = 5_000L,
    ): RatisPeerId {
        val deadline = System.currentTimeMillis() + timeoutMs
        while (true) {
            val leaderId = division.info.leaderId
            if (leaderId != null && division.group.getPeer(leaderId) != null) {
                return leaderId
            }
            if (System.currentTimeMillis() >= deadline) {
                error("No leader elected for RaftGroup ${initialGroup.id} within ${timeoutMs}ms")
            }
            delay(50.milliseconds)
        }
    }

    private fun RaftPeer.toRatisPeer(): RatisPeer =
        RatisPeer.newBuilder()
            .setId(RatisPeerId.valueOf(id.value))
            .setAddress(address)
            .build()

    private fun RatisGroup.toRaftGroup(): RaftGroup {
        val mappedPeers = peers.map { ratisPeer ->
            val separatorIndex = ratisPeer.address.lastIndexOf(':')
            require(separatorIndex > 0 && separatorIndex < ratisPeer.address.lastIndex) {
                "Invalid Ratis peer address '${ratisPeer.address}' for peer ${ratisPeer.id}"
            }
            RaftPeer(
                id = RaftPeerId(ratisPeer.id.toString()),
                host = ratisPeer.address.substring(0, separatorIndex),
                port = ratisPeer.address.substring(separatorIndex + 1).toInt(),
            )
        }
        return RaftGroup(
            id = initialGroup.id,
            peers = mappedPeers,
        )
    }
}
