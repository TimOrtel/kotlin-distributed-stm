package io.github.timortel.stm.raft.ratis

import io.github.timortel.stm.raft.RaftGroup
import io.github.timortel.stm.raft.RaftGroupConfig
import io.github.timortel.stm.raft.RaftGroupId
import io.github.timortel.stm.raft.RaftPeer
import io.github.timortel.stm.raft.RaftPeerId
import io.github.timortel.stm.raft.TransactionAccessEntry
import io.github.timortel.stm.raft.TransactionCommit
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import org.apache.ratis.client.RaftClient
import org.apache.ratis.conf.RaftProperties
import org.apache.ratis.proto.RaftProtos
import org.apache.ratis.protocol.Message
import org.apache.ratis.protocol.SetConfigurationRequest
import org.apache.ratis.statemachine.StateMachine
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString
import java.util.UUID
import kotlin.time.Duration.Companion.milliseconds
import org.apache.ratis.protocol.RaftGroup as RatisGroup
import org.apache.ratis.protocol.RaftGroupId as RatisGroupId
import org.apache.ratis.protocol.RaftPeer as RatisPeer
import org.apache.ratis.protocol.RaftPeerId as RatisPeerId
import org.apache.ratis.server.RaftServer as ApacheRatisServer

class RatisRaftGroup internal constructor(
    private val serverId: RaftPeerId,
    private val initialConfig: RaftGroupConfig,
    private val properties: RaftProperties,
    internal val stateMachine: StateMachine,
) : RaftGroup() {

    private data class CachedClient(
        val leaderId: RatisPeerId,
        val group: RatisGroup,
        val client: RaftClient,
    )

    override val id: String = initialConfig.id

    internal val ratisGroupId: RatisGroupId = RatisGroupId.valueOf(RaftGroupId.fromName(id).value)
    internal val initialRatisGroup: RatisGroup = RatisGroup.valueOf(
        ratisGroupId,
        initialConfig.peers.map { it.toRatisPeer() },
    )

    private val clientMutex = Mutex()

    @Volatile
    private var ratisServer: ApacheRatisServer? = null
    private var cachedClient: CachedClient? = null

    override val peers: List<RaftPeer>
        get() = ratisServer?.let { server ->
            runCatching { server.getDivision(ratisGroupId).group.toRaftPeers() }.getOrNull()
        } ?: initialConfig.peers

    internal fun attachServer(server: ApacheRatisServer) {
        ratisServer = server
    }

    internal suspend fun detachServer() {
        ratisServer = null
        val clientToClose = clientMutex.withLock {
            cachedClient?.client.also { cachedClient = null }
        }
        withContext(Dispatchers.IO) {
            clientToClose?.close()
        }
    }

    override suspend fun addPeer(peer: RaftPeer) {
        val server = ratisServer ?: error("RaftServer $serverId is not started")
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
        check(reply.isSuccess) { "Failed to add peer $peer to group $id" }
    }

    override suspend fun removePeer(peerId: RaftPeerId) {
        val server = ratisServer ?: error("RaftServer $serverId is not started")
        val division = withContext(Dispatchers.IO) {
            server.getDivision(ratisGroupId)
        }
        val ratisPeerId = RatisPeerId.valueOf(peerId.value)
        val currentPeers = division.raftConf.getAllPeers(RaftProtos.RaftPeerRole.FOLLOWER).toList()
        require(currentPeers.any { it.id == ratisPeerId }) {
            "Peer $peerId is not a member of group $id"
        }
        val remainingPeers = currentPeers.filterNot { it.id == ratisPeerId }
        require(remainingPeers.isNotEmpty()) {
            "Cannot remove the last remaining peer $peerId from group $id"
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
        check(reply.isSuccess) { "Failed to remove peer $peerId from group $id" }
    }

    override suspend fun forwardCommitToLeader(
        transactionId: UUID,
        accessMap: Map<String, TransactionAccessEntry>,
    ): Boolean {
        val server = ratisServer ?: error("RaftServer $serverId is not started")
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
        check(reply.isSuccess) { "Raft commit proposal failed for transaction $transactionId in group $id" }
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
                error("No leader elected for RaftGroup $id within ${timeoutMs}ms")
            }
            delay(50.milliseconds)
        }
    }

    private fun RaftPeer.toRatisPeer(): RatisPeer =
        RatisPeer.newBuilder()
            .setId(RatisPeerId.valueOf(id.value))
            .setAddress(address)
            .build()

    private fun RatisGroup.toRaftPeers(): List<RaftPeer> =
        peers.map { ratisPeer ->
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
}
