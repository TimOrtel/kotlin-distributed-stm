package io.github.timortel.stm.raft.ratis

import io.github.timortel.stm.raft.RaftGroup
import io.github.timortel.stm.raft.RaftGroupConfig
import io.github.timortel.stm.raft.RaftPeerId
import io.github.timortel.stm.raft.RaftServer
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import org.apache.ratis.conf.RaftProperties
import org.apache.ratis.grpc.GrpcConfigKeys
import org.apache.ratis.protocol.ClientId
import org.apache.ratis.protocol.GroupManagementRequest
import org.apache.ratis.server.RaftServerConfigKeys
import org.apache.ratis.statemachine.StateMachine
import java.nio.file.Path
import org.apache.ratis.protocol.RaftGroupId as RatisGroupId
import org.apache.ratis.protocol.RaftPeerId as RatisPeerId
import org.apache.ratis.server.RaftServer as ApacheRatisServer

class RatisRaftServer(
    override val id: RaftPeerId,
    groups: List<RaftGroupConfig>,
    private val storageDir: Path,
    private val properties: RaftProperties = RaftProperties(),
    stateMachineFactory: (groupId: String) -> StateMachine = { RatisStateMachine() },
) : RaftServer() {

    constructor(
        id: RaftPeerId,
        group: RaftGroupConfig,
        storageDir: Path,
        properties: RaftProperties = RaftProperties(),
        stateMachine: StateMachine = RatisStateMachine(),
    ) : this(
        id = id,
        groups = listOf(group),
        storageDir = storageDir,
        properties = properties,
        stateMachineFactory = { stateMachine },
    )

    private val selfPort: Int
    private val ratisGroups: List<RatisRaftGroup>
    private val groupsByRatisId: Map<RatisGroupId, RatisRaftGroup>

    override val groups: List<RaftGroup>
        get() = ratisGroups

    private val lifecycleMutex = Mutex()
    private var ratisServer: ApacheRatisServer? = null

    init {
        require(groups.isNotEmpty()) { "RaftServer $id must belong to at least one RaftGroup" }
        require(groups.distinctBy { it.id }.size == groups.size) {
            "RaftGroup IDs must be unique on RaftServer $id"
        }

        val selfPorts = groups.map { config ->
            val selfPeer = config.peers.find { it.id == id }
                ?: throw IllegalArgumentException("Server peer $id is not part of group ${config.id}")
            selfPeer.port
        }.distinct()
        require(selfPorts.size == 1) {
            "All RaftGroups on server $id must share the same port, found $selfPorts"
        }
        selfPort = selfPorts.single()

        ratisGroups = groups.map { config ->
            val stateMachine = stateMachineFactory(config.id)
            if (stateMachine is RatisStateMachine) {
                stateMachine.commitHandler = stmEngine::applyCommit
            }
            RatisRaftGroup(
                serverId = id,
                initialConfig = config,
                properties = properties,
                stateMachine = stateMachine,
            )
        }
        groupsByRatisId = ratisGroups.associateBy { it.ratisGroupId }
    }

    override suspend fun start() {
        lifecycleMutex.withLock {
            check(ratisServer == null) { "RaftServer $id is already started" }

            val configuredProperties = RaftProperties(properties).apply {
                RaftServerConfigKeys.setStorageDir(this, listOf(storageDir.toFile()))
                GrpcConfigKeys.Server.setPort(this, selfPort)
            }

            val ratisSelfPeerId = RatisPeerId.valueOf(id.value)
            val clientId = ClientId.randomId()

            val builtServer = withContext(Dispatchers.IO) {
                ApacheRatisServer.newBuilder()
                    .setGroup(ratisGroups.first().initialRatisGroup)
                    .setServerId(ratisSelfPeerId)
                    .setProperties(configuredProperties)
                    .setStateMachineRegistry { ratisGroupId ->
                        groupsByRatisId[ratisGroupId]?.stateMachine
                            ?: error("No StateMachine registered for RaftGroupId $ratisGroupId")
                    }
                    .build()
                    .also { server ->
                        server.start()
                        ratisGroups.drop(1).forEachIndexed { index, extraGroup ->
                            val reply = server.groupManagement(
                                GroupManagementRequest.newAdd(
                                    clientId,
                                    ratisSelfPeerId,
                                    index.toLong() + 1L,
                                    extraGroup.initialRatisGroup,
                                ),
                            )
                            reply.exception?.let { throw it }
                            check(reply.isSuccess) {
                                "Failed to add RaftGroup '${extraGroup.id}' to server $id"
                            }
                        }
                    }
            }

            ratisGroups.forEach { it.attachServer(builtServer) }
            ratisServer = builtServer
        }
    }

    override suspend fun stop() {
        lifecycleMutex.withLock {
            val runningServer = ratisServer ?: return
            ratisServer = null
            ratisGroups.forEach { it.detachServer() }
            withContext(Dispatchers.IO) {
                runningServer.close()
            }
        }
    }
}
