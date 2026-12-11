package io.github.timortel.stm.raft.ratis

import io.github.timortel.stm.raft.RaftGroup
import io.github.timortel.stm.raft.RaftPeer
import io.github.timortel.stm.raft.RaftPeerId
import io.github.timortel.stm.raft.RaftServer
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import org.apache.ratis.conf.RaftProperties
import org.apache.ratis.grpc.GrpcConfigKeys
import org.apache.ratis.server.RaftServerConfigKeys
import org.apache.ratis.statemachine.StateMachine
import org.apache.ratis.statemachine.impl.BaseStateMachine
import java.nio.file.Path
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
    private val stateMachine: StateMachine = object : BaseStateMachine() {},
) : RaftServer {

    private val selfPeer: RaftPeer = group.peers.find { it.id == id }
        ?: throw IllegalArgumentException("Server peer $id is not part of group ${group.id}")

    private val lifecycleMutex = Mutex()
    private var ratisServer: ApacheRatisServer? = null

    override suspend fun start() {
        lifecycleMutex.withLock {
            check(ratisServer == null) { "RaftServer $id is already started" }

            val configuredProperties = RaftProperties(properties).apply {
                RaftServerConfigKeys.setStorageDir(this, listOf(storageDir.toFile()))
                GrpcConfigKeys.Server.setPort(this, selfPeer.port)
            }

            val ratisGroup = RatisGroup.valueOf(
                RatisGroupId.valueOf(group.id.value),
                group.peers.map { it.toRatisPeer() },
            )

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
            withContext(Dispatchers.IO) {
                runningServer.close()
            }
        }
    }

    private fun RaftPeer.toRatisPeer(): RatisPeer =
        RatisPeer.newBuilder()
            .setId(RatisPeerId.valueOf(id.value))
            .setAddress(address)
            .build()
}
