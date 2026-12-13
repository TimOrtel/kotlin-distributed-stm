package io.github.timortel.stm.raft.ratis

import io.github.timortel.stm.raft.RaftGroupConfig
import io.github.timortel.stm.raft.RaftPeerId
import io.github.timortel.stm.raft.RaftServer
import io.github.timortel.stm.raft.RaftServerFactory
import org.apache.ratis.conf.RaftProperties
import java.nio.file.Path

class RatisRaftServerFactory(
    private val storageDirProvider: (RaftPeerId) -> Path,
    private val propertiesFactory: () -> RaftProperties = { RaftProperties() },
) : RaftServerFactory {

    override fun create(serverId: RaftPeerId, groups: List<RaftGroupConfig>): RaftServer =
        RatisRaftServer(
            id = serverId,
            groups = groups,
            storageDir = storageDirProvider(serverId),
            properties = propertiesFactory(),
        )
}
