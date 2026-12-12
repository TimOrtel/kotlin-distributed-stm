package io.github.timortel.stm.integration

import io.github.timortel.stm.raft.RaftServerFactory
import io.github.timortel.stm.raft.ratis.RatisRaftServerFactory
import java.nio.file.Path

class RatisDistributedStmIntegrationTest : AbstractDistributedStmIntegrationTest() {
    override fun createRaftServerFactory(baseDir: Path): RaftServerFactory =
        RatisRaftServerFactory(storageDirProvider = { id -> baseDir.resolve(id.value) })
}
