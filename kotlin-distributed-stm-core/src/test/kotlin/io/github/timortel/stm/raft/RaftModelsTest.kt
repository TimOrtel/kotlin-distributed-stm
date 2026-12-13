package io.github.timortel.stm.raft

import java.util.UUID
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class RaftModelsTest {

    @Test
    fun `peer exposes host port and formatted address`() {
        val peer = RaftPeer(RaftPeerId("n1"), "127.0.0.1", 6000)

        assertEquals(RaftPeerId("n1"), peer.id)
        assertEquals("127.0.0.1:6000", peer.address)
    }

    @Test
    fun `group config validates non-blank id, non-empty and unique peer ids`() {
        val peer1 = RaftPeer(RaftPeerId("n1"), "127.0.0.1", 6001)
        val peer2 = RaftPeer(RaftPeerId("n2"), "127.0.0.1", 6002)

        val config = RaftGroupConfig("test-group", listOf(peer1, peer2))
        assertEquals(2, config.peers.size)
        assertEquals("test-group", config.id)

        assertFailsWith<IllegalArgumentException> {
            RaftGroupConfig(" ", listOf(peer1))
        }
        assertFailsWith<IllegalArgumentException> {
            RaftGroupConfig("test-group", emptyList())
        }
        assertFailsWith<IllegalArgumentException> {
            RaftGroupConfig("test-group", listOf(peer1, peer1.copy(port = 6003)))
        }
    }

    @Test
    fun `group id can be parsed from uuid string`() {
        val uuid = UUID.randomUUID()
        assertEquals(RaftGroupId(uuid), RaftGroupId.fromString(uuid.toString()))
    }
}
