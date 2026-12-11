package io.github.timortel.stm

import io.github.timortel.stm.internal.Entry
import io.github.timortel.stm.internal.STMTransaction
import io.github.timortel.stm.raft.RaftGroup
import io.github.timortel.stm.raft.RaftGroupId
import io.github.timortel.stm.raft.RaftPeer
import io.github.timortel.stm.raft.RaftPeerId
import kotlinx.coroutines.runBlocking
import java.util.UUID
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotEquals
import kotlin.test.assertTrue

class STMTest {

    private val testGroup = RaftGroup(
        id = RaftGroupId.random(),
        peers = listOf(RaftPeer(RaftPeerId("n1"), "127.0.0.1", 6000)),
    )

    @Test
    fun `atomically reads initial TInt value`() = runBlocking {
        val counter = testGroup.newTInt("counter-read", 42)

        val result = testGroup.atomically {
            counter.read()
        }

        assertEquals("counter-read", counter.id)
        assertEquals(42, result)
    }

    @Test
    fun `atomically buffers writes for subsequent reads within the same transaction`() = runBlocking {
        val counter = testGroup.newTInt("counter-write", 10)

        val result = testGroup.atomically {
            counter.write(20)
            counter.write(counter.read() + 5)
            counter.read()
        }

        assertEquals(25, result)
    }

    @Test
    fun `newTInt rejects blank or duplicate ids`() {
        assertFailsWith<IllegalArgumentException> {
            testGroup.newTInt(" ")
        }

        testGroup.newTInt("unique-id")
        assertFailsWith<IllegalArgumentException> {
            testGroup.newTInt("unique-id")
        }
    }

    @Test
    fun `transactions default to unique random uuids and accept custom ids`() = runBlocking {
        val tx1 = STMTransaction(testGroup)
        val tx2 = STMTransaction(testGroup)
        assertNotEquals(tx1.id, tx2.id)

        val customId = UUID.randomUUID()
        val counter = testGroup.newTInt("counter-custom-tx-id", 7)
        val value = testGroup.atomically(transactionId = customId) {
            counter.read()
        }
        assertEquals(7, value)
        assertEquals(customId, STMTransaction(testGroup, customId).id)
    }

    @Test
    fun `forwardCommitToLeader accepts transaction id and variable access map`() = runBlocking {
        val committed = testGroup.forwardCommitToLeader(
            transactionId = UUID.randomUUID(),
            accessMap = mapOf("counter" to Entry(0, 1)),
        )

        assertTrue(committed)
    }
}
