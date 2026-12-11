package io.github.timortel.stm.raft

import java.util.UUID

@JvmInline
value class RaftGroupId(val value: UUID) {
    companion object {
        fun random(): RaftGroupId = RaftGroupId(UUID.randomUUID())

        fun fromString(uuid: String): RaftGroupId = RaftGroupId(UUID.fromString(uuid))

        fun fromName(name: String): RaftGroupId {
            require(name.isNotBlank()) { "RaftGroupId name must not be blank" }
            return RaftGroupId(UUID.nameUUIDFromBytes(name.toByteArray(Charsets.UTF_8)))
        }
    }
}
