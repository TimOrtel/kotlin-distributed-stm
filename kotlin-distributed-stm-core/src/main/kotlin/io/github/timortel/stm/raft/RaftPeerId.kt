package io.github.timortel.stm.raft

@JvmInline
value class RaftPeerId(val value: String) {
    init {
        require(value.isNotBlank()) { "RaftPeerId must not be blank" }
    }
}
