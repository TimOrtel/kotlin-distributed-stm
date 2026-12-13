package io.github.timortel.stm

import io.github.timortel.stm.raft.StmValue

interface TVar<T> {
    val id: String
    val groupId: String

    val toStmValue: (T) -> StmValue

    val fromStmValue: (StmValue) -> T
}
