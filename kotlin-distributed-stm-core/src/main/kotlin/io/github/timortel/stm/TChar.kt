package io.github.timortel.stm

import io.github.timortel.stm.raft.StmValue

class TChar internal constructor(
    id: String,
    groupId: String,
    initialValue: Char = '\u0000',
) : BasicTVar<Char>(id = id, groupId = groupId, initialValue = initialValue) {
    override val toStmValue: (Char) -> StmValue = StmValue::CharValue

    override val fromStmValue: (StmValue) -> Char = { (it as StmValue.CharValue).value }
}
