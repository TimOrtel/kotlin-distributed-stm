package io.github.timortel.stm

import io.github.timortel.stm.raft.StmValue

class TBoolean internal constructor(
    id: String,
    groupId: String,
    initialValue: Boolean = false,
) : BasicTVar<Boolean>(id = id, groupId = groupId, initialValue = initialValue) {
    override val toStmValue: (Boolean) -> StmValue = StmValue::BooleanValue

    override val fromStmValue: (StmValue) -> Boolean = { (it as StmValue.BooleanValue).value }
}
