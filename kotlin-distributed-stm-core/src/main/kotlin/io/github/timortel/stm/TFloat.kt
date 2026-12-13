package io.github.timortel.stm

import io.github.timortel.stm.raft.StmValue

class TFloat internal constructor(
    id: String,
    groupId: String,
    initialValue: Float = 0f,
) : BasicTVar<Float>(id = id, groupId = groupId, initialValue = initialValue) {
    override val toStmValue: (Float) -> StmValue = StmValue::FloatValue

    override val fromStmValue: (StmValue) -> Float = { (it as StmValue.FloatValue).value }
}
