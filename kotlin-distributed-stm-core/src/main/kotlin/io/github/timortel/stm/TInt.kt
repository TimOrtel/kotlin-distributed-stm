package io.github.timortel.stm

import io.github.timortel.stm.raft.StmValue

class TInt internal constructor(
    id: String,
    groupId: String,
    initialValue: Int = 0,
) : BasicTVar<Int>(id = id, groupId = groupId, initialValue = initialValue) {
    override val toStmValue: (Int) -> StmValue = StmValue::IntValue

    override val fromStmValue: (StmValue) -> Int = { (it as StmValue.IntValue).value }
}
