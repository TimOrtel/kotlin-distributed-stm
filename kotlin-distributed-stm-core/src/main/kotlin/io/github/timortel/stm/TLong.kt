package io.github.timortel.stm

import io.github.timortel.stm.raft.StmValue

class TLong internal constructor(
    id: String,
    groupId: String,
    initialValue: Long = 0L,
) : BasicTVar<Long>(id = id, groupId = groupId, initialValue = initialValue) {
    override val toStmValue: (Long) -> StmValue = StmValue::LongValue

    override val fromStmValue: (StmValue) -> Long = { (it as StmValue.LongValue).value }
}
