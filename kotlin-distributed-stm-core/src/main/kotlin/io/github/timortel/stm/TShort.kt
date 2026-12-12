package io.github.timortel.stm

import io.github.timortel.stm.raft.StmValue

class TShort internal constructor(
    id: String,
    initialValue: Short = 0,
) : BasicTVar<Short>(id = id, initialValue = initialValue) {
    override val toStmValue: (Short) -> StmValue = StmValue::ShortValue

    override val fromStmValue: (StmValue) -> Short = { (it as StmValue.ShortValue).value }
}
