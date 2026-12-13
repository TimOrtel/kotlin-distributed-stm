package io.github.timortel.stm

import io.github.timortel.stm.raft.StmValue

class TByte internal constructor(
    id: String,
    groupId: String,
    initialValue: Byte = 0,
) : BasicTVar<Byte>(id = id, groupId = groupId, initialValue = initialValue) {
    override val toStmValue: (Byte) -> StmValue = StmValue::ByteValue

    override val fromStmValue: (StmValue) -> Byte = { (it as StmValue.ByteValue).value }
}
