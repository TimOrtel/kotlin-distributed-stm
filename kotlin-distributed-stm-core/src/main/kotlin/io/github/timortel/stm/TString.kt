package io.github.timortel.stm

import io.github.timortel.stm.raft.StmValue

class TString internal constructor(
    id: String,
    groupId: String,
    initialValue: String = "",
) : BasicTVar<String>(id = id, groupId = groupId, initialValue = initialValue) {
    override val toStmValue: (String) -> StmValue = StmValue::StringValue

    override val fromStmValue: (StmValue) -> String = { (it as StmValue.StringValue).value }
}
