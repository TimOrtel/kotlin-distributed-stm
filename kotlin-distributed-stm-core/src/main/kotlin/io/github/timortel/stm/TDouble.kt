package io.github.timortel.stm

import io.github.timortel.stm.raft.StmValue

class TDouble internal constructor(
    id: String,
    initialValue: Double = 0.0,
) : BasicTVar<Double>(id = id, initialValue = initialValue) {
    override val toStmValue: (Double) -> StmValue = StmValue::DoubleValue

    override val fromStmValue: (StmValue) -> Double = { (it as StmValue.DoubleValue).value }
}
