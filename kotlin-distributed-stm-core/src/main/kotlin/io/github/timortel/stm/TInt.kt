package io.github.timortel.stm

import io.github.timortel.stm.internal.TVarState

class TInt internal constructor(
    override val id: String,
    initialValue: Int = 0,
) : TVar<Int> {
    init {
        require(id.isNotBlank()) { "TInt id must not be blank" }
    }

    internal val state: TVarState<Int> = TVarState(initialValue)
}
