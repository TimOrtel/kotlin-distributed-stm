package io.github.timortel.stm

import io.github.timortel.stm.internal.TVarState

sealed class BasicTVar<T> protected constructor(
    override val id: String,
    override val groupId: String,
    initialValue: T,
) : TVar<T> {
    init {
        require(id.isNotBlank()) { "${this::class.simpleName ?: "TVar"} id must not be blank" }
        require(groupId.isNotBlank()) { "${this::class.simpleName ?: "TVar"} groupId must not be blank" }
    }

    internal val state: TVarState<T> = TVarState(initialValue)
}
