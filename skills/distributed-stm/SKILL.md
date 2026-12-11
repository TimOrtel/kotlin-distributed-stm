---
name: distributed-stm
description: Architecture, module boundaries, and design rules for kotlin-distributed-stm: a Kotlin distributed STM library based on Arrow STM and backed by a pluggable Raft consensus abstraction with separate backend artifacts (such as Apache Ratis). Use whenever creating modules, designing APIs, or implementing STM or Raft integration code.
---

# Distributed STM (`kotlin-distributed-stm`)

This skill defines the core architectural decisions and constraints for building a distributed Software Transactional Memory (STM) library in Kotlin in this repository.

## Core Principles

1. **Distributed STM in Kotlin**
   - The goal of this project is a distributed STM library written in Kotlin (JVM, coroutines-first; see `gradle/libs.versions.toml` and `buildSrc/src/main/kotlin/kotlin-jvm.gradle.kts`).

2. **Consensus via Raft — Do Not Implement Raft**
   - Consensus is provided by Raft, **never** by a custom Raft implementation written in this project.
   - Do not implement Raft internals (leader election, log replication, AppendEntries/RequestVote RPCs, Raft log persistence, etc.) from scratch.
   - Instead, delegate consensus entirely to existing Raft libraries (for example, **Apache Ratis**).

3. **Raft Abstraction Layer + Separate Adapter Artifacts**
   - Define a **Raft abstraction layer** within this project so the STM core does not depend on any specific Raft library.
   - Implement each concrete Raft backend in its own **dedicated Gradle subproject / artifact** that depends on the abstraction layer and the chosen Raft library (e.g., an Apache Ratis implementation artifact).
   - Keep library-specific types, configurations, RPC/transport details, and dependencies strictly encapsulated inside their respective adapter modules.

4. **In-Project STM Implementation Based on Arrow STM**
   - The STM implementation itself must be **part of this project** rather than relying on an external STM runtime.
   - Base the design, abstractions, and transactional semantics on **Arrow STM** (`arrow-fx-stm` concepts such as `STM` transaction scope, `TVar`, `atomically`, `retry`, `orElse`, optimistic concurrency control with read/write logs, and validation/commit phases), adapted for distributed, replicated execution over the Raft abstraction.

## Module & Dependency Boundaries

Keep module responsibilities cleanly separated when structuring `settings.gradle.kts`:

- **Raft Abstraction Module** (e.g., `:raft-api` or part of core contracts):
  - Library-agnostic interfaces/models for replicated state machine execution, command submission/proposal, state snapshots/restoration, node/cluster lifecycle, and error/leadership semantics.
  - Must have **zero** dependencies on any concrete Raft library (no Ratis, JRaft, etc.).
- **STM Core Module** (e.g., `:stm-core` or `:distributed-stm`):
  - Contains the Arrow STM-inspired distributed STM implementation (`TVar`, `STM` DSL, transaction log, conflict detection, distributed commit coordination).
  - Depends only on the Raft abstraction layer (plus Kotlin standard/kotlinx libraries), never on concrete Raft implementations.
- **Raft Implementation Artifacts** (e.g., `:raft-ratis`, etc.):
  - Separate Gradle modules producing separate artifacts, each adapting a specific Raft library (starting with Apache Ratis) to the project's Raft abstraction layer.
- **Examples / App / Integration Tests**:
  - Wire together the STM core and one or more Raft adapter artifacts to demonstrate and test multi-node distributed transactions.

## Implementation Guidelines

### STM Design (Arrow STM Basis)
- Preserve Arrow STM's ergonomic, composable transaction model (`atomically { ... }`, `TVar`, `read`/`write`, `retry`, `orElse`, `check`).
- Execute transaction bodies speculatively against a local transaction log (tracking reads/versions and buffered writes) before proposing the commit to consensus.
- Integrate cleanly with Kotlin `suspend` functions and structured concurrency (`kotlinx.coroutines`), while keeping STM invariants clear (e.g., avoiding arbitrary non-transactional side effects inside retryable transaction blocks).

### Distributed Commit & Consensus Integration
- Treat Raft as a **replicated state machine**:
  - Only **committed** transactions become durable/visible across the cluster.
  - State machine application of committed Raft log entries must be **deterministic** across all replicas so every node derives identical `TVar` state and conflict-validation results.
  - Handle optimistic concurrency validation deterministically at commit/apply time (e.g., verifying read-set versions/values against current committed state before applying writes, retrying/aborting on conflict).
  - Account for Raft-specific distributed concerns at the abstraction boundary: leader forwarding/not-leader errors, timeouts, serialization of transaction payloads/commands, and snapshotting/log compaction of `TVar` state.
