# Aura + GRANDPA 逐块 Finality 简化方案

详细版本参见 [`deterministic-finality-scheme.md`](deterministic-finality-scheme.md)。本文只保留核心逻辑。

## 1. 目标与结论

目标：区块 `H` 没有 finalized 之前，不允许生产区块 `H + 1`。

方案可行，使用：

- Aura：确定当前 slot 的 proposer；
- GRANDPA：通过超过 `2/3` 权重的投票 finalize 当前区块；
- Finality Gate：只有 finalized head 才能成为新区块父块。

协议保证 finalized chain 不分叉，但网络延迟时仍可能短暂出现同高度候选区块。GRANDPA 最终只会 finalize 其中一个。

## 2. 五条核心规则

### 规则一：新区块只能基于 finalized head

生产新区块前必须满足：

```text
parent_hash  == client.info().finalized_hash
block_number == client.info().finalized_number + 1
```

因此不允许在未 finalized 区块上继续增加高度：

```text
F finalized ── B unfinalized ── C   // C 不允许生产
```

### 规则二：Aura 决定 proposer

继续复用 Aura 的轮值规则：

```text
leader(slot) = authorities[slot % authorities.len()]
```

每个 slot 只有对应 leader 可以生产当前高度的候选区块。

### 规则三：看到候选后停止继续 proposal

如果节点已经看到 finalized head 的合法子块，后续 slot 不再创建新的 candidate，而是等待 GRANDPA finalize。

如果前一个 proposer 离线，没有产生 candidate，下一个 slot 的 leader 可以继续 proposal，从而避免永久停链。

### 规则四：GRANDPA 直接投当前 candidate

GRANDPA 必须允许直接投票给当前 best candidate，不能继续使用默认的“落后 best block”规则：

```rust
voting_rule: grandpa::VotingRulesBuilder::new().build()
```

流程是：

```text
Candidate
   ↓
GRANDPA Prevote
   ↓
GRANDPA Precommit
   ↓
超过 2/3 权重
   ↓
Client finalized Candidate
```

### 规则五：收到 finality 后开放下一高度

Coordinator 监听 Client finality notification。收到通知后重新读取 `client.info()`，以新的 finalized head 开始下一高度。

Finality notification 只用于唤醒，最终状态以 `client.info().finalized_hash/number` 为准。

## 3. 主流程

```mermaid
flowchart TD
    F["读取当前 finalized head F"] --> S["进入新的 Aura slot"]
    S --> L{"当前 slot leader 是本地 authority?"}
    L -- "否" --> W["等待后续 slot 或 finality"]
    L -- "是" --> C{"F 已有合法 candidate?"}
    C -- "是" --> W
    C -- "否" --> P["以 F 为 parent 生产 Candidate"]
    P --> I["AuraVerifier 验证并导入"]
    I --> G["GRANDPA Prevote / Precommit"]
    G --> Q{"获得超过 2/3 权重?"}
    Q -- "否" --> W
    Q -- "是" --> X["Client finalize Candidate"]
    X --> N["Candidate 成为新的 finalized head"]
    N --> S
```

正常情况下，链状态始终是：

```text
... ── F finalized ── Candidate unfinalized
```

Candidate finalized 后，才允许变成：

```text
... ── F ── Candidate finalized ── Next Candidate
```

## 4. 同高度出现多个 Candidate

同一个 slot 正常只有一个 Aura leader，但不同 slot 的 leader 可能因为网络延迟分别基于同一个 finalized parent 出块：

```text
F finalized
├── A, slot 10
└── B, slot 11
```

处理规则：

1. 按 `(slot, block_hash)` 对 candidate 做确定性排序；
2. 所有节点最终选择同一个 preferred candidate；
3. GRANDPA 只对 preferred candidate 推进 finality；
4. 只有一个 candidate 能获得合法 commit；
5. 其他 candidate 变成 stale branch。

因此方案保证的是“只有一个区块 finalized”，而不是“网络中从未出现 candidate fork”。

## 5. 最小新增组件

```mermaid
flowchart TD
    A["Aura slot"] --> C["FinalityAwareAuraCoordinator"]
    C --> P["Aura Proposer"]
    P --> V["AuraVerifier"]
    V --> B["FinalizedParentBlockImport"]
    B --> G["GrandpaBlockImport"]
    G --> CL["Client"]
    CL --> GV["GRANDPA Voter"]
    GV --> CL
    CL -. "FinalityNotification" .-> C

    classDef reused fill:#DBEAFE,stroke:#2563EB,stroke-width:2px,color:#172554
    classDef added fill:#FFEDD5,stroke:#EA580C,stroke-width:2px,color:#431407

    class A,P,V,G,CL,GV reused
    class C,B added
```

- 蓝色：复用现有模块；
- 橙色：新方案新增模块。

### `FinalityAwareAuraCoordinator`

负责：

- 每个 slot 查询 finalized head；
- 调用 Aura `slot_author`；
- 只在 finalized head 上创建区块；
- 已有 candidate 时停止 proposal；
- finality 更新后开放下一高度。

### `FinalizedParentBlockImport`

负责：

- 检查 live block 的 parent 是否为 finalized head；
- 禁止导入未 finalized grandchild；
- 记录同高度 candidates；
- 根据 `(slot, hash)` 设置确定性 fork choice；
- 调用失败时回滚候选状态。

### GRANDPA

继续复用现有 voter、网络和 `GrandpaBlockImport`，只需要：

- 使用不主动落后 tip 的 voting rule；
- 使用确定性 preferred candidate 作为投票目标；
- authority set 切换完成后通知 Coordinator。

## 6. Authority 切换

Aura 和 GRANDPA authority change 必须以同一个 finalized block 为边界：

```text
旧 Aura proposer 生产 H
        ↓
旧 GRANDPA set finalize H
        ↓
加载新 Aura authorities
        ↓
GRANDPA rebuild 新 voter set
        ↓
新 Aura proposer 生产 H + 1
```

Aura key 和 GRANDPA key 不需要相同，但最好来自同一个 Session validator 集合。

Coordinator 必须等待 GRANDPA 新 voter set ready，才能开放 `H + 1`，否则新区块可能已经产生，但对应 voter set 还不能投票。

## 7. 最小代码改造

| 位置 | 改造 |
| --- | --- |
| [`aura/src/standalone.rs`](client/consensus/aura/src/standalone.rs) | 复用 `slot_author`、`claim_slot` 和 seal |
| [`aura/src/import_queue.rs`](client/consensus/aura/src/import_queue.rs) | 复用 `AuraVerifier` |
| 新 Coordinator | 强制使用 finalized head 作为 parent |
| 新 BlockImport wrapper | parent gate、candidate 排序和回滚 |
| GRANDPA 配置 | 使用 `VotingRulesBuilder::new().build()` |
| Client finality stream | finalized 后唤醒 Coordinator |
| Session/Runtime | 对齐 Aura 和 GRANDPA change 边界 |

## 8. 关键边界

- GRANDPA 在线权重不足 `2/3`：停止 finality，也停止出块；
- Aura 当前 proposer 离线：后续 slot leader 接管当前高度；
- 节点先收到 child、但 parent 尚未在本地 finalized：暂存 child，等待 parent finality；
- initial/warp sync：绕过 live gate 批量同步，同步结束后再恢复 gate；
- `justification_generation_period = 1` 只在需要每块保存 finality proof 时设置，不影响 Client 是否 finalize。

一句话概括：

> Aura 负责轮流提出当前高度的区块，GRANDPA 负责以 quorum finalize；Coordinator 强制只有 finalized block 才能开启下一高度。
