# Sequential Deterministic Finality（SDF）方案（当前实现）

Sequential Deterministic Finality（SDF）不替换 Aura 或 GRANDPA，而是在二者之间增加一层
native client 协调逻辑，使 live chain 始终只推进一个未 finalized 高度。

## 1. 目标与核心约束

设当前 finalized head 为 `F`，参与当前共识的 candidate 必须满足：

```text
candidate.parent_hash == F.hash
candidate.number      == F.number + 1
```

因此正常运行时的链形态为：

```text
... ── F finalized
       ├── Candidate A unfinalized
       └── Candidate B unfinalized
```

同高度可以因网络延迟短暂出现多个 sibling candidate，但任何 candidate finalized 之前都不允许继续生产下一高度。在 GRANDPA 标准安全假设和兼容 SDF client 的 live 路径下，方案保证 finalized chain 不分叉，而不是网络中从不出现临时 fork。

Aura slot 用于 proposer 轮换和 candidate view，本地 scheduler 按墙钟 slot 边界调度；GRANDPA round 独立负责投票与 finality。

## 2. 总体架构

```mermaid
flowchart TD
    TX["Transaction Pool"] --> SW["Adaptive Slot Worker"]
    SW --> FH["FinalizedHeadSelectChain"]
    FH --> CO["AuthoringCoordinator"]
    CO --> AW["Aura Worker + Proposer"]

    AW --> BI["FinalizedParentBlockImport"]
    NB["Network Block"] --> AV["AuraVerifier"]
    AV --> BI

    BI --> CS["CandidateStore"]
    BI --> GI["GrandpaBlockImport"]
    GI --> CL["Client / Backend"]

    CS --> DS["DeterministicCandidateSelectChain"]
    DS --> GV["GRANDPA Voter"]
    GV --> CL
    GV -. "shared readiness state" .-> CO
    CL -. "local authoring finality wait" .-> SW
    CL -. "finality cleanup" .-> CS

    classDef reused fill:#DBEAFE,stroke:#2563EB,stroke-width:2px,color:#172554
    classDef sdf fill:#FFEDD5,stroke:#EA580C,stroke-width:2px,color:#431407

    class TX,AW,NB,AV,GI,CL,GV reused
    class SW,FH,CO,BI,CS,DS sdf
```

- 蓝色：复用 Substrate 的交易池、Aura、GRANDPA 和 Client；
- 橙色：SDF 提供的调度、门禁、候选存储和选择逻辑。

SDF 完全位于 native client。Runtime 中没有 SDF pallet，只提供标准 Aura、GRANDPA、Timestamp 和交易执行能力。

## 3. 核心模块

### 3.1 SDF crate

| 模块 | 作用 |
| --- | --- |
| [`slot_worker.rs`](client/consensus/sdf/src/slot_worker.rs) | 在可触发阶段监听 ready transaction；兜底 deadline 到期时尝试空块；本地出块后等待该高度 finalized |
| [`select_chain.rs`](client/consensus/sdf/src/select_chain.rs) | 为出块只暴露 finalized head；为 GRANDPA 暴露确定性 preferred candidate |
| [`coordinator.rs`](client/consensus/sdf/src/coordinator.rs) | 检查 finalized parent、GRANDPA voter readiness 和已有 candidate，再委托 Aura 构块与签名 |
| [`block_import.rs`](client/consensus/sdf/src/block_import.rs) | 对 live block 实施 finalized-parent gate，登记 candidate，并设置确定性 fork choice |
| [`candidate_store.rs`](client/consensus/sdf/src/candidate_store.rs) | 持久化当前高度 candidate、按 `(Aura slot, block hash)` 排序，并保存本地 proposal lock |
| [`lib.rs`](client/consensus/sdf/src/lib.rs) | 对外导出组件，并提供允许 GRANDPA 直接投向 preferred candidate 的 voting rule |

其中有两套不同的 `SelectChain`：

- `FinalizedHeadSelectChain` 给 authoring 使用，确保 parent 永远是 finalized head；
- `DeterministicCandidateSelectChain` 给 GRANDPA 使用，使投票目标可以是 finalized head 的 preferred child。

### 3.2 solochain 接入

[`node/src/service.rs`](../templates/solochain/node/src/service.rs) 负责装配完整流程：

1. 加载并重建 `CandidateStore`；
2. 创建两套 `SelectChain`；
3. 用 `FinalizedParentBlockImport` 包装 `GrandpaBlockImport`；
4. 将该 importer 同时接入 Aura import queue 和本地 Aura worker；
5. 用 `AuthoringCoordinator` 包装 Aura worker，再启动 adaptive slot worker；
6. 启动使用确定性 candidate selection 和 direct voting rule 的 GRANDPA voter。

[`runtime`](../templates/solochain/runtime/) 仍然是标准 FRAME runtime。与当前出块方式直接相关的配置是：

| 配置 | 当前值 | 含义 |
| --- | --- | --- |
| `SLOT_DURATION` | `1000ms` | Aura slot 时长；本地 scheduler 也用它建立和重置兜底出块 deadline |
| `AllowMultipleBlocksPerSlot` | `true` | 前一块 finalized 后，同一 Aura slot 可继续生产下一高度 |
| `Timestamp::MinimumPeriod` | `0` | 不再由 Timestamp 强制固定块间隔 |
| Aura `CheckForEquivocation` | `No` | 关闭 import-time Aura equivocation 检测；本地冲突 proposal 仅由持久化 proposal lock 防护 |
| GRANDPA `gossip_duration` | `10ms` | 当前模板使用的快速投票参数 |
| GRANDPA justification period | `512` | 并非每个 finalized block 都持久化 justification |

Genesis preset 为 Aura 和 GRANDPA 分别配置对应的 authority key。

## 4. 主流程

```mermaid
flowchart TD
    T{"Scheduler 进入触发等待"}
    T -- "ready transaction" --> R["立即触发 authoring 尝试"]
    T -- "兜底 deadline 到期" --> E["触发空块尝试"]
    R --> F["读取当前 finalized head F"]
    E --> F
    F --> G{"非 major sync，VoterReady，且 F 尚无 candidate?"}
    G -- "否" --> W["等待下一 Aura 边界后重试"]
    G -- "是" --> A{"当前 Aura slot 属于本地 authority?"}
    A -- "否" --> W
    W --> T
    A -- "是" --> P["以 F 为 parent 构造 proposal"]
    P --> L["持久化 proposal lock 后由 Aura 签名"]
    L --> I["SDF import gate 导入并登记 candidate"]
    I --> C["按 slot 和 hash 选择 preferred candidate"]
    C --> V["GRANDPA Prevote / Precommit"]
    V --> Q{"获得超过 2/3 权重?"}
    Q -- "否" --> H["停留在当前高度"]
    H --> V
    Q -- "是" --> X["Client finalize candidate"]
    X --> N["清理 candidate，开放下一高度"]
    N --> T
```

具体过程如下：

1. Scheduler 处于触发等待时，ready transaction 会立即唤醒它；该唤醒不能打断 finality wait 或 next-slot backoff。兜底 deadline 在任务启动时建立，只在本地成功出块且该高度 finalized 后重置，因此它不是严格的“交易池连续为空”计时器。
2. Scheduler 读取 finalized head，并创建当前 Timestamp 与 Aura slot inherent。
3. Coordinator 确认 GRANDPA voter 的 ready base 是当前 finalized chain 上的 canonical ancestor，且当前 parent 尚无 candidate。
4. Aura 根据 `slot % authorities.len()` 判断当前 proposer；basic-authorship 从交易池选择交易并构块。
5. 签名前写入 `(GRANDPA set, finalized parent, Aura slot) -> pre-seal hash`，避免本地节点在同一 view 对同一 parent 签署两个不同 proposal。
6. 本地区块进入 SDF import gate；网络区块先通过标准 `AuraVerifier`，再进入同一 import gate。
7. GRANDPA 对 preferred candidate 直接执行 prevote、precommit，并在超过 `2/3` 权重后 finalize。
8. Finality 推进后清理当前 candidate snapshot；等待本地区块 finality 的 scheduler 重新读取 `client.info()`，再开放下一高度。

`FinalityNotification` 在这里用于解除本地成功出块后的 finality wait；其他 backoff 仍等到下一 Aura 边界。通知只表示状态可能变化，最终状态始终以 Client 当前的 finalized hash 和 number 为准。

## 5. Candidate 与导入规则

同一个 finalized parent 下，candidate 的排序规则为：

```text
rank(candidate) = (candidate.aura_slot, candidate.full_block_hash)
preferred       = min_by_key(rank)
```

该规则保证节点看到相同 candidate 集合时会得到相同 preferred candidate，但它本身不是额外的投票协议，最终安全仍由 GRANDPA quorum 保证。

Live import 分为三类：

- finalized head 的直接子块：加入当前 candidate 集合；
- 高于下一高度的区块：等待任意 finality 推进后重新分类；如果最终选择了另一个 parent，它会转为 stale；
- 已过期或 parent 不匹配的区块：远端区块可作为非首选分支保存，本地过期 proposal 直接拒绝。

Initial sync、warp sync、gap sync 和 state import 绕过 live gate。solochain 启动或重启时会从现有 backend 重建活动 candidate 集合；同步完成后的自动重建 hook 当前尚未接入。

## 6. Slot、出块与 Finality 的关系

对诚实节点的本地 scheduler 而言，Aura slot 是固定的墙钟 authority 时间窗口，但它不再等同于固定块间隔：

- 处于触发等待时，有 ready transaction 会立即尝试出块，不必等到 slot 结束；
- 一个 proposal 可以打包多笔交易，不是一笔交易对应一个区块；
- 前一块必须先 finalized，下一高度才会开放；
- 如果本地区块很快 finalized、仍有 ready transaction 且当前 Aura slot 尚有提案时间，同一 authority 可在同一 slot 连续生产多个高度；
- 当前 proposer 离线且没有 candidate 时，后续 slot 的 proposer 可以接管当前高度；
- 非 proposer、同步中或构块失败时，scheduler 会等待后续 Aura 边界再重试。

因此当前实现是“交易驱动的尝试 + 空块兜底 + 逐块 finality”，而不是动态改变 Aura slot，也不是未 finalized 区块流水线。

## 7. 安全、活性与实现边界

- 在 GRANDPA 的标准安全假设下，不会有两个 sibling 同时 finalized；临时 candidate fork 是允许的。
- GRANDPA 无法形成超过 `2/3` 权重的 quorum 时，当前高度无法 finalized，SDF 也不会继续生产下一高度。
- `SharedVoterReady` 是 Coordinator 轮询的共享门禁。GRANDPA authority set 切换或 voter 重建时它会被清空；只有 readiness 存在且 ready base 仍是当前 finalized head 的 canonical ancestor 时才允许 authoring。
- 当前 solochain 仅在 genesis 中配对 Aura 与 GRANDPA authority，没有实现基于 Session 的动态双 authority-set 切换流程。
- SDF 规则位于 native client，不由 Runtime 验证；参与共识的节点必须运行兼容的 SDF client。
- 关闭标准 Aura equivocation 检查后，proposal lock 只能防止本地诚实节点重签，不等同于网络级恶意 equivocation 检测与处罚。
- 网络 Aura verifier 不会仅因一个 slot 已经过期就拒绝该区块，Runtime 在允许同 slot 多块时也只要求 slot 不倒退。因此墙钟 slot 到期目前是诚实节点的调度规则，并未形成 Byzantine 级的旧 proposer 失效约束。

一句话概括：

> 诚实节点按当前 Aura slot 选择 proposer，SDF 强制 proposal 只基于 finalized head 并确定性选择同高度 candidate，GRANDPA 完成 quorum finality；只有 finality 前进后，交易触发或兜底 deadline 才能推动下一高度。
