# Sequential Deterministic Finality（SDF）方案（当前实现）

Sequential Deterministic Finality（SDF）在 native client 中实现 view 驱动的出块，并复用
Aura authority 身份和 GRANDPA finality，使 live chain 始终只推进一个未 finalized 高度。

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

SDF 不再使用 slot。View 用于 leader 轮换：genesis 子块从 view 0 开始；区块在 view `v`
finalized 后，下一高度从 view `v + 1` 开始；若当前 view 超时且还没有 candidate，则 parent
不变并进入下一个 view。GRANDPA round 独立负责投票与 finality。

## 2. 总体架构

```mermaid
flowchart TD
    TX["Transaction Pool"] --> SW["View Scheduler"]
    SW --> FH["FinalizedHeadSelectChain"]
    FH --> AW["SDF Worker + Proposer"]

    AW --> BI["FinalizedParentBlockImport"]
    NB["Network Block"] --> SV["SdfVerifier"]
    SV --> BI

    BI --> CS["CandidateStore"]
    BI --> GI["GrandpaBlockImport"]
    GI --> CL["Client / Backend"]

    CS --> DS["DeterministicCandidateSelectChain"]
    DS --> GV["GRANDPA Voter"]
    GV --> CL
    GV -. "shared readiness state" .-> AW
    CL -. "local authoring finality wait" .-> SW
    CL -. "finality cleanup" .-> CS

    classDef reused fill:#DBEAFE,stroke:#2563EB,stroke-width:2px,color:#172554
    classDef sdf fill:#FFEDD5,stroke:#EA580C,stroke-width:2px,color:#431407

    class TX,NB,GI,CL,GV reused
    class SW,FH,AW,SV,BI,CS,DS sdf
```

- 蓝色：复用 Substrate 的交易池、GRANDPA 和 Client；
- 橙色：SDF 提供的 view 调度、构块、验证、门禁、候选存储和选择逻辑。

SDF 完全位于 native client。Runtime 中没有 SDF pallet；`pallet-aura` 仅作为 authority
registry，SDF 直接调用 `AuraApi::authorities`，不依赖 Aura client worker。Timestamp 和交易执行仍由标准 runtime 组件提供。

## 3. 核心模块

### 3.1 SDF crate

| 模块 | 作用 |
| --- | --- |
| [`view_worker.rs`](client/consensus/sdf/src/view_worker.rs) | 驱动本地 view；监听 ready transaction、idle deadline、区块导入和 finality；每个 view 最多发起一次本地 proposal |
| [`worker.rs`](client/consensus/sdf/src/worker.rs) | 查询 view leader，执行 finality/voter/candidate 门禁，构块、锁定、签名并导入 proposal |
| [`digests.rs`](client/consensus/sdf/src/digests.rs) | 定义 SDF view pre-runtime digest、seal、leader 查询和签名校验 |
| [`import_queue.rs`](client/consensus/sdf/src/import_queue.rs) | 验证 view 单调、对应 leader、签名和 runtime inherents；不证明 timeout |
| [`select_chain.rs`](client/consensus/sdf/src/select_chain.rs) | 为出块只暴露 finalized head；为 GRANDPA 暴露确定性 preferred candidate |
| [`block_import.rs`](client/consensus/sdf/src/block_import.rs) | 对 live block 实施 finalized-parent gate，登记 candidate，并设置确定性 fork choice |
| [`candidate_store.rs`](client/consensus/sdf/src/candidate_store.rs) | 只缓存并持久化当前高度的 preferred candidate（`(view, block hash)` 的 running minimum），并保存本地 proposal lock |
| [`lib.rs`](client/consensus/sdf/src/lib.rs) | 对外导出组件，并提供允许 GRANDPA 直接投向 preferred candidate 的 voting rule |

其中有两套不同的 `SelectChain`：

- `FinalizedHeadSelectChain` 给 authoring 使用，确保 parent 永远是 finalized head；
- `DeterministicCandidateSelectChain` 给 GRANDPA 使用，使投票目标可以是 finalized head 的 preferred child。

### 3.2 solochain 接入

[`node/src/service.rs`](../templates/solochain/node/src/service.rs) 负责装配完整流程：

1. 加载并重建 `CandidateStore`；每次开始调度新的 finalized parent 前也会再次从链上重建；
2. 创建两套 `SelectChain`；
3. 用 `FinalizedParentBlockImport` 包装 `GrandpaBlockImport`；
4. 将该 importer 同时接入 SDF import queue 和本地 `SdfWorker`；
5. 启动 transaction-aware view scheduler；
6. 启动使用确定性 candidate selection 和 direct voting rule 的 GRANDPA voter。

[`runtime`](../templates/solochain/runtime/) 仍然是标准 FRAME runtime。与当前出块方式直接相关的配置是：

| 配置 | 当前值 | 含义 |
| --- | --- | --- |
| `IDLE_TIMEOUT` | `500ms` | 没有 ready transaction 时，leader 等待多久后尝试空块 |
| `PROPOSAL_TIMEOUT` | `333ms` | 构造 proposal 的最长预算；一个 view 的 deadline 为两者之和 |
| `Timestamp::MinimumPeriod` | `0` | 不再由 Timestamp 强制固定块间隔 |
| GRANDPA `gossip_duration` | `10ms` | 当前模板使用的快速投票参数 |
| GRANDPA justification period | `512` | 并非每个 finalized block 都持久化 justification |

Genesis preset 继续为 SDF leader 身份（沿用 Aura sr25519 key）和 GRANDPA 分别配置 authority key。
`pallet-aura` 要求的 `SlotDuration` 与 `AllowMultipleBlocksPerSlot` 只是 registry 配置占位，SDF
不产生 Aura digest，二者不参与出块调度或网络验证。

## 4. 主流程

```mermaid
flowchart TD
    T{"当前 finalized parent / view"}
    T -- "ready transaction" --> R["立即触发 authoring 尝试"]
    T -- "idle timeout" --> E["触发空块尝试"]
    R --> G{"非 major sync，VoterReady，且 parent 尚无 candidate?"}
    E --> G
    G -- "否" --> W["等待当前 view deadline"]
    G -- "是" --> A{"authorities[view % N] 是本地 key?"}
    A -- "否" --> W
    W --> Z{"已有 candidate?"}
    Z -- "是" --> H["冻结 view，等待 finality"]
    Z -- "否，deadline 到期" --> U["view + 1，parent 不变"]
    U --> T
    A -- "是" --> P["以当前 finalized head 为 parent 构造 proposal"]
    P --> L["持久化 proposal lock 后附加 SDF seal"]
    L --> I["SDF import gate 导入并登记 candidate"]
    I --> C["按 view 和 hash 选择 preferred candidate"]
    C --> V["GRANDPA Prevote / Precommit"]
    V --> Q{"获得超过 2/3 权重?"}
    Q -- "否" --> C
    Q -- "是" --> X["Client finalize candidate"]
    X --> N["清理 candidate，开放下一高度"]
    N --> T
```

具体过程如下：

1. Scheduler 从 finalized header 推导初始 view；同一 parent 超时只做 `view + 1`。
2. Ready transaction 会在 idle deadline 前立即触发；否则当前 leader 在 `IDLE_TIMEOUT` 后尝试空块。
3. `SdfWorker` 确认 GRANDPA voter 的 ready base 位于当前 finalized chain，且 parent 尚无 candidate。
4. Worker 读取 Aura runtime authority list，并按 `view % authorities.len()` 选择 leader；basic-authorship 从交易池构块。
5. 签名前写入 `(GRANDPA set, finalized parent, view) -> pre-seal hash`，避免本地节点在同一 view 对同一 parent 签署两个 proposal。
6. 本地区块进入 SDF import gate；网络区块先通过 `SdfVerifier`，再进入同一 import gate。
7. GRANDPA 对 preferred candidate 直接执行 prevote、precommit，并在超过 `2/3` 权重后 finalize。
8. Finality 推进后清理当前 preferred candidate；scheduler 以 finalized candidate 的 view 加一，开放下一高度。

`ImportNotification` 用于发现远端 candidate，`FinalityNotification` 用于解除冻结。通知只表示状态可能变化，最终状态始终以 Client 和 CandidateStore 为准。

## 5. Candidate 与导入规则

同一个 finalized parent 下，candidate 的排序规则为：

```text
rank(candidate) = (candidate.view, candidate.full_block_hash)
preferred       = min_by_key(rank)
```

该规则保证节点看到相同 candidate 集合时会得到相同 preferred candidate，但它本身不是额外的投票协议，最终安全仍由 GRANDPA quorum 保证。实现上不保存完整 sibling 列表：`CandidateStore` 只保存当前 running minimum；每导入一个新 candidate，就与已有 preferred 比较并保留较小者。

Live import 分为三类：

- finalized head 的直接子块：与当前 preferred 比较，较小者成为新的 preferred；
- 高于下一高度的 live 区块：立即拒绝，避免阻塞串行 import queue；finality 更新后由网络重试；
- 已过期或 parent 不匹配的区块：远端区块可作为非首选分支保存，本地过期 proposal 直接拒绝。

Initial sync、warp sync、gap sync 和 state import 的历史区块绕过 live gate；如果同步已到 live tip，finalized head 的直接子块仍会登记为 candidate。solochain 启动时以及每次准备调度 finalized parent 前，都会在与实时导入互斥的条件下扫描 backend 中 finalized head 的全部直接子块，重新计算 preferred。因此即使先同步了 `F + 1`、之后才 finalize `F`，调度器也不会把数据库里已有的 `F + 1` 漏掉并重复出块。

## 6. View、出块与 Finality 的关系

对诚实节点而言，view 是逻辑 leader 轮次，不对应墙钟 slot：

- 有 ready transaction 会立即尝试出块，不必等待固定块间隔；
- 一个 proposal 可以打包多笔交易，不是一笔交易对应一个区块；
- 前一块必须先 finalized，下一高度才会开放；
- 当前 leader 离线且没有 candidate 时，view timeout 后轮到下一 view 的 leader；
- 一个合法 candidate 一旦出现，所有诚实节点都冻结该高度的 view progression 并等待 GRANDPA finality。

因此当前实现是“交易驱动的尝试 + 空块兜底 + view leader 轮换 + 逐块 finality”，不是未 finalized 区块流水线。

## 7. 安全、活性与实现边界

- 在 GRANDPA 的标准安全假设下，不会有两个 sibling 同时 finalized；临时 candidate fork 是允许的。
- GRANDPA 无法形成超过 `2/3` 权重的 quorum 时，当前高度无法 finalized，SDF 也不会继续生产下一高度。
- `SharedVoterReady` 是 `SdfWorker` 读取的共享门禁。GRANDPA authority set 切换或 voter 重建时它会被清空；只有 readiness 存在且 ready base 仍是当前 finalized head 的 canonical ancestor 时才允许 authoring。
- 当前 solochain 仅在 genesis 中配对 SDF leader key 与 GRANDPA authority，没有实现基于 Session 的动态双 authority-set 切换流程。
- `pallet-aura` 目前只充当 authority registry，`CurrentSlot` 不随 SDF 区块更新；普通节点执行不受影响，但其标准 `try-runtime` slot 一致性检查不适用于这个配置。如果后续要求完整支持该检查，应改用独立的 SDF authority registry。
- SDF 规则位于 native client，不由 Runtime 验证；参与共识的节点必须运行兼容的 SDF client。
- 当前实现不兼容原有 Aura header。升级到这套链时应使用新的 chain state，或清理旧节点的 base path 后重新启动。
- Proposal lock 只能防止本地诚实节点重签，不等同于网络级恶意 equivocation 检测与处罚。
- 当前没有 timeout certificate。诚实调度在 genesis 后从 view 0 开始，但 genesis 本身没有可比较的 view，因此其子块也可在超时后使用更高 view；此后网络只验证相对 parent 的 view 严格单调、对应 leader 和签名，不验证 timeout 是否真的发生。因此 view timeout 是本地调度规则，而不是 Byzantine 级证明。
- 当前 parent 的本地 timeout 进度没有持久化。节点重启后会从 `parent_view + 1`（genesis 子块从 0）重新经历 view；proposal lock 仍会阻止它在已签过的 `(set, parent, view)` 上重签，但重启可能延迟 leader 接管。

一句话概括：

> 诚实节点按逻辑 view 轮换 leader，SDF 强制 proposal 只基于 finalized head 并确定性选择同高度 candidate，GRANDPA 完成 quorum finality；没有 candidate 才能因本地超时切 view，只有 finality 前进才能推动下一高度。
