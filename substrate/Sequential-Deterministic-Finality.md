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
不变，authority 广播 timeout vote。只有当前 finalized parent 对应的 GRANDPA authority set
形成带权严格 `>2/3` 的 `TC(v)` 后，节点才进入 view `v + 1`。GRANDPA round 仍独立负责
candidate 的投票与 finality。

## 2. 总体架构

```mermaid
flowchart TD
    TX["Transaction Pool"] --> SW["View Scheduler"]
    SW --> FH["FinalizedHeadSelectChain"]
    FH --> AW["SDF Worker + Proposer"]
	SW <--> TN["Timeout Network / Pacemaker"]
	TN <--> PN["SDF Timeout Peers"]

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
	TN -. "TC advances certified view" .-> CS
    CL -. "local authoring finality wait" .-> SW
    CL -. "finality cleanup" .-> CS

    classDef reused fill:#DBEAFE,stroke:#2563EB,stroke-width:2px,color:#172554
    classDef sdf fill:#FFEDD5,stroke:#EA580C,stroke-width:2px,color:#431407

	class TX,NB,GI,CL,GV,PN reused
	class SW,FH,AW,SV,BI,CS,DS,TN sdf
```

- 蓝色：复用 Substrate 的交易池、GRANDPA 和 Client；
- 橙色：SDF 提供的 view 调度、构块、验证、门禁、候选存储和选择逻辑。

SDF 完全位于 native client。Runtime 中没有 SDF pallet；`pallet-aura` 仅作为 authority
registry，SDF 直接调用 `AuraApi::authorities`，不依赖 Aura client worker。Timestamp 和交易执行仍由标准 runtime 组件提供。

## 3. 核心模块

### 3.1 SDF crate

| 模块 | 作用 |
| --- | --- |
| [`view_worker.rs`](client/consensus/sdf/src/view_worker.rs) | 驱动本地 view；监听交易、导入、finality 和 TC；deadline 后请求 timeout vote，收到 TC 后才切 view |
| [`worker.rs`](client/consensus/sdf/src/worker.rs) | 查询 view leader，校验待携带的 TC，执行 finality/voter/candidate 门禁，构块、锁定、签名并导入 proposal |
| [`timeout.rs`](client/consensus/sdf/src/timeout.rs) | 定义 timeout statement、vote、TC、authority-set commitment，以及 GRANDPA 带权阈值和 ed25519 签名验证 |
| [`timeout_network`](client/consensus/sdf/src/timeout_network.rs) | 提供独立 SDF gossip/pacemaker；验证和聚合内存 vote，将成证 TC 持久化到 CandidateStore，并重播、发布最高 TC |
| [`digests.rs`](client/consensus/sdf/src/digests.rs) | 定义 SDF view pre-runtime digest、TC consensus digest、seal、leader 查询及 header 验证 |
| [`import_queue.rs`](client/consensus/sdf/src/import_queue.rs) | 验证 base/high view 规则、TC、对应 leader、seal 和 runtime inherents |
| [`select_chain.rs`](client/consensus/sdf/src/select_chain.rs) | 为出块只暴露 finalized head；为 GRANDPA 暴露确定性 preferred candidate |
| [`block_import.rs`](client/consensus/sdf/src/block_import.rs) | 对 live block 实施 finalized-parent gate，登记 candidate，并设置确定性 fork choice |
| [`candidate_store.rs`](client/consensus/sdf/src/candidate_store.rs) | 持久化 parent、certified view、对应 TC 及该 view 的最小 hash candidate；TC 前移 floor 后关闭旧 candidate；并保存本地 proposal lock |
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
5. 注册并启动独立的 SDF timeout notification/gossip 协议；
6. timeout task 从当前 finalized head 恢复并核对 TC/CandidateStore 状态；scheduler 和 GRANDPA voter 均通过 ready barrier 后才开始工作；
7. 启动 transaction-aware view scheduler；
8. 启动使用确定性 candidate selection 和 direct voting rule 的 GRANDPA voter。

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
	Z -- "否，deadline 到期" --> U["广播 TimeoutVote(parent, view)"]
	U --> TC{"累计 GRANDPA 权重严格 > 2/3?"}
	TC -- "否" --> U
	TC -- "是" --> NTC["形成 TC(view)，关闭旧 view"]
	NTC --> NV["view + 1，parent 不变"]
	NV --> T
	H -. "收到并发形成的有效 TC" .-> NTC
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

1. Scheduler 从 finalized header 推导 base view；base view 不需要 TC，更高 view 必须携带紧邻的 `TC(view - 1)`。
2. Ready transaction 会在 idle deadline 前立即触发；否则当前 leader 在 `IDLE_TIMEOUT` 后尝试空块。
3. `SdfWorker` 确认 GRANDPA voter 的 ready base 位于当前 finalized chain，且 parent 尚无 candidate。
4. Worker 读取 Aura runtime authority list，并按 `view % authorities.len()` 选择 leader；basic-authorship 从交易池构块。
5. 签名前写入 `(GRANDPA set, finalized parent, view) -> pre-seal hash`，避免本地节点在同一 view 对同一 parent 签署两个 proposal。
6. 本地区块进入 SDF import gate；网络区块先通过 `SdfVerifier` 验证 TC、leader 和 seal，再进入同一 import gate。
7. 当前 view deadline 到期且仍无 candidate 时，scheduler 请求 timeout；pacemaker 在 candidate import lock 内复查 finalized parent、view 和 candidate，再请求本地 GRANDPA key 签 timeout vote；节点留在原 view 等待证书。
8. 任一节点聚合到严格 `>2/3` authority 权重后形成 `TC(v)`；pacemaker 在同一 import lock 内一次性写入 timeout 状态和 CandidateStore 的 certified view/TC，随后才发布 `v + 1`，清除旧 view preferred；下一 leader 在 proposal header 中携带该 TC。
9. GRANDPA 对当前 certified view 的 preferred candidate 直接执行 prevote、precommit，并在超过 `2/3` 权重后 finalize。
10. Finality 推进后清理当前 candidate/timeout 状态；scheduler 以 finalized candidate 的 view 加一，开放下一高度。

`ImportNotification` 用于发现远端 candidate，`FinalityNotification` 用于开放下一高度，TC stream
用于唤醒 view scheduler。通知只表示状态可能变化；Client 和持久化的 CandidateStore 是调度、
导入与 GRANDPA 选择共同使用的权威状态源。

## 5. Candidate 与导入规则

同一个 finalized parent 下，先确定当前 certified view，再在该 view 内按 full block hash 排序：

```text
base_view(F) = 0                         if F is genesis
             = view(F) + 1               otherwise

TC(v)                    => certified_view = v + 1
candidate.view < floor   => 导入 backend，但不是 preferred
candidate.view == floor  => preferred = min(full_block_hash)
```

高于 base view 的 proposal 只有在 import verifier 已验证其 `TC(view - 1)` 后才可抬高 floor。
仅仅在 header 中声称更高 view 不构成认证。该规则保证节点看到相同证书与 candidate 集合时得到
相同 preferred，但它本身不是额外的 finality 投票协议，最终安全仍由 GRANDPA quorum 保证。
实现上不保存完整 sibling 列表，只保存 certified floor、对应 TC 和该 floor 的 running minimum。

Live import 分为三类：

- finalized head 的直接子块：低于 floor 时只保存；等于 floor 时与 preferred 比较；经过验证的更高 view 会先抬高 floor；
- 高于下一高度的 live 区块：立即拒绝，避免阻塞串行 import queue；finality 更新后由网络重试；
- 已过期或 parent 不匹配的区块：远端区块可作为非首选分支保存，本地过期 proposal 直接拒绝。

Initial sync、warp sync、gap sync 和 state import 的历史区块绕过 live gate；如果同步已到 live tip，
finalized head 的直接子块只有在它位于已知 certified floor 时才会登记为 candidate，未经验证的
高 view header 不会自行抬高 floor。solochain 启动时以及每次准备调度 finalized parent 前，都会在
与实时导入互斥的条件下扫描 backend 中 finalized head 的直接子块，重新验证其 leader、Aura 签名、
view/TC，并在保留已持久化 TC floor 的基础上重建 preferred candidate。

## 6. View、出块与 Finality 的关系

对诚实节点而言，view 是逻辑 leader 轮次，不对应墙钟 slot：

- 有 ready transaction 会立即尝试出块，不必等待固定块间隔；
- 一个 proposal 可以打包多笔交易，不是一笔交易对应一个区块；
- 前一块必须先 finalized，下一高度才会开放；
- 当前 leader 离线且没有 candidate 时，deadline 后只签 timeout vote；形成 TC 后才轮到下一 view 的 leader；
- 一个合法 candidate 一旦出现，本地节点不再为该 view 签 timeout 并等待 GRANDPA finality；但其他节点并发形成的有效 TC 仍可关闭它；
- TC 证明的是 quorum 对 timeout statement 的签名，不证明精确墙钟时间。

因此当前实现是“交易驱动的尝试 + 空块兜底 + view leader 轮换 + 逐块 finality”，不是未 finalized 区块流水线。

## 7. 安全、活性与实现边界

- 在 GRANDPA 的标准安全假设下，不会有两个 sibling 同时 finalized；临时 candidate fork 是允许的。
- GRANDPA 无法形成超过 `2/3` 权重的 quorum 时，当前高度无法 finalized，SDF 也不会继续生产下一高度。
- TC 使用 finalized parent 状态返回的 `GrandpaApi::grandpa_authorities` 和 `current_set_id`，按 GRANDPA authority weight 计算严格 `>2/3`；2 或 3 个等权 authority 都需要全员签名，4 个等权 authority 需要 3 个。
- Timeout statement 绑定 protocol domain、genesis hash、set id、parent hash/number、timed-out view 和 authority-set commitment，防止跨链、跨 parent 或 authority change 重放。
- Timeout vote/TC 使用独立 SDF notification protocol，不进入 GRANDPA round 消息；本次实现没有修改 GRANDPA crate。
- `SharedVoterReady` 是 `SdfWorker` 读取的共享门禁。GRANDPA authority set 切换或 voter 重建时它会被清空；只有 readiness 存在且 ready base 仍是当前 finalized head 的 canonical ancestor 时才允许 authoring。
- 当前 solochain 仅在 genesis 中配对 SDF leader key 与 GRANDPA authority，没有实现基于 Session 的动态双 authority-set 切换流程。
- `pallet-aura` 目前只充当 authority registry，`CurrentSlot` 不随 SDF 区块更新；普通节点执行不受影响，但其标准 `try-runtime` slot 一致性检查不适用于这个配置。如果后续要求完整支持该检查，应改用独立的 SDF authority registry。
- SDF 规则位于 native client，不由 Runtime 验证；参与共识的节点必须运行兼容的 SDF client。
- 当前实现不兼容原有 Aura header。升级到这套链时应使用新的 chain state，或清理旧节点的 base path 后重新启动。
- Proposal lock 只能防止本地诚实节点重签，不等同于网络级恶意 equivocation 检测与处罚。
- 最高 TC 会持久化到 CandidateStore；本地和远端未成证的 timeout vote 都只保存在内存。节点重启后从 TC 恢复 certified view，并在下一次 deadline 重新签名、收集 vote。
- Timeout 上下文若无法与新的 finalized head 对齐，essential task 会 fail-closed，避免 scheduler 或 GRANDPA 在旧 TC 上下文下继续运行。
- TC 会让旧 candidate 退出 SDF preferred/freeze 状态，但不会撤销已经发出的 GRANDPA prevote/precommit，也不会改变 GRANDPA round lock。若旧 candidate 与 TC 并发并最终达到 finality，finality 优先；若要求 TC 后绝对禁止旧 candidate 再 finalized，则需要进一步修改 GRANDPA 状态机。
- 当前 timeout 仅处理“该 view 没有 candidate”的 leader stall。已有 candidate 但 GRANDPA finality 长期停滞时，本地节点不会主动签 TC；支持 finality-stall view change 需要另行定义它与 GRANDPA lock 的联合协议。

一句话概括：

> 诚实节点按逻辑 view 轮换 leader，SDF 强制 proposal 只基于 finalized head；没有 candidate 时，只有带权严格 `>2/3` 的 TC 才能切换 view；当前 certified view 内按最小 block hash 选择 candidate，再由 GRANDPA 完成 finality，只有 finality 前进才能推动下一高度。
