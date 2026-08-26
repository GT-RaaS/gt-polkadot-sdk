# 基于 Aura 轮值与 GRANDPA Quorum 的逐块确定性 Finality 方案

## 1. 评估结论

### 1.1 结论：有条件可行

Aura 的 authority 轮值可以作为确定性 proposer 调度器，GRANDPA 可以作为每个高度的 quorum finality 组件。两者结合后，可以实现：

> 诚实节点只在当前 finalized head 上生产下一个高度的区块；高度 `H` 未 finalized 前，不生产高度 `H + 1` 的区块。

在 GRANDPA 的安全假设成立时，最终提交链不会出现冲突：

- GRANDPA voter 总权重中少于 `1/3` 为 Byzantine；
- authority set 切换按 finalized 边界执行；
- 节点不会绕过 finalized-parent gate；
- 签名、哈希和 Runtime 执行结果安全。

但下面两个更强的字面目标在多 authority 分布式网络中不可保证：

| 目标 | 是否可保证 | 原因 |
| --- | --- | --- |
| 只有 finalized block 才能成为下一高度的父块 | 可以 | 在 authoring 和 import 两侧增加 finalized-parent gate |
| finalized chain 永远没有冲突分叉 | 可以 | 由 GRANDPA quorum intersection 保证 |
| 网络中任何时刻都不存在同高度候选 fork | 不可以 | 网络延迟、proposer equivocation、不同节点进入 view 的时间不同 |
| 每一个被提出的候选区块最终都必须 finalized | 不可以 | 无效提案、离线 proposer、丢包提案和落选 fork 必须允许被放弃 |

因此本文采用可实现的 BFT 语义：

1. `finalized block` 才是 committed block；
2. 任意时刻最多只允许一个**未 finalized 高度**；
3. view-change 期间可以出现同高度 sibling proposals；
4. GRANDPA 最终只会 finalize 其中一个；
5. finalized 后才允许进入下一高度。

这与 Tendermint/HotStuff 一类协议的语义一致：它们也可能产生失败 proposal/view，但 committed chain 保持唯一。

### 1.2 不能只增加一个 `should_backoff`

只在 Aura 中加入：

```text
best_number > finalized_number => 停止出块
```

只能做单机视角的 finality gate，不能形成完整 BFT 协议：

- 两个 authority 可能同时基于同一个 finalized parent 出块；
- 没看到前一个 proposal 的节点可能在下一个 slot 产生 sibling；
- 一个已导入但无法完成 finality 的 proposal 会让所有后续 proposer 永久 backoff；
- Aura 默认 `LongestChain` 对同高度 sibling 没有跨节点稳定的候选优先级；
- GRANDPA 默认 voting rule 会主动落后 best block，可能造成死锁。

最后一点尤其关键。当前 node service 使用：

```rust
grandpa::VotingRulesBuilder::default().build()
```

默认包含 `BeforeBestBlockBy(2)`。如果：

```text
finalized = #10
best      = #11
```

Aura 因 gate 不再生产 `#12`，而 GRANDPA 又可能只投 `#10`，那么 `#11` 永远不会 finalized，链会永久停止。

所以本方案不是简单配置组合，而是一个新的 authoring coordinator + import policy + deterministic candidate selection。

### 1.3 性能和运维代价

该方案主动放弃 pipelining。单块延迟至少包含：

```text
等待可用 Aura proposer slot
+ 构建、执行和传播 proposal
+ GRANDPA prevote/precommit
+ Client 提交 finality
+ 等待下一可用 slot
```

与标准 Aura/BABE 持续出块相比，它会带来：

- 明显更低的峰值吞吐；
- 每个高度都依赖超过 `2/3` GRANDPA 权重在线；
- GRANDPA 网络抖动会直接停止出块，而不只是延迟 finality；
- 每块保存 justification 时增加存储和网络开销；
- 无法利用多块批量 finalization。

因此它适合低吞吐、强确定性、permissioned 场景，不适合以持续出块和高吞吐为优先目标的公网链。

## 2. 可复用组件与必须改造的部分

### 2.1 Aura 可复用部分

Aura 已经提供：

- [`slot_author`](client/consensus/aura/src/standalone.rs)：`slot % authorities.len()` 的确定性轮值；
- `claim_slot`：检查本地 keystore 是否拥有当前 proposer key；
- Aura pre-runtime digest 和 seal；
- [`AuraVerifier`](client/consensus/aura/src/import_queue.rs)：检查 slot、预期 author、签名、equivocation 和 inherents；
- 从 finalized parent 对应 Runtime state 获取 Aura authorities。

Aura 当前的通用 [`start_aura`](client/consensus/aura/src/lib.rs) 仍然以连续 slot 和 `SelectChain::best_chain` 为驱动，不能直接满足 view-change 和 finalized-parent authoring，需要替换它的 authoring worker；Aura 的 digest、seal、author 计算和 verifier 可以继续复用。

### 2.2 GRANDPA 可复用部分

GRANDPA 已经提供：

- authority-weighted `PrimaryPropose / Prevote / Precommit`；
- 超过 `2/3` voting weight 的 commit；
- round 持久化与重启防双签；
- vote/commit/catch-up 网络；
- justification 构造和验证；
- `Client::apply_finality`；
- finalized authority-set handoff；
- [`finality_notification_stream`](client/api/src/client.rs) 和 finality actions。

本方案不修改 GRANDPA 的 quorum 安全算法，但必须：

- 移除默认“落后 tip”的 voting rules；
- 使用确定性候选选择替代普通 `LongestChain` finality target；
- 在 authority set 切换时向 authoring coordinator 提供 voter-ready 屏障。

### 2.3 新增组件

建议新增 crate：

```text
substrate/client/consensus/deterministic-finality/
├── src/lib.rs
├── src/coordinator.rs
├── src/block_import.rs
├── src/select_chain.rs
├── src/candidate_store.rs
└── src/metrics.rs
```

职责分别是：

| 组件 | 职责 |
| --- | --- |
| `SequentialAuthoringCoordinator` | finalized 事件驱动、slot/view 轮值、调用 proposer |
| `FinalizedParentBlockImport` | enforcing finalized parent、限制未确定深度、原子维护候选状态 |
| `DeterministicCandidateSelectChain` | 在同高度 siblings 中给出所有节点最终一致的选择 |
| `CandidateStore` | 持久化 `(parent, height, view, hash)` 与本地 proposal lock |
| `UntilParentFinalized` | 收到“父块已导入但本地尚未 finalized”的新区块时暂存而非误判为坏块 |

## 3. 总体架构

```mermaid
flowchart TD
    T["Aura slot / view ticker"] --> C["SequentialAuthoringCoordinator"]
    FN["Client finality notification"] --> C
    VR["GRANDPA voter-ready"] --> C

    C --> A["Aura slot_author + claim_slot"]
    A --> P["ProposerFactory / Proposer"]
    P --> LB["本地区块"]

    NB["网络区块"] --> AV["AuraVerifier"]
    LB --> AV
    AV --> UF["UntilParentFinalized"]
    UF --> DBI["FinalizedParentBlockImport"]
    DBI --> GBI["GrandpaBlockImport"]
    GBI --> CL["Client / Backend"]

    CL --> SC["DeterministicCandidateSelectChain"]
    SC --> GV["GRANDPA Voter"]
    GV --> Q["> 2/3 Precommit / Commit"]
    Q --> GF["GRANDPA finalize_block"]
    GF --> CL
```

推荐的 block-import 包装顺序是：

```text
AuraVerifier
    ↓
UntilParentFinalized
    ↓
FinalizedParentBlockImport<GrandpaBlockImport<Client>>
    ↓
Client
```

Aura verifier 负责“proposal 是否由正确 leader 签名且执行合法”，新增 wrapper 负责“proposal 是否符合逐块 finality 协议”，GRANDPA wrapper 负责 authority change 和 justification，Client 负责实际入库。

## 4. 协议状态

每个节点维护以下逻辑状态：

```text
FinalizedHead F = (finalized_hash, finalized_number)
next_height     = F.number + 1
view            = 当前 Aura slot
authority_set   = AuraApi::authorities(F.hash)
candidate_set   = F 的所有已知合法直接子块
preferred       = deterministic_rank(candidate_set)
grandpa_ready   = GRANDPA voter 已在 F 对应 set 上启动
```

### 4.1 Height 与 view

- `height` 只在新区块 finalized 后增加；
- Aura `slot` 作为 proposal view；
- proposer 使用现有 Aura 轮值：

```text
leader(view) = aura_authorities[view % authorities_len]
```

- 同一个 view 只允许同一个 Aura authority；
- authority 在同一 `(finalized_parent, view)` 上签署两个不同 proposal 属于 equivocation；
- view 增加不代表 height 增加，只表示本高度更换 proposer。

Aura view 与 GRANDPA round 保持独立：Aura view 只决定谁有权创建区块，GRANDPA round 只推进 prevote/precommit 状态机。二者通过 `preferred candidate` 连接，不要求 `aura_slot == grandpa_round`。GRANDPA 的 round primary 仍然只是投票提示者，不是 Aura block proposer。

### 4.2 区块合法父节点规则

live authoring 的强制规则是：

```text
proposal.number      == local_finalized_number + 1
proposal.parent_hash == local_finalized_hash
```

因此合法形态只能是：

```text
F finalized
├── Candidate A  view 100
├── Candidate B  view 101
└── Candidate C  view 102
```

下面的区块在 `A` finalized 之前不允许生产或 live-import：

```text
F ── A(unfinalized) ── A2   // A2 非法或必须等待 A finalized
```

### 4.3 本地 finalized 落后的处理

节点可能先收到 `H + 1` 区块，但本地只知道 `H` 已导入、尚未处理对应 GRANDPA commit。此时不能把 `H + 1` 判为坏块，而应：

1. 将其放入 `UntilParentFinalized`；
2. 请求/等待父块的 justification 或 commit；
3. 订阅 finality notification；
4. 父块成为本地 finalized head 后重新验证并导入；
5. 如果本地 finalized 链已经选择了冲突父块，则将其作为 stale proposal 丢弃。

`finality_notification_stream` 只作为唤醒信号。它不保证为每一个中间 finalized block 单独发事件，所以每次被唤醒都必须重新读取：

```rust
client.info().finalized_hash
client.info().finalized_number
```

## 5. 确定性候选选择

### 5.1 为什么不能继续使用 Aura `LongestChain`

在本方案中，所有候选都是 finalized parent 的直接子块，区块高度相同。`LongestChain` 无法提供协议级唯一优先级，节点可能因导入顺序不同选择不同 sibling，导致 GRANDPA prevote 长时间分裂。

### 5.2 候选排序

建议对所有合法 candidate 使用完全确定的 rank：

```text
rank(candidate) = (aura_slot/view, block_hash)
preferred       = lexicographic_min(rank)
```

规则含义：

1. 优先最早成功产生的合法 view；
2. 同一 proposer equivocate 时，用 block hash 做稳定 tie-break；
3. 所有节点看到相同 candidate set 后必然选择同一区块；
4. 更晚 view 不会持续抢占已经传播的早期合法 proposal。

`block_hash` tie-break 只是为了确定性，不代表 equivocation 可以被忽略；两个区块及签名仍应保留为 equivocation proof。

### 5.3 CandidateStore

为了重启后保持相同选择，需要持久化：

```text
candidate/<parent_hash>/<block_hash> -> { number, view, author }
preferred/<parent_hash>              -> block_hash
local_proposal_lock/<set>/<view>     -> block_hash
```

`FinalizedParentBlockImport` 应像 `BabeBlockImport` 一样：

- 在调用 inner import 前计算候选状态和 fork choice；
- 将 CandidateStore auxiliary 写操作附加到 `BlockImportParams`；
- 设置 `ForkChoiceStrategy::Custom(is_preferred)`；
- inner 返回错误或任何非 `ImportResult::Imported` 结果时恢复内存 candidate state；
- finality action 清理旧 parent 下的落选 candidates。

### 5.4 SelectChain 规则

`DeterministicCandidateSelectChain::finality_target(base)` 使用以下规则：

```text
base == current finalized head:
    返回 preferred child；没有 candidate 时返回 base

base == preferred candidate / 上轮 estimate:
    返回 base，因为不允许存在未 finalized grandchild

base 不在 current finalized chain:
    返回错误或回退到 current finalized head
```

这样 GRANDPA 的 prevote target 与 Client 的 best candidate 使用同一排序规则。

## 6. Authoring Coordinator

不能直接复用通用 `SimpleSlotWorker::on_slot`，因为它从 `SelectChain` 获取的 `chain_head` 可能是未 finalized candidate；而 view-change 需要仍然基于 finalized parent 产生同高度 sibling。

应新增 `SequentialAuthoringCoordinator`，每个 slot 执行：

```mermaid
flowchart TD
    A["收到新 Aura slot/view"] --> S{"节点仍在 major sync?"}
    S -- "是" --> X["跳过 authoring"]
    S -- "否" --> I["读取 client.info"]
    I --> R{"GRANDPA voter 对当前 set ready?"}
    R -- "否" --> X
    R -- "是" --> H["加载 finalized_header"]
    H --> AU["从 finalized state 获取 Aura authorities"]
    AU --> L{"slot_author(view) 是本地 key?"}
    L -- "否" --> X
    L -- "是" --> P{"本地已经知道该 parent 的合法 candidate?"}
    P -- "是" --> X
    P -- "否" --> K{"本地 proposal lock 已签过本 view?"}
    K -- "是" --> X
    K -- "否" --> B["以 finalized_header 为 parent 构建区块"]
    B --> SG["写 proposal lock 并添加 Aura seal"]
    SG --> IM["通过统一 import pipeline 导入和广播"]
```

“已经知道 candidate 就不再提案”是减少 sibling 的优化，而不是安全条件。没有看到该 candidate 的下一 view proposer仍可能产生 sibling；这正是网络延迟下保持 liveness 所需的 view-change 行为。

### 6.1 正常路径时序

```mermaid
sequenceDiagram
    participant S as Aura Slot Scheduler
    participant P as Proposer
    participant I as Import Pipeline
    participant G as GRANDPA Voters
    participant C as Client

    S->>C: 读取 finalized head F
    S->>S: slot_author(view) == local key
    S->>P: propose(parent = F)
    P->>I: block B at height F + 1
    I->>C: 导入 B，设为 preferred candidate
    C-->>G: B 可作为 finality target
    G->>G: Prevote / Precommit
    G->>C: Commit，apply_finality(B)
    C-->>S: finality notification
    S->>C: 重新读取 finalized head = B
    Note over S: 后续 slot 才能生产 B 的子块
```

### 6.2 proposer 离线与 view-change

```mermaid
flowchart LR
    F["F finalized"] --> V1["view 10: Authority A"]
    V1 -->|"A 离线，无 proposal"| V2["view 11: Authority B"]
    V2 -->|"B 提出 X"| X["Candidate X"]
    X --> G["GRANDPA quorum"]
    G --> XF["X finalized"]
    XF --> V3["下一高度继续轮值"]
```

如果 A 的 proposal 只传播到部分节点，B 可能在下一 view 产生 sibling。确定性 rank 和 GRANDPA quorum 最终选择唯一 candidate；不能为了追求“从不产生 sibling”而禁止 view-change，否则 A 的故障会永久停止链。

## 7. GRANDPA 配置与改造

### 7.1 必须移除默认 voting rules

配置应从：

```rust
voting_rule: grandpa::VotingRulesBuilder::default().build(),
```

改为：

```rust
voting_rule: grandpa::VotingRulesBuilder::new().build(),
```

或者实现只允许在 `[base, preferred]` 内投票、但不主动落后 preferred tip 的专用 `VotingRule`。

本方案每次只有一个未 finalized 高度，GRANDPA 必须能够直接 prevote 当前 preferred candidate。

### 7.2 每块 justification

GRANDPA 无论 `justification_generation_period` 是多少，都会把满足 quorum 的区块标记 finalized。该参数只决定多久持久化/传播一次完整 justification。

如果协议要求每一个 committed block 都携带可独立验证的 finality proof，配置：

```text
justification_generation_period = 1
```

如果只要求本地 Client finality gate，可以保留更大的周期。

### 7.3 Voter-ready 屏障

finalized block 可能同时触发 GRANDPA authority set change。此时顺序必须是：

```text
transition block finalized by old set
        ↓
GrandpaBlockImport / Environment 应用 new set
        ↓
VoterWork 收到 ChangeAuthorities
        ↓
持久化新 VoterSetState 并 rebuild_voter
        ↓
向 coordinator 发布 voter-ready(set_id, base_hash)
        ↓
新 Aura leader 才允许生产下一块
```

否则新区块可能已经由新 Aura set 生产，但本地 GRANDPA 仍在旧 set 上，造成不必要的 finality stall。

## 8. Aura 与 GRANDPA authority set 对齐

Aura 使用 `AuraApi::authorities(parent_hash)`，GRANDPA 使用自己的 authority set 与 `set_id`。两者 key 类型可以不同，但生产环境必须满足成员关系一致：

```text
Session validator i
├── Aura key: 负责 proposer 轮值
└── GRANDPA key + weight: 负责 quorum 投票
```

建议 Runtime 使用同一个 session validator 集合派生 Aura 和 GRANDPA authorities，并遵守：

1. transition block 由旧 GRANDPA set finalize；
2. transition block 的 finalized Runtime state 暴露新 Aura set；
3. GRANDPA 在同一 finalized 边界切换到新 voter set；
4. coordinator 等待 voter-ready 后启动下一高度；
5. warp/state sync 后同时重建两个 authority view。

如果 Aura 与 GRANDPA 成员集合独立变化，虽然 GRANDPA finality safety 仍可单独成立，但 proposer availability、set handoff 和故障阈值将很难形成清晰的 BFT 模型，不建议这样配置。

## 9. 安全性说明

### 9.1 不会 finalize 两个 sibling

假设 GRANDPA 在同一 authority set 中需要超过 `2/3` 权重才能 finalize：

```text
Quorum A > 2/3
Quorum B > 2/3
交集权重 > 1/3
```

若少于 `1/3` 权重 Byzantine，则两个冲突 sibling 不可能同时获得合法 commit。GRANDPA 的 round/estimate 和持久化防双签逻辑继续承担该安全性。

### 9.2 下一高度只能延伸 finalized chain

authoring 和 live import 两侧都检查 parent：

```text
new_block.parent_hash == client.info().finalized_hash
```

因此诚实节点不会产生：

```text
F ── A(unfinalized) ── A2
```

当唯一 candidate `A` finalized 后，`A` 才成为下一次 proposal 的 parent。

### 9.3 瞬时 fork 与 committed fork

协议可能暂时看到：

```text
F finalized
├── A unfinalized
└── B unfinalized
```

但不允许看到诚实节点构建的：

```text
F finalized
├── A finalized
└── B finalized
```

因此“无 fork”应准确表述为“无 finalized fork”，而不是“内存和网络中从未出现候选 sibling”。

## 10. 活性条件与停链场景

协议活性要求：

- 网络最终同步；
- 超过 `2/3` GRANDPA voting weight 在线；
- 后续 view 中最终出现一个诚实 Aura proposer；
- Runtime 执行和区块传播在合理时间内完成；
- authority transition 的 voter-ready 屏障最终完成。

下面情况会按设计停止链，而不是牺牲安全继续出块：

- GRANDPA 在线权重不超过 `2/3`；
- finalized parent 的 state 不可用；
- Aura proposer 集合与 GRANDPA set 严重错配；
- finality proof/commit 无法传播；
- transition 后新 voter set 无法启动。

quorum BFT 无法同时保证任意网络分区下的安全和活性；发生 quorum 丢失时停止出块是预期行为。

## 11. 同步、重启和特殊路径

### 11.1 Initial sync / warp sync

同步历史链时不能按 live gate 要求“一块 finalized 后才导入下一块”，否则同步效率会非常低。建议：

- `NetworkInitialSync`、`WarpSync`、state import 允许批量导入已由同步协议保护的历史区块；
- 同步期间关闭本地 authoring；
- Aura header/seal 和 GRANDPA justification 仍按现有策略验证；
- 同步完成后，以 `client.info().finalized_*` 重建 coordinator；
- 从 Backend leaves 和 CandidateStore 重建当前高度候选；
- 恢复 live finalized-parent gate。

### 11.2 重启防 equivocation

在签署 Aura proposal 之前，必须先持久化：

```text
(grandpa_set_id, finalized_parent_hash, aura_view) -> proposed_block_hash
```

节点重启后如果同一 view 已签过 proposal，只能重发原区块，不能重新构造另一个区块。它与 GRANDPA 已有的 prevote/precommit 持久化共同构成两层防双签。

### 11.3 落后节点产生旧 proposal

落后节点可能仍以旧 finalized head 为父块产生 proposal。其他节点应：

- 保留足够信息用于 equivocation/诊断；
- 设置 `ForkChoiceStrategy::Custom(false)`；
- 不把它交给当前 GRANDPA target selection；
- 不允许它回滚已经 finalized 的 canonical chain。

## 12. 代码改造清单

| 位置 | 改造 |
| --- | --- |
| [`aura/src/standalone.rs`](client/consensus/aura/src/standalone.rs) | 直接复用 `slot_author`、`claim_slot`、pre-digest 和 seal |
| [`aura/src/import_queue.rs`](client/consensus/aura/src/import_queue.rs) | 复用 `AuraVerifier`；在其后增加 finalized-parent import wrapper |
| [`aura/src/lib.rs`](client/consensus/aura/src/lib.rs) | 不直接使用连续 `start_aura`；抽取 proposer 构建能力给新 coordinator |
| [`slots/src/lib.rs`](client/consensus/slots/src/lib.rs) | 复用 slot ticker；不复用固定以 best chain 为 parent 的 `SimpleSlotWorker::on_slot` |
| 新 `deterministic-finality/coordinator.rs` | finalized/slot 双事件驱动和 proposer 调度 |
| 新 `deterministic-finality/block_import.rs` | parent gate、candidate aux、fork choice、失败回滚 |
| 新 `deterministic-finality/select_chain.rs` | `(view, hash)` 确定性候选选择 |
| [`grandpa/src/environment.rs`](client/consensus/grandpa/src/environment.rs) | 继续通过 `SelectChain` 获取 candidate；必要时增加 voter-ready 通知 |
| [`grandpa/src/lib.rs`](client/consensus/grandpa/src/lib.rs) | `VoterWork::rebuild_voter` 成功后发布 set-ready |
| 节点 `service.rs` | 组装 AuraVerifier → 新 import wrapper → GrandpaBlockImport → Client；启动 coordinator 和 voter |
| Runtime session 配置 | 对齐 Aura/GRANDPA 成员变化和切换边界 |

## 13. 分阶段实现建议

### Phase 0：单 authority 原型

目标是验证逐块 finality gate：

1. 单 Aura authority；
2. 单 GRANDPA authority；
3. authoring parent 必须等于 `finalized_hash`；
4. GRANDPA 使用空 voting rules；
5. 每个 block finalized 后才在后续 slot 生产下一块。

这一阶段不会遇到诚实 proposer 竞争，最适合验证事件链和排除死锁。

### Phase 1：多 authority + 确定性 sibling 选择

增加：

- Aura view 轮换；
- CandidateStore；
- `(view, hash)` rank；
- custom fork choice 和 SelectChain；
- `UntilParentFinalized`；
- proposal equivocation lock。

### Phase 2：authority transition 和故障恢复

增加：

- Aura/GRANDPA session 对齐；
- voter-ready barrier；
- state/warp sync rebuild；
- stale candidate pruning；
- equivocation report；
- 完整 metrics 和 telemetry。

## 14. 必须覆盖的测试

### 单元测试

- parent 不是 current finalized head 时拒绝 live authoring；
- 高度超过 `finalized + 1` 时 defer/reject；
- 同一 candidate set 在不同导入顺序下得到相同 preferred hash；
- 同一 `(parent, view)` 本地不能签两个 proposal；
- inner import 失败时 candidate state 回滚；
- finality action 正确清理 losing siblings；
- default GRANDPA voting rules 未被误用。

### 多节点集成测试

- 正常情况下链上始终只有一个未 finalized 高度；
- proposer 离线后下一 view authority 能继续；
- 两个 sibling 传播顺序不同，最终所有节点 finalize 同一个；
- `<1/3` Byzantine equivocation 不产生冲突 finality；
- `>1/3` 但 `<2/3` 故障时停链而不产生冲突；
- 分区恢复后 candidate selection 收敛；
- authority set transition 后先 rebuild GRANDPA voter 再出块；
- 节点重启后不重复签 proposal/prevote/precommit；
- 落后节点先收到 child、后收到 parent commit 时能正确 defer 和恢复。

## 15. 最终建议

该方案适合以下目标：

- permissioned validator set；
- 更重视确定性 finality，而不是吞吐量；
- 接受“一次只推进一个高度”；
- quorum 不足时宁可停链；
- 希望复用 Substrate 的 Aura author/seal 和 GRANDPA 投票网络。

不应把它描述为“修改 Aura 的一个 backoff 参数”。更准确的定位是：

> 使用 Aura authority rotation 进行 proposer selection，使用 GRANDPA quorum 进行逐高度 commit，并由新的 coordinator 和 import policy 把两者约束成未确定深度为 1 的 BFT 协议。

如果业务要求多 authority 下连瞬时 sibling proposal 都绝对不能出现，那么只能使用中心化单 proposer，或者重新实现带 proposal-lock、prepare-certificate 和 view-change certificate 的完整 Tendermint/HotStuff 状态机；Aura + GRANDPA 的松耦合组合无法提供这个更强保证。
