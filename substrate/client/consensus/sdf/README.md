# Sequential Deterministic Finality（SDF）方案（当前实现）

Sequential Deterministic Finality（SDF）在 native client 中实现逐块出块，并复用 Aura
authority 身份和 GRANDPA finality。SDF 不使用 slot，也不使用 view；下一高度只有在当前区块
finalized 后才会开放。

## 1. 核心约束

设当前 finalized head 为 `F`，当前所有 live proposal 都必须满足：

```text
proposal.parent_hash == F.hash
proposal.number      == F.number + 1
```

因此正常运行时最多只有一个未 finalized 高度：

```text
... ── F finalized
       ├── Primary proposal
       └── Backup proposal
```

同高度可以短暂存在 sibling proposal，但不能在它们之上继续出块。最终选择和安全性由
GRANDPA 的投票与超过 `2/3` 权重的 quorum 保证。

## 2. 两类 Proposal

SDF header 通过 `ProposalKind` 区分两种 proposal：

| 类型 | 产生方式 | 验证规则 | 优先级 |
| --- | --- | --- | --- |
| `Primary` | `authorities[(block_number - 1) % N]` 对该高度正常构块 | 必须由对应 leader 签名 | 高 |
| `Backup` | 非 leader authority 延迟构造确定性空块 | 无 authority author，使用固定无签名 seal | 低 |

Backup 只包含 runtime 生成的 inherents，不包含普通交易。它的 timestamp 固定复用
`parent_timestamp`，所以所有节点针对同一个 parent 会得到相同的 Backup header、body 和 hash。
网络导入时会基于父块状态重新生成 inherents，并要求整个 extrinsics 列表完全相等。

Primary 和 Backup 同时存在时始终优先选择 Primary；同类型发生异常重复时，再使用完整 block
hash 作为确定性 tie-break。优先级直接来自 `ProposalKind`，不存在独立 proposal 状态对象或
临时存储。

## 3. 总体架构

```mermaid
flowchart TD
    TX["Transaction Pool"] --> BW["Block Scheduler"]
    DB["Client / Backend"] -. "finalized head" .-> BW
    BW --> W["SDF Worker"]

    W --> BI["FinalizedParentBlockImport"]
    NB["Network Block"] --> V["SdfVerifier"]
    V --> BI
    BI --> GB["GrandpaBlockImport"]
    GB --> DB

	DB --> PS["ProposalSelectChain"]
	PS --> GV["GRANDPA Voter"]
	GV --> DB
	DB -. "finality notification" .-> BW
```

Backend 是已导入 proposal 的唯一事实来源。SDF 不维护额外的内存或 aux-db proposal
索引；需要判断某种 `ProposalKind` 是否存在、或选择 GRANDPA 目标时，直接扫描 finalized
head 的直接 children。

## 4. 核心模块

| 模块 | 作用 |
| --- | --- |
| [`block_worker.rs`](client/consensus/sdf/src/block_worker.rs) | 调度下一个 block number；监听交易和 finality，并触发 Primary 或 Backup |
| [`worker.rs`](client/consensus/sdf/src/worker.rs) | 查询 block-number leader，执行 finalized-parent 门禁、构块、持久化本地签名锁并导入 |
| [`digests.rs`](client/consensus/sdf/src/digests.rs) | 定义 `ProposalKind`、SDF pre-runtime digest、Primary 签名和固定 Backup seal |
| [`import_queue.rs`](client/consensus/sdf/src/import_queue.rs) | 验证 leader、签名、Backup 确定性和 runtime inherents |
| [`select_chain.rs`](client/consensus/sdf/src/select_chain.rs) | GRANDPA 按 `ProposalKind` 选择 finalized head 的直接子块 |
| [`block_import.rs`](client/consensus/sdf/src/block_import.rs) | 限制 live import 只能推进 finalized head 的下一高度，并设置 fork choice |
| [`voting_rule.rs`](client/consensus/sdf/src/voting_rule.rs) | 延迟 GRANDPA 对 Backup 的投票，为 Primary 的传播和导入预留时间 |
| [`lib.rs`](client/consensus/sdf/src/lib.rs) | 声明模块并对外导出 SDF 组件 |

Runtime 中没有 SDF pallet。`pallet-aura` 仅保存 authority list，SDF 只调用
`AuraApi::authorities`；Aura slot duration、Aura worker 和 Aura digest 都不参与 SDF 调度。

## 5. 出块流程

```mermaid
flowchart TD
    F["读取 finalized head F"] --> N["目标高度 n = F.number + 1"]
    N --> L{"本地是 n 的 leader?"}
    L -- "是" --> P["有 ready tx 立即构造 Primary；否则等待 empty-block delay"]
    L -- "否，但持有 authority key" --> B["等待 backup delay，构造确定性 Backup"]
    P --> R{"finalized parent 和 proposal 状态复检"}
    B --> R
    R -- "通过" --> I["本地导入并广播"]
    R -- "变化" --> D["丢弃本次 proposal"]
    I --> G["GRANDPA prevote / precommit"]
    G --> Q{"超过 2/3 权重?"}
    Q -- "否" --> G
    Q -- "是" --> X["Finalize"]
    X --> F
```

具体规则：

1. Primary leader 在交易池存在 ready transaction 时立即尝试出块；否则等待
   `EMPTY_BLOCK_DELAY` 后产生不含普通交易的 Primary。
2. 非 leader authority 忽略交易通知，等待更长的 `BACKUP_DELAY` 后产生 Backup，给 Primary
   构造和传播预留时间。
3. 已知 Primary 会停止该高度的所有本地出块；已知 Backup 只会阻止重复 Backup，不会阻止
   后到的 Primary。
4. proposal 开始前以及签名/导入前都会重新检查 parent 仍是当前 finalized head；构块期间
   finality 前进时会丢弃过期 proposal。
5. Primary 签名前持久化 `(parent_hash, block_number) -> pre_seal_hash`，防止本地节点对同一
   parent 和高度签署两个不同 proposal。Backup 无签名，不使用该锁。
6. 当前高度 finalized 后，scheduler 才开始处理下一个 block number。

## 6. 导入和选择

Live import 分为三种情况：

- finalized head 的直接子块：正常验证并按照 `ProposalKind` 设置 fork choice；
- 高于下一高度的 live 区块：拒绝，等待它的 parent 先 finalized；
- 已过期或不再基于 finalized head 的远端区块：可以作为非首选分支保存，本地过期 proposal
  直接拒绝。

Initial sync、warp sync、gap sync 和 state import 继续使用 Substrate 的历史同步路径。

GRANDPA 的 select chain 每次直接从 backend 读取 finalized head 的 children，先选 Primary，
再选 Backup。SDF scheduler 和 GRANDPA 共享 finalized parent 首次被本地观察到的单调时钟；
Backup authoring deadline 为 `observed_at + BACKUP_DELAY`，Backup voting deadline 为
`observed_at + BACKUP_DELAY + BACKUP_FINALITY_GRACE`。

SDF voting rule 会在每个 GRANDPA round 选择 target 时检查该 deadline：Primary 直接作为
target；Backup 未到 deadline 时把本轮投票限制到安全的 round base；Backup 到达 deadline 后
才允许成为投票 target。本轮已经投给 base 后到达的 Primary 会在下一 round 重新选择，不会在
同一 round 二次 prevote。deadline 不会因 round 推进而重新计时。如果 GRANDPA 当前 round 已经
以某个 Backup 为 base，则不能跳到它的 sibling Primary，因为 finality target 必须是 base 的
后代。

## 7. Solochain 配置

[`node/src/service.rs`](../templates/solochain/node/src/service.rs) 负责装配 SDF import queue、
worker、GRANDPA proposal select chain 和 GRANDPA。

| 配置 | 当前值 | 含义 |
| --- | --- | --- |
| `EMPTY_BLOCK_DELAY` | `100ms` | Primary 没有 ready transaction 时的等待时间 |
| `PROPOSAL_TIMEOUT` | `66ms` | 单次构块的最大预算 |
| `BACKUP_DELAY` | `232ms` | 从共同起点到非 leader authority 可以产生 Backup 的时间 |
| `BACKUP_FINALITY_GRACE` | `66ms` | Backup authoring deadline 后额外等待迟到 Primary 的时间；投票 deadline 为 `298ms` |
| `Timestamp::MinimumPeriod` | `0` | 允许 Backup 复用 parent timestamp |
| GRANDPA `gossip_duration` | `5ms` | 模板当前使用的投票 gossip 参数 |

## 8. 边界

- GRANDPA 无法获得超过 `2/3` 权重时，当前高度不会 finalized，链也不会继续增长。
- SDF authoring 的本地门禁只要求 proposal 基于当前 finalized head。GRANDPA pause
  或 authority-set handoff 本身不会额外阻止该高度构造 proposal。
- Primary 优先策略只能影响尚未选定 GRANDPA base 的情形。若某一 round 已以 Backup 为
  base，不能违反 GRANDPA descendant 约束切换到 sibling Primary。
- SDF 规则位于 native client；参与共识的节点必须运行兼容版本。
- `sdf1` header 与原 Aura header、旧 view-based SDF header 不兼容，升级测试应使用新的
  chain state 或清理旧 base path。

一句话概括：

> SDF 只在 finalized head 上为下一 block number 产生高优先级 Primary 或确定性 Backup，
> GRANDPA finalize 其中一个 proposal 后才开放下一高度。
