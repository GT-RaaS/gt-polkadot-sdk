# GRANDPA 客户端共识处理流程

本文描述 `sc-consensus-grandpa` 的核心流程。该 crate 主要负责把 `finality-grandpa` 提供的投票状态机接入 Substrate 的区块导入、网络、Runtime、authority set 和 Client 最终确定接口。

建议按顺序阅读七张图：组件总览、启动、区块导入、单轮投票、最终确定、authority 变更、网络同步。

## 1. 组件总览

```mermaid
flowchart LR
    B["新区块"] --> BI["GrandpaBlockImport"]
    BI --> C["Substrate Client"]

    L["LinkHalf<br/>共享持久状态和命令通道"] --> W["VoterWork"]
    W --> V["finality-grandpa Voter"]
    V <--> E["Environment"]

    E <--> N["NetworkBridge<br/>round / commit / catch-up"]
    E --> C
    BI -. "authority 变更命令" .-> W

    C --> F["FinalityNotification"]
```

`block_import` 同时创建 `GrandpaBlockImport` 和 `LinkHalf`。前者观察所有导入区块中的 GRANDPA digest 与 justification；后者把 Client、authority set、voter state 和命令通道交给后台 voter。

真正的 prevote/precommit 状态机主要位于依赖 crate `finality-grandpa`。本目录中的 `Environment` 为它提供链查询、计时器、网络收发、持久化和最终确定能力。

## 2. 初始化与启动 voter

```mermaid
flowchart TD
    A["block_import"] --> P["从 Aux DB 加载 PersistentData"]
    P --> P1["AuthoritySet<br/>set_id + pending changes"]
    P --> P2["VoterSetState<br/>completed/current rounds"]
    P1 --> L["创建 GrandpaBlockImport + LinkHalf"]
    P2 --> L
    L --> R["run_grandpa_voter"]
    R --> N["创建 NetworkBridge 和 Environment"]
    N --> S{"VoterSetState 是 Live?"}
    S -- 否 --> X["暂停投票，等待命令"]
    S -- 是 --> V["从最后 completed round<br/>创建 finality-grandpa Voter"]
    V --> K{"本地 keystore 有当前 authority key?"}
    K -- 是 --> K1["参与签名和投票"]
    K -- 否 --> K2["不签名，仍可处理网络消息"]
```

持久化 round 状态的目的，是节点重启后不会在同一个 round 重新签署冲突的 prevote 或 precommit。`SharedVoterState` 还会把当前 voter 状态暴露给 RPC 查询。

authority set 变化时，`VoterWork` 会收到 `ChangeAuthorities` 命令，更新 `set_id`、voters 和 round base，然后重建内部 voter。

## 3. GrandpaBlockImport 区块导入

```mermaid
flowchart TD
    A["收到 BlockImportParams"] --> S{"特殊情况?"}
    S -- "区块已存在" --> E["移除重复 justification<br/>交给 Client"]
    S -- "携带完整 state" --> ST["导入并最终确定 state<br/>从 Runtime 重建 AuthoritySet"]
    S -- "普通区块" --> D["扫描 ScheduledChange / ForcedChange"]
    D --> P["更新 pending authority changes<br/>写入 auxiliary 操作"]
    P --> I["暂时取出 justification<br/>调用 Client import_block"]
    I --> O{"导入成功?"}
    O -- 否 --> RB["回滚内存 AuthoritySet"]
    O -- 是 --> J{"包含需要处理的<br/>GRANDPA justification?"}
    J -- 否 --> OK["完成区块导入<br/>必要时请求 justification"]
    J -- 是 --> V["验证 justification"]
    V --> F["最终确定目标区块<br/>必要时切换 authority set"]
```

所有区块都应经过 `GrandpaBlockImport`，否则节点可能错过 Runtime 在 header digest 中声明的 authority set 变化。

标准 authority change 在导入时只进入 pending tree，必须等有效区块被最终确定后才正式启用。Forced change 可以在满足 best-chain 深度条件后暂停旧 voter 并切换集合。若底层区块导入失败，RAII guard 会恢复导入前的内存 authority state。

justification 不会对同步中的每个区块都执行昂贵校验：authority change 区块必须处理，其他区块按照 `justification_import_period` 周期性处理。

## 4. 一个 GRANDPA round 的投票流程

```mermaid
flowchart TD
    A["开始 Round r<br/>base = 已知最终区块"] --> P["本轮 Primary 可选地广播<br/>PrimaryPropose"]
    P --> T["寻找包含 base 的最佳链<br/>并应用 voting rule / authority limit"]
    T --> PV["广播 Prevote"]
    PV --> G["聚合超过 2/3 voting weight<br/>得到 Prevote-GHOST"]
    G --> PC["广播 Precommit<br/>目标基于 Prevote-GHOST"]
    PC --> Q{"某区块获得超过 2/3<br/>Precommit 支持?"}
    Q -- 是 --> F["该区块及其祖先可最终确定<br/>形成 Commit"]
    Q -- 否 --> C["记录本轮 estimate<br/>继续后续 round"]
    F --> R["持久化 completed round<br/>进入 Round r + 1"]
    C --> R
```

Round 不是区块高度，也不是出块 slot。一个 round 可以一次最终确定多个连续区块；一个 round 也可能没有推进最终性，只产生供下一轮使用的 estimate。

`Environment::round_data` 为每轮创建 round 网络流，并提供两个本地计时器：prevote timer 为 `2 × gossip_duration`，precommit timer 为 `4 × gossip_duration`。投票目标还会受到 pending authority change 的 handoff 高度和自定义 `VotingRule` 限制。

本地发出的 PrimaryPropose、Prevote 和 Precommit 都会先写入 `VoterSetState`，再继续协议，防止进程重启后对同一 round 双签。检测到其他 authority equivocation 时，会尝试通过 Runtime 提交 unsigned report。

## 5. Commit 到区块最终确定

```mermaid
flowchart TD
    A["finality-grandpa 产出<br/>round + Commit"] --> E["Environment.finalize_block"]
    E --> L["锁定 Client import 与 AuthoritySet"]
    L --> AC["应用或剪枝已到期的<br/>standard authority changes"]
    AC --> J["由 Commit 构造 GrandpaJustification<br/>补充 vote ancestry headers"]
    J --> P{"需要持久化 justification?"}
    P -- "周期到达或 authority change" --> P1["随最终区块保存 justification"]
    P -- 否 --> P2["不随目标区块保存 justification"]
    P1 --> F["Client.apply_finality"]
    P2 --> F
    F --> D["同一导入操作更新 best justification<br/>必要时写入 AuthoritySet 和 set_id"]
    D --> N["发布 finality / justification 通知"]
```

`Commit` 主要包含目标区块和带签名的 precommits；`GrandpaJustification` 在此基础上增加 round 与 ancestry headers，使接收方可以独立验证这些 precommit 目标确实能够共同最终确定目标区块。

最终确定在 `client.lock_import_and_run` 中完成，区块 finality、best justification 和 authority set 辅助状态尽量作为同一导入操作提交。若更新失败，内存 authority set 会恢复到旧值。

如果这次 finality 启用了新 authority set，函数返回 `ChangeAuthorities` 命令；`VoterWork` 随后以新的 `set_id` 和 voters 重建 voter。

## 6. Authority set 变更

```mermaid
flowchart TD
    S["区块 digest 声明<br/>ScheduledChange + delay"] --> P["GrandpaBlockImport 将变化加入<br/>fork-aware pending tree"]
    P --> L["current_limit 限制投票<br/>不越过最早 handoff 高度"]
    L --> F["对应分支的 effective block<br/>被最终确定"]
    F --> A["按顺序应用 standard change<br/>剪除冲突分支的 pending changes"]
    A --> U["set_id + 1<br/>更新 current authorities"]
    U --> J["强制保存该边界的 justification"]
    J --> C["发送 ChangeAuthorities 命令"]
    C --> R["以变更生效区块为 base<br/>启动新 voter"]
```

标准变化的生效高度为“信号区块高度 + delay”。旧 authority set 不会投票越过最早的 handoff 高度，从而保证 authority changes 按顺序最终确定。

pending standard changes 也是 fork-aware 的：只有最终链上的变化会生效，冲突分支上的变化会被剪除。Forced change 用于 finality 长时间停滞的恢复路径，其生效依据 best-chain 深度，并使用 `median_last_finalized` 作为新 voter 的起点提示。

## 7. 网络消息、缺块等待与同步

```mermaid
flowchart TD
    R["Round 消息<br/>Propose / Prevote / Precommit"] --> RV["检查 set、round、authority 和签名"]
    RV --> RI{"投票目标区块已导入?"}
    RI -- 否 --> RS["请求同步目标区块<br/>等待 import notification"]
    RI -- 是 --> V["交给当前 round voter"]
    RS --> V

    G["Global 消息<br/>Commit / CatchUp"] --> GV["检查结构、权重和签名"]
    GV --> GI{"所有引用区块已导入?"}
    GI -- 否 --> GS["请求同步并暂存消息"]
    GI -- 是 --> GP["交给 voter 或 observer"]
    GS --> GP
```

GRANDPA 消息只携带区块 hash 和高度，节点必须先有对应 header 才能验证 ancestry。`UntilVoteTargetImported` 和 `UntilGlobalMessageBlocksImported` 会暂存消息、触发 fork sync，并在相关区块导入后继续处理；hash 对应的真实高度与消息不一致时会丢弃消息。

Round 消息服务于当前投票；Commit 在 global topic 上传播已经达成的最终性；CatchUp 携带某个已完成 round 的 prevotes 和 precommits，帮助落后节点恢复 round 状态。可选 observer 不参与完整 prevote/precommit 协议，只验证 Commit 并据此最终确定区块。

## 关键代码入口

| 职责 | 代码入口 |
| --- | --- |
| 组件装配、`LinkHalf`、`VoterWork`、`run_grandpa_voter` | [`src/lib.rs`](../src/lib.rs) |
| 区块导入、authority digest、justification import | [`src/import.rs`](../src/import.rs) |
| round 环境、投票持久化、最终确定、目标链选择 | [`src/environment.rs`](../src/environment.rs) |
| authority set 与 pending change tree | [`src/authorities.rs`](../src/authorities.rs) |
| round/global gossip、签名校验、commit/catch-up | [`src/communication/mod.rs`](../src/communication/mod.rs) |
| 未知投票目标的同步与等待 | [`src/until_imported.rs`](../src/until_imported.rs) |
| justification 构造与验证 | [`src/justification.rs`](../src/justification.rs) |
| authority/voter state 持久化 | [`src/aux_schema.rs`](../src/aux_schema.rs) |
| 仅处理 Commit 的 observer | [`src/observer.rs`](../src/observer.rs) |
| 最终投票目标限制规则 | [`src/voting_rule.rs`](../src/voting_rule.rs) |
