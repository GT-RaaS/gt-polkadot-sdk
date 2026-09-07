# SDF Timeout Network 服务流程

本文对应 [`timeout_network`](../src/timeout_network.rs) 及其
[`communication/`](../src/timeout_network/) 子模块，用两张图说明 timeout 服务之间的关系，
以及一个 view 从超时投票到形成 Timeout Certificate（TC）的主要流程。

## 1. 服务关系

```mermaid
flowchart LR
    subgraph SCHEDULER["调度、出块与最终性"]
        VW["ViewWorker<br/>view 调度器"]
        SW["SdfWorker<br/>leader 判断与 proposal"]
        VR["SharedVoterReady<br/>当前 GRANDPA set_id"]
        GV["GRANDPA Voter"]
        SC["DeterministicCandidateSelectChain"]
    end

    subgraph TIMEOUT["SDF Timeout Service"]
        H["TimeoutHandle<br/>纯 actor command sender"]
        W["TimeoutNetworkWorker<br/>actor + 密码学校验 + vote 聚合"]
        G["GossipEngine<br/>SDF timeout topic"]
        V["TimeoutGossipValidator<br/>size / decode / relevance admission"]
    end

    subgraph STATE["链状态"]
        C["Client<br/>finalized head / notifications"]
        R["Runtime GRANDPA API<br/>authorities + set_id"]
        CS["CandidateStore<br/>唯一持久化的 tc_view / TC / preferred"]
    end

    P["其他节点的<br/>SDF Timeout Service"]

    VW -->|"on_view / ready_set_for_parent"| SW
    GV -->|"发布可用 voter set"| VR
    VR -->|"ready_set_for_parent"| SW
    CS -->|"tc_round"| VW
    SW <--> CS
    CS --> SC
    SC -->|"GRANDPA 投票目标"| GV

    VW -->|"wait_until_ready / request_timeout / subscribe"| H
    H -->|"Wait / Request / Subscribe command"| W
    W -->|"subscriber stream：TC 唤醒信号"| VW
    GV -.->|"启动前 wait_until_ready"| H

    W <-->|"snapshot / prepare TC / persist / commit<br/>共享 import_lock"| CS
    C -->|"FinalityNotification"| W
    W -->|"grandpa_authorities / current_set_id"| R

    P <--> G
    G -->|"同步 admission"| V
    V -->|"ProcessAndDiscard / Discard"| G
    G -->|"admitted message + sender"| W
    W -->|"密码学校验成功后 gossip_message"| G
    W -.->|"更新 relevance context"| V
```

几个名称相近但职责不同的组件需要区分：

- `ViewWorker` 负责 view 的时间与事件调度；`SdfWorker` 实现 leader 判断和 proposal；
  `TimeoutNetworkWorker` 是串行处理 command、网络消息、finality 和重广播的 actor。
- `TimeoutHandle` 只持有 command sender。`subscribe` 也会发送 `Subscribe` command，由 worker
  注册订阅者，并从 `CandidateStore` 回放当前最高 TC。
- `CandidateStore` 是 tc view、TC 和 preferred candidate 的唯一持久化真源。scheduler 通过
  `tc_round` 读取权威状态；timeout worker 通过一次 `snapshot` 同时读取 tc view、TC 和是否已有
  candidate。
- 本地签出的 timeout vote 和远端散票都只保存在当前进程的 `ActiveRound`/`VoteAccumulator`
  中；只有 tc view、TC 和 preferred candidate 会持久化。
- `TimeoutGossipValidator` 是 `GossipEngine` 同步调用的 admission callback，不是后台任务。它只做
  消息大小、SCALE 解码和当前 context/view 相关性判断，不验证签名或带权阈值。

网络消息通过 admission 后，以 `ProcessAndDiscard` 交给 worker。worker 重新确认 live context，只在这里
执行一次签名或 TC 的密码学校验；验证成功后才加入聚合器、写入状态并调用 `gossip_message`。因此未经
密码学校验的消息不会进入 timeout gossip cache。

节点在 `service.rs` 中注册独立的 SDF timeout notification protocol；`build_timeout_network` 返回
handle 和 worker future，后者在每个 full node 上作为 `sdf-timeout-network` essential task 运行。
只有带 GRANDPA authority key 的节点能够签本地 timeout vote，其他 full node 仍会验证、转发、
聚合 vote 并形成 TC。

worker 启动时先订阅 finality，再将当前 finalized parent、runtime authority set 和 CandidateStore 中的
canonical TC/view 恢复成一个 active round；vote 聚合器和本地 vote 缓存从空状态开始。恢复完成前，
`wait_until_ready` 会让 authoring 与 GRANDPA 保持 fail-closed。运行后，worker 同时处理 actor command、
admitted gossip 消息、finality 通知和周期性重广播。

GRANDPA voter 对 `TimeoutHandle` 的依赖只是一道启动屏障，它不订阅 TC，也不把 TC 当作 GRANDPA
prevote/precommit。反方向上，GRANDPA voter 通过 `SharedVoterReady` 向 `SdfWorker` 提供当前可用的
`set_id`，`ViewWorker` 取得该 `set_id` 后才会请求 timeout vote。

## 2. 从 view 超时到形成 TC

```mermaid
flowchart TD
    A["当前 view 到达 deadline"] --> B{"finalized parent 下<br/>仍然没有 candidate?"}
    B -- "否" --> WAIT["冻结当前 view<br/>等待 finality / block import / 更高 TC"]
    B -- "是" --> READY{"非 major sync，且<br/>GRANDPA voter set ready?"}
    READY -- "否" --> RETRY["暂不投票，稍后重试"]
    READY -- "是" --> REQ["ViewWorker 发送 RequestTimeout<br/>(parent, view, set_id)"]

    REQ --> LOCK["TimeoutNetworkWorker 获取<br/>CandidateStore import_lock"]
    LOCK --> CHECK{"一次 snapshot 并重新检查<br/>parent / view / set / candidate"}
    CHECK -- "状态已变化" --> DROP["拒绝本次请求<br/>等待下一次调度"]
    CHECK -- "仍可超时" --> SIGN{"存在本地 GRANDPA<br/>authority key?"}
    SIGN -- "否" --> NOSIGN["本节点不签名<br/>仍可接收并聚合远端票"]
    SIGN -- "是" --> SAVEV["签名并由 worker 自校验"]
    SAVEV --> LOCAL["finality 复查后加入<br/>内存聚合器并 gossip vote"]

    NETV["收到远端 vote"] --> ADMITV["Validator admission<br/>size / decode / relevance"]
    ADMITV --> VERIFYV["Worker 复查 context<br/>验证 authority 与签名"]
    VERIFYV -- "无效" --> BADV["丢弃并降低 peer reputation"]
    VERIFYV -- "有效" --> GOSSIPV["按 authority 去重并 gossip"]
    GOSSIPV --> AGG["累计 GRANDPA 权重"]
    LOCAL --> AGG
    AGG --> Q{"达到 VoterSet::threshold<br/>严格大于总权重的 2/3?"}
    Q -- "否" --> REPLAY["等待更多 vote<br/>当前进程周期性重广播本地 vote"]
    Q -- "是" --> BUILD["由已验证签名组装<br/>VerifiedCertificate TC(v)"]

    NETTC["收到远端 TC"] --> ADMITTC["Validator admission<br/>size / decode / relevance"]
    ADMITTC --> VERIFYTC["Worker 验证签名、唯一性<br/>顺序和带权阈值"]
    VERIFYTC -- "无效" --> BADTC["丢弃并降低 peer reputation"]
    VERIFYTC -- "有效" --> APPLY["apply_verified_certificate"]
    BUILD --> APPLY

    APPLY --> LOCK2["获取同一 import_lock<br/>复查 live context、finality<br/>和 canonical snapshot"]
    LOCK2 --> PERSIST["PreparedTcUpdate.persist<br/>只写 CandidateStore"]
    PERSIST --> RECHECK{"写入后 finalized parent<br/>仍然相同?"}
    RECHECK -- "否" --> CLEAN["清理旧 parent 记录<br/>拒绝本次应用"]
    RECHECK -- "是" --> COMMIT["提交 CandidateStore 与 active round<br/>view = v + 1，清理旧 preferred<br/>重置内存 vote / 聚合器"]
    COMMIT --> PUB["更新 Validator context<br/>通知订阅者并 gossip TC"]
    PUB --> READ["ViewWorker 被唤醒<br/>从 CandidateStore 调用 tc_round"]
    READ --> NEXT["新 view 的 leader<br/>携带 TC 构造 proposal"]
```

关键约束如下：

- deadline 只触发 timeout vote；节点不会仅凭本地计时器执行 `view + 1`。
- `TC(v)` 必须由当前 finalized parent 对应的 GRANDPA authority set 提供严格 `>2/3` 的带权签名，
  才能认证 `view v + 1`。收到同一 parent/set 的更高 TC 时，本地也可以一次跨越多个 view。
- 签 vote、应用 TC 和 candidate import 共用 `CandidateStore.import_lock`，避免在“确认没有
  candidate”与状态提交之间出现本地并发穿插。
- `CandidateStore` 是 view/TC 的唯一持久化真源。TC 先通过 `PreparedTcUpdate` 写入 CandidateStore，
  再提交内存、通知 scheduler 和广播。
- 本地 vote 和远端散票都只存在于内存。节点重启后不会恢复未成证的 vote，需要由 scheduler 在
  deadline 再次请求本地签名并重新收集 quorum；这不影响 canonical TC/view 的恢复。
- Validator 只负责廉价 admission；worker 是唯一的密码学校验边界。远端 Vote/TC 只有验证成功后
  才会被聚合或重新 gossip。
- finality 前进后，worker 会为新的 finalized parent 重建 active round。当前 parent 的最高 TC 从
  CandidateStore 恢复；本地 vote 和聚合器从空状态开始，新 peer 连接和周期定时器只重广播当前
  进程已经收集的状态。

## 3. 代码入口

| 职责 | 代码入口 |
| --- | --- |
| actor handle、active round、vote 聚合和 worker 事件循环 | [`timeout_network`](../src/timeout_network.rs) |
| notification protocol 名称与网络配置 | [`protocol.rs`](../src/timeout_network/protocol.rs) |
| gossip admission、消息保留与 peer reputation | [`gossip.rs`](../src/timeout_network/gossip.rs) |
| Timeout statement、vote、TC、签名和带权阈值验证 | [`timeout.rs`](../src/timeout.rs) |
| deadline、timeout 请求、TC 唤醒和 `tc_round` 读取 | [`view_worker.rs`](../src/view_worker.rs) |
| leader、proposal 与 GRANDPA voter-set ready 检查 | [`worker.rs`](../src/worker.rs) |
| canonical tc view、TC、preferred candidate、prepared update 和 import lock | [`candidate_store.rs`](../src/candidate_store.rs) |
| GRANDPA 的 deterministic candidate 选择 | [`select_chain.rs`](../src/select_chain.rs) |
| 节点网络协议注册、essential task 和 ready barrier 接线 | [`solochain service.rs`](../../../../../templates/solochain/node/src/service.rs) |

Timeout 网络复用 GRANDPA authority 身份、权重和 ed25519 key，但使用独立的 SDF notification
protocol，不属于 GRANDPA round 的 prevote/precommit 消息流。
