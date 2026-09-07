# BABE 客户端共识处理流程

本文把 `sc-consensus-babe` 拆成六个相对独立的流程。建议先看总览，再按“本地出块”和“网络区块”两条路径分别阅读；两条路径最后都会进入公共导入流程。

BABE 的职责是基于 slot 产生区块、验证 BABE 区块并选择最佳链。它允许未最终确定区域存在临时分叉，但不负责最终性；最终性通常由 GRANDPA 等 finality gadget 提供。

## 1. 组件总览

```mermaid
flowchart LR
    C["Runtime BabeApi<br/>BabeConfiguration"] --> L["BabeLink<br/>共享 config 和 EpochChanges"]
    L --> A["BabeSlotWorker<br/>本地出块"]
    L --> V["BabeVerifier<br/>网络区块验证"]

    N["网络区块"] --> V
    A --> I["BabeBlockImport<br/>公共导入逻辑"]
    V --> I
    I --> D["Client DB + Aux DB"]

    D --> S["SelectChain<br/>当前最佳链"]
    S -. "下一次出块的父区块" .-> A

    G["GRANDPA 等<br/>finality gadget"] --> F["清理已最终区块和 stale forks<br/>对应的 BABE 辅助数据"]
    F --> D
```

初始化时主要完成三件事：

1. 调用方通过 Runtime `BabeApi` 取得 slot 时长、epoch 长度、authorities、随机数、参数 `c` 和允许的 slot 类型。
2. `block_import` 从 Aux DB 恢复 `EpochChanges`，创建 `BabeBlockImport` 和共享的 `BabeLink`。
3. `start_babe` 创建本地出块 worker；`import_queue` 创建网络区块 verifier。

一个重要区别是：本地产生的区块不会再经过 `BabeVerifier`，而是直接进入 `BabeBlockImport`；网络区块会先验证 header，再进入同一个导入器。

## 2. 本地出块流程

```mermaid
flowchart TD
    S["到达新的 slot 边界"] --> M{"节点正在 major sync?"}
    M -- 是 --> X["本 slot 不出块"]
    M -- 否 --> B["SelectChain.best_chain<br/>选择最佳父区块"]
    B --> E["根据 parent + slot<br/>查询该分支的 epoch"]
    E --> C{"本地成功 claim slot?"}
    C -- 否 --> X
    C -- 是 --> P["Environment.init(parent)<br/>创建 Proposer"]
    P --> Q["生成 inherents 和 BABE PreDigest<br/>执行 Runtime 并打包交易"]
    Q --> T{"在 proposal deadline 前完成?"}
    T -- 否 --> X
    T -- 是 --> K["BABE authority key<br/>签名未密封 header hash"]
    K --> I["附加 BABE Seal<br/>进入 BabeBlockImport"]
```

slot 定时循环实际由通用的 `sc-consensus-slots` 提供。它按 Unix 时间对齐到下一个 slot，major sync 时跳过出块，并保证同一个 slot 不会被 worker 重复处理。

成功 claim 后，`Proposer` 负责执行 inherent extrinsics、挑选交易并构造区块；`BabeSlotWorker` 负责 BABE PreDigest、签名和 Seal。节点离线、backoff 策略生效或超出 proposal deadline 时，本 slot 都会放弃出块。

## 3. Slot claim 流程

```mermaid
flowchart TD
    S["当前 slot + 当前 epoch<br/>本地 BABE keys"] --> P["尝试 Primary claim<br/>为本地 key 生成 VRF"]
    P --> T{"VRF score 小于<br/>authority threshold?"}
    T -- 是 --> PR["Primary PreDigest<br/>added_weight = 1"]
    T -- 否 --> A{"epoch 允许 Secondary?"}
    A -- 否 --> N["未获得出块资格"]
    A -- 是 --> D["randomness + slot<br/>确定 Secondary author"]
    D --> O{"本地是该 author<br/>且持有对应 key?"}
    O -- 否 --> N
    O -- 是 --> SR["SecondaryPlain 或 SecondaryVRF PreDigest<br/>added_weight = 0"]
```

Primary 是概率性的：threshold 由 BABE 参数 `c` 和 authority 相对权重计算，因此同一 slot 可能有多个 authority 同时获得 Primary 资格，也可能无人获得资格。

Secondary 是 Primary 未命中后的后备机制。它通过 epoch randomness 和 slot 确定一个 authority；具体生成 `SecondaryPlain` 还是 `SecondaryVRF`，由 epoch 的 `allowed_slots` 决定。

这里的 `added_weight` 用于后面的 BABE fork choice：Primary 增加链权重，Secondary 只延长链、不增加权重。

## 4. 网络区块验证流程

```mermaid
flowchart TD
    N["网络区块进入 BasicQueue"] --> S{"属于特殊同步导入?"}
    S -- 是 --> I["跳过重复的 BABE header 验证<br/>进入 BabeBlockImport"]
    S -- 否 --> H["提取唯一 PreDigest<br/>取出最后一个 BABE Seal"]
    H --> E["根据 parent + height + slot<br/>查询该分支的 epoch"]
    E --> F{"slot 超过本地当前 slot + 1?"}
    F -- 是 --> R["返回 TooFarInFuture"]
    F -- 否 --> V["按 PreDigest 类型<br/>校验 author、签名和 VRF"]
    V --> O{"验证通过?"}
    O -- 否 --> R2["拒绝区块"]
    O -- 是 --> P["保存 epoch descriptor<br/>Seal 移入 post_digests"]
    P --> I
```

不同 PreDigest 的验证内容如下：

| 类型 | 主要检查 |
| --- | --- |
| `Primary` | authority index、Seal 签名、VRF proof、VRF score 小于 threshold |
| `SecondaryPlain` | 该模式已启用、确定性选择出的 author、Seal 签名 |
| `SecondaryVRF` | 该模式已启用、确定性选择出的 author、Seal 签名、VRF proof |

BABE Seal 必须是 header 的最后一个 digest，因为签名对象是移除 Seal 后的 header hash。验证通过后，verifier 会把 Seal 暂时放入 `post_digests`，并附加 `BabeIntermediate`，让导入阶段复用已经查询出的 epoch descriptor。

图中的“特殊同步导入”包括 Warp Sync、携带完整 state 的导入，以及位于 `block_gap` 内、已由同步机制保证的区块。

## 5. 公共区块导入流程

```mermaid
flowchart TD
    I["BabeBlockImport.import_block"] --> H["Runtime check_inherents<br/>检查 timestamp、slot 等"]
    H --> HV{"inherents 有效?"}
    HV -- 否 --> R["拒绝区块"]
    HV -- 是 --> E["检查 equivocation<br/>发现双签则旁路提交举报"]
    E --> S{"child slot 严格大于 parent slot?"}
    S -- 否 --> R
    S -- 是 --> D{"epoch/config digest<br/>出现时机正确?"}
    D -- 否 --> R
    D -- 是 --> U["必要时更新 fork-aware EpochChanges<br/>计算并保存 total_weight"]
    U --> F{"比当前 best chain 更优?"}
    F -- 是 --> B["fork_choice = true"]
    F -- 否 --> K["fork_choice = false<br/>作为非最佳分叉保存"]
    B --> C["inner BlockImport<br/>执行并写入 Client DB"]
    K --> C
    C --> O{"导入成功?"}
    O -- 否 --> RB["回滚本次内存中的 epoch 变化"]
    O -- 是 --> OK["发布区块导入通知"]
```

这一阶段包含三类规则：

- **Runtime 一致性**：区块提供 body 且没有跳过 execution checks 时，用 header PreDigest 的 slot 调用 Runtime `check_inherents`，验证 timestamp、slot 等 inherent extrinsics。
- **BABE 状态转换**：子区块 slot 必须严格递增；每条分支进入新 epoch 的第一个区块必须声明 `NextEpochData`，非 epoch 边界不能提前声明 epoch/config change。
- **分叉选择**：`total_weight = parent_weight + added_weight`。权重更大的链获胜；权重相同则高度更大的链获胜。

equivocation 是同一个 authority 在同一个 slot 签署两个不同 header。节点发现后会生成 `EquivocationProof` 和 key ownership proof，通过 Runtime API 提交 unsigned report。举报失败只记录 warning，不会单独拒绝该区块；初始同步期间也不会提交历史双签举报。

Warp Sync、完整 state import、`block_gap` 和已存在区块有专门的快捷路径。例如完整 state import 会先导入状态，再通过 Runtime 的 `current_epoch` 和 `next_epoch` 重建本地 epoch tree。

## 6. Epoch 分支状态与最终性

```mermaid
flowchart TD
    P["最后已最终确定区块"] --> A["未最终分支 A<br/>EpochChanges A"]
    P --> B["未最终分支 B<br/>EpochChanges B"]

    A --> NA["在分支 A 上收到新区块<br/>查询 A 对应的 epoch"]
    B --> NB["在分支 B 上收到新区块<br/>查询 B 对应的 epoch"]

    G["GRANDPA 最终确定分支 A"] --> W["分支 A 成为不可逆祖先"]
    W --> C["清理旧 block weights<br/>和 stale fork 辅助数据"]
    W --> E["后续 epoch transition 时<br/>剪枝 EpochChanges tree"]
```

`EpochChanges` 不是一条简单的线，而是一棵与区块分叉对应的树。因此，在最终性到来以前，分支 A 和分支 B 可以暂时拥有各自的 epoch 演进状态；验证区块时必须结合其 parent 查询正确分支上的 epoch。

BABE 本身不会投票决定最终分支。GRANDPA 等组件产生 finality notification 后，BABE 才据此清理已经无用的 block weight 和 epoch 分支数据。

## 关键代码入口

| 职责 | 代码入口 |
| --- | --- |
| 配置、组件装配、worker、verifier、block import | [`src/lib.rs`](../src/lib.rs) |
| Primary/Secondary slot claim 和 VRF threshold | [`src/authorship.rs`](../src/authorship.rs) |
| BABE header、Seal、VRF 验证 | [`src/verification.rs`](../src/verification.rs) |
| epoch changes 与 block weight 持久化 | [`src/aux_schema.rs`](../src/aux_schema.rs) |
| 通用 slot 定时与最佳链选择 | [`sc-consensus-slots/src/slots.rs`](../../slots/src/slots.rs) |
| 通用 proposer 调用和 slot deadline | [`sc-consensus-slots/src/lib.rs`](../../slots/src/lib.rs) |
| `PreDigest::added_weight` 等 BABE 基础类型 | [`sp-consensus-babe/src/digests.rs`](../../../../primitives/consensus/babe/src/digests.rs) |
