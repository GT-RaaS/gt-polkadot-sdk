# SimpleSlotWorker

`SimpleSlotWorker::on_slot` 负责组织一次出块尝试，BABE 通过 `BabeSlotWorker` 提供 epoch 查询、slot claim、PreDigest、Seal 和 block import 等具体实现。

# BabeBlockImport

`BabeBlockImport` 是 BABE 的共识导入包装器。网络区块经 `BabeVerifier` 验证后进入它，本地生产的区块则直接进入它；两条路径最终执行同一套 epoch、权重和 fork choice 规则。

实现位置：[`client/consensus/babe/src/lib.rs`](client/consensus/babe/src/lib.rs)。

## BlockImportParams

进入 `BabeBlockImport::import_block` 时，普通 BABE 区块通常已经具有：

- 未包含 Seal 的 `header`，Seal 放在 `post_digests` 中。
- `body`，本地区块还会携带已经计算出的 storage changes。
- `origin`，用于区分 Own、Network、NetworkInitialSync、WarpSync 等来源。
- `BabeIntermediate { epoch_descriptor }`，指出该区块所在分支应使用的 epoch。
- 可选的 `state_action`、justifications 和 auxiliary DB 写入操作。

网络区块的这些数据主要由 `BabeVerifier` 整理；本地区块由 `BabeSlotWorker::block_import_params` 构造。

## import_block 核心流程

```mermaid
flowchart TD
    A["接收 BlockImportParams"] --> B["检查 inherents<br/>检查并举报 equivocation"]
    B --> C{"特殊导入路径?"}
    C -- "已存在或 block gap" --> C1["跳过 BABE epoch 处理<br/>fork_choice = false"]
    C -- "携带完整 state" --> C2["导入 state<br/>从 Runtime 重建 epoch tree"]
    C -- "Warp Sync" --> C1
    C -- "普通区块" --> D["读取 PreDigest、slot 和 parent"]
    D --> E{"child slot > parent slot?"}
    E -- 否 --> R["拒绝区块"]
    E -- 是 --> F["读取 epoch descriptor<br/>和 parent weight"]
    F --> G{"epoch/config digest<br/>出现时机正确?"}
    G -- 否 --> R
    G -- 是 --> H["必要时更新 fork-aware<br/>EpochChanges tree"]
    H --> I["计算并保存 total_weight"]
    I --> J["与当前 best chain 比较<br/>设置 fork_choice"]
    J --> K["inner.import_block"]
    C1 --> K
    C2 --> S2{"state import 成功?"}
    S2 -- 是 --> OK
    S2 -- 否 --> R
    K --> L{"导入成功?"}
    L -- 是 --> OK["完成导入"]
    L -- 否 --> RB["若本次修改过 epoch tree<br/>则回滚内存状态"]
```

### 1. 取得基本上下文

函数首先取得：

```text
hash        = block.post_hash()
parent_hash = block.header.parent_hash()
number      = block.header.number()
info        = client.info()
```

`info` 中的 `best_hash`、`best_number` 和 `block_gap` 会用于快捷路径和后续 fork choice。

### 2. 检查 inherents 和 equivocation

首先调用：

```rust
self.check_inherents_and_equivocations(&mut block).await?;
```

inherent 检查使用 header `PreDigest` 中声明的 BABE slot 调用 Runtime `check_inherents`，主要保证 timestamp、slot 等 inherent extrinsics 与 header 一致。校验失败会直接拒绝区块。

equivocation 是同一个 authority 在同一个 slot 签署两个不同 header。发现双签后会生成 `EquivocationProof` 和 key ownership proof，并通过 Runtime API 提交 unsigned report。举报失败只记录 warning，不会单独拒绝区块；`NetworkInitialSync` 期间不提交历史双签举报。

Warp Sync、携带完整 state 的导入和 `block_gap` 中的区块会通过 `should_skip_verification` 跳过这组重复检查。

### 3. 处理特殊导入路径

在进入普通 BABE 逻辑前会处理以下情况：

| 情况 | 处理方式 |
| --- | --- |
| 区块已经存在于本地链 | 移除 `BabeIntermediate`，设置 `fork_choice = false`，交给 inner import |
| 区块位于 `block_gap` | 跳过 epoch 变化处理，设置 `fork_choice = false` |
| `block.with_state()` | 设置 `fork_choice = true`，先导入完整状态并把权重重置为 `0`，再从 Runtime 的 `current_epoch`、`next_epoch` 重建 epoch tree |
| `BlockOrigin::WarpSync` | 跳过普通 epoch 处理，设置 `fork_choice = false` |

### 4. 验证 slot 严格递增

普通区块从 header `PreDigest` 取得当前 `slot`，再从父区块 PreDigest 取得 `parent_slot`：

```text
slot <= parent_slot  =>  SlotMustIncrease，拒绝区块
slot > parent_slot   =>  继续导入
```

因此，同一条父子链上不能出现相同或倒退的 BABE slot。中间跳过若干 slot 是允许的。

### 5. 读取 epoch descriptor 和父链权重

从 `BabeIntermediate` 取出当前分支对应的 `epoch_descriptor`。该 descriptor 不是完整 epoch，而是完整 epoch 在 fork-aware `EpochChanges` tree 中的定位信息。

同时读取父区块累计权重：

```text
父区块是 genesis => parent_weight = 0
其他区块          => 从 Aux DB 读取 parent block weight
```

如果非 genesis 父区块没有对应权重，返回 `ParentBlockNoAssociatedWeight`。

当前区块是否为该分支新 epoch 的第一个区块，通过以下条件判断：

```rust
first_in_epoch = parent_slot < epoch_descriptor.start_slot();
```

### 6. 验证和更新 epoch 变化

每个区块都会扫描：

- `NextEpochData`
- `NextConfigData`

允许的组合如下：

| 是否为 epoch 首区块 | `NextEpochData` | `NextConfigData` | 结果 |
| --- | --- | --- | --- |
| 是 | 有 | 有或无 | 合法，启动 next epoch |
| 是 | 无 | 任意 | 非法：缺少预期的 epoch change |
| 否 | 无 | 无 | 合法，继续当前 epoch |
| 否 | 有 | 任意 | 非法：提前声明 epoch change |
| 否 | 无 | 有 | 非法：config change 不能单独出现 |

存在合法 `NextEpochData` 时：

1. 备份当前内存中的 `EpochChanges`，用于失败回滚。
2. 根据 descriptor 取出当前分支的完整 epoch。
3. 如果链跳过了一个或多个 epoch，使用当前 slot 修正临时 epoch index 和 start slot。
4. 使用 `NextEpochData` 和可选的 `NextConfigData` 计算 next epoch。
5. 根据 finalized head 剪枝旧 epoch 分支，再把 next epoch 导入 fork tree。
6. 将新的 epoch tree 编码为 auxiliary DB 写入操作，随区块一起提交。

### 7. 计算 BABE 链权重

累计权重计算为：

```text
total_weight = parent_weight + pre_digest.added_weight()
```

不同 BABE 区块增加的权重：

| PreDigest | `added_weight` |
| --- | ---: |
| `Primary` | 1 |
| `SecondaryPlain` | 0 |
| `SecondaryVRF` | 0 |

因此 BABE 所说的“最重链”，核心是 Primary 区块数量更多的链，而不是交易数、区块字节数或 authority weight 总和更多的链。

### 8. 设置 fork choice

把新链的 `total_weight` 与当前 best chain 的累计权重比较：

```text
total_weight > best_weight
    => 新区块成为 best

total_weight == best_weight 且 number > best_number
    => 新区块成为 best

其他情况
    => 区块仍然可以保存，但不成为 best
```

对应设置：

```rust
block.fork_choice = Some(ForkChoiceStrategy::Custom(is_best));
```

这就是 BABE 的 fork choice：**优先选择 Primary 累计权重更大的链；权重相同再选择高度更大的链。**

### 9. 调用底层导入并处理失败

完成 BABE 规则计算后调用：

```rust
self.inner.import_block(block).await
```

inner import实际上是 Beefy -> Grandpa。
如果底层导入失败，并且本次曾修改 epoch tree，就把内存中的 `EpochChanges` 恢复为导入前的备份，避免数据库导入失败但内存 epoch 状态已经前进。

最终可以把普通区块主线概括为：

```text
检查 inherents / 双签
    -> 检查 slot 递增
    -> 校验 epoch transition
    -> 更新 epoch fork tree
    -> 计算 Primary 累计权重
    -> 决定是否成为 best chain
    -> 交给底层 BlockImport
    -> 失败时回滚 epoch 内存状态
```
