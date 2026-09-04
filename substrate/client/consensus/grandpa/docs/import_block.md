# `GrandpaBlockImport::import_block` 完整流程

本文梳理 [`GrandpaBlockImport::import_block`](../src/import.rs) 的完整处理流程。

`GrandpaBlockImport` 并不负责执行区块，它包裹底层 Client 的 `BlockImport`，主要增加以下 GRANDPA 语义：

- 从 header digest 中发现 standard/forced authority set change；
- 让内存中的 `AuthoritySet` 与随区块写入的 auxiliary DB 数据保持一致；
- 防止底层 Client 在 GRANDPA 验证 justification 之前直接最终确定区块；
- 在需要时验证 justification，并通过 `environment::finalize_block` 提交最终性；
- 向 voter 发送 `Pause` 或 `ChangeAuthorities`；
- 通过 `ImportedAux` 通知同步层请求或清除 justification。

## 1. 入口分流

```mermaid
flowchart TD
    A["收到 BlockImportParams"] --> B["计算 post_hash 和 number"]
    B --> C{"Client 中已有该 hash?"}
    C -- "InChain" --> C1["移除 justifications"]
    C1 --> C2["直接调用 inner.import_block"]
    C -- "查询失败" --> CE["返回 ClientImport 错误"]
    C -- "Unknown" --> D{"block.with_state()?"}
    D -- "是" --> S["进入 import_state"]
    D -- "否" --> E{"number <= finalized_number?"}
    E -- "是" --> O["进入旧区块导入路径"]
    E -- "否" --> N["进入普通区块导入路径"]
```

分流顺序很重要：

1. 已存在区块最先返回，避免重复添加 authority change；
2. 携带完整 state 的区块使用可信 state 重建 GRANDPA authority set；
3. 高度不超过本地 finalized height 的未知区块走历史补齐路径；
4. 其他区块才执行完整的 authority change 和 justification 流程。

### 已存在区块

如果 `status(hash) == InChain`，代码会先移除 `block.justifications`，再交给 `inner.import_block`。这样可以避免重新导入已有 change block 时再次处理 authority change 或 justification。

`status` 查询出错则包装为 `ConsensusError::ClientImport` 返回。

## 2. 携带完整 state 的区块

`block.with_state()` 进入 `import_state`。这通常用于已经由同步模块验证 finality proof 的 state sync/warp sync 结果。

```mermaid
flowchart TD
    A["import_state(block)"] --> B["block.finalized = true"]
    B --> C["inner.import_block"]
    C --> D{"结果是 Imported?"}
    D -- "否" --> E["原样返回其他结果或错误"]
    D -- "是" --> F["清空 authority_set_hard_forks"]
    F --> G["从导入后的 Runtime state 读取<br/>grandpa_authorities"]
    G --> H["读取 current_set_id<br/>Runtime API 或兼容旧 storage"]
    H --> I["创建全新 AuthoritySet<br/>pending tree 为空"]
    I --> J["替换内存 AuthoritySet"]
    J --> K["写入 authority set auxiliary DB"]
    K --> L["发送 ChangeAuthorities 给 voter"]
    L --> M["返回 Imported"]
```

这条路径信任同步模块已经验证过状态和最终性，因此不会逐个重放中间区块的 GRANDPA digest。导入成功后，以该 state 中的 authority list 和 `set_id` 作为新的唯一真值，并让 voter 在该 finalized block 上重建。

对于旧 Runtime，`current_set_id` 会兼容读取 `GrandpaFinality/CurrentSetId` 或 `Grandpa/CurrentSetId` storage；新 Runtime 直接调用 `GrandpaApi::current_set_id`。

## 3. 高度不超过 finalized height 的旧区块

该路径处理“区块 hash 尚不在本地 DB，但其高度已经不高于本地 finalized height”的情况。它不会执行普通 pending-change tree 流程，而是补齐历史 authority-change 索引和 justification 数据。

```mermaid
flowchart TD
    A["number <= client.info().finalized_number"] --> B{"header 含 authority change?"}
    B -- "否" --> I["inner.import_block(block)"]
    B -- "是" --> C{"带有 justifications?"}
    C -- "否" --> E["返回错误<br/>旧 change block 必须有 justification"]
    C -- "是" --> D["锁定并备份 AuthoritySet"]
    D --> F["authority_set_changes.insert(number)"]
    F --> G["把更新写入 block.auxiliary"]
    G --> I
    I --> J{"结果是 Imported?"}
    J -- "是" --> K["defuse guard<br/>保留内存更新"]
    J -- "否或错误" --> L["Drop/revert guard<br/>恢复旧 AuthoritySet"]
    K --> R["返回 inner 结果"]
    L --> R
```

这里检查“是否带有 justification”时只判断 `block.justifications.is_some()`；该分支自身不调用 GRANDPA 的 `import_justification`，而是保留参数中的 justification 交给底层导入。

如果 header 含有 authority change，则将该高度写入 `AuthoritySetChanges` 历史索引。内存修改带有旧值快照：只有底层结果为 `ImportResult::Imported` 才保留，否则自动恢复。

## 4. 普通路径：预处理 authority change

对于 `number > finalized_number` 的普通区块，首先计算：

```rust
let initial_sync = block.origin == BlockOrigin::NetworkInitialSync;
let pending_changes = self.make_authorities_changes(&mut block, hash, initial_sync)?;
```

`initial_sync` 主要用于降低同步期间的日志级别，并传递给 forced-change/finalization 逻辑。

### 4.1 发现和登记 change

```mermaid
flowchart TD
    A["make_authorities_changes"] --> W{"origin == WarpSync?"}
    W -- "是" --> W1["跳过逐块 authority tracking<br/>返回 AppliedChanges::None"]
    W -- "否" --> B["锁定 AuthoritySet 并保存旧快照"]
    B --> C["check_new_change(header, hash)"]
    C --> C1{"按优先级发现 change"}
    C1 -- "1" --> H["配置的 hard fork change"]
    C1 -- "2" --> F["ForcedChange digest<br/>DelayKind::Best"]
    C1 -- "3" --> S["ScheduledChange digest<br/>DelayKind::Finalized"]
    C1 -- "无" --> N["没有新 change"]
    H --> P["add_pending_change"]
    F --> P
    S --> P
    F --> PA["设置 do_pause = true"]
    P --> AF["检查当前 block 是否使 forced change 生效"]
    N --> AF
    AF --> Q{"forced change 生效?"}
    Q -- "是" --> FC["替换为新 AuthoritySet<br/>AppliedChanges::Forced"]
    Q -- "否" --> AS["检查是否到达 standard change<br/>effective block"]
    AS --> AR{"是否命中 standard change?"}
    AR -- "可按顺序应用" --> ST["AppliedChanges::Standard true"]
    AR -- "有依赖 change 未处理" --> SD["AppliedChanges::Standard false"]
    AR -- "未命中" --> NN["AppliedChanges::None"]
    FC --> AUX["若 AuthoritySet 状态发生修改<br/>把更新追加到 block.auxiliary"]
    ST --> AUX
    SD --> AUX
    NN --> AUX
```

`check_new_change` 的发现优先级是：

1. 配置中按 block hash 指定的 authority-set hard fork；
2. header 中的 `ConsensusLog::ForcedChange`；
3. header 中的 `ConsensusLog::ScheduledChange`。

change 的有效高度统一为：

```text
effective_number = signal_block_number + delay
```

区别在于：

- standard change 的 delay 按 finalized chain 深度计算；
- forced change 的 delay 按 best chain 深度计算，并携带 `median_last_finalized`。

祖先查询会临时加入当前尚未落盘的 `(hash, parent_hash)`，因此 fork tree 可以在导入前正确判断当前区块与已有 change 的分支关系。

如果 change 无效、发生重复/冲突、forced change 依赖的 standard change 尚未满足，或者祖先查询失败，`make_authorities_changes` 会在调用 `inner.import_block` 之前返回错误。其内部 guard 会在退出时恢复旧的内存 authority state。

### 4.2 `AppliedChanges` 的含义

| 结果 | 含义 | 需要 justification | 导入成功后的动作 |
| --- | --- | --- | --- |
| `None` | 当前区块没有使 change 到达生效边界 | 否，只有周期性 justification 才处理 | 无 authority 命令 |
| `Standard(true)` | 当前区块是可按顺序处理的 standard change effective block | 是 | justification 最终确定区块后才真正切换 set |
| `Standard(false)` | 当前区块命中 standard change，但前面还有依赖 change | 是 | 丢弃随块 justification，交给同步层按顺序重新请求 |
| `Forced(new_set)` | forced change 在当前 best-chain 高度生效 | 否 | 立即发送 `ChangeAuthorities`，清除旧 justification 请求 |

standard change 在这个阶段仍只是 pending 状态。真正调用 `apply_standard_changes` 并切换 authority set，发生在 justification 被验证并提交 finality 时。

forced change 则由 best-chain 深度触发；新 voter 的 canon 起点使用：

```text
min(local_best_finalized_number, median_last_finalized)
```

## 5. 底层区块导入与失败回滚

在调用底层 Client 之前，普通路径会把 justification 从参数中取出：

```rust
let mut justifications = block.justifications.take();
let import_result = (&*self.inner).import_block(block).await;
```

这样底层导入只负责区块和 auxiliary 数据，不会绕过 GRANDPA 校验直接根据 justification 最终确定区块。

```mermaid
sequenceDiagram
    participant G as GrandpaBlockImport
    participant A as Shared AuthoritySet
    participant C as inner BlockImport
    participant V as GRANDPA voter

    G->>A: make_authorities_changes
    A-->>G: PendingSetChanges + old snapshot
    Note over G: 从 block 中取出 justifications
    G->>C: import_block(block)
    alt ImportResult::Imported(aux)
        C-->>G: ImportedAux
        G->>A: defuse，保留内存更新
        opt 新发现 forced change
            G->>V: Pause
        end
        opt forced change 已生效
            G->>V: ChangeAuthorities
        end
    else 其他 ImportResult
        C-->>G: AlreadyInChain / KnownBad / UnknownParent / MissingState
        G->>A: revert，恢复旧快照
        G-->>G: 原样返回结果
    else 导入错误
        C-->>G: Error
        G->>A: revert，恢复旧快照
        G-->>G: 返回 ClientImport error
    end
```

如果 authority set 或 pending tree 在预处理阶段发生修改，对应 auxiliary 写操作会追加到 `block.auxiliary`，随区块一起提交。`PendingSetChanges` 保留旧的内存快照：

- `Imported`：调用 `defuse()`，不再回滚；
- 其他结果或错误：显式 `revert()`，对象析构时恢复旧 `AuthoritySet`；
- panic/提前返回：`Drop` 同样负责恢复。

这保证内存 authority state 不会因为失败的区块导入而领先于数据库。

### forced change 的命令顺序

如果当前区块新登记了 forced change，成功导入后先发送：

```text
VoterCommand::Pause
```

当 forced change 到达 effective height 并实际生效时，再发送：

```text
VoterCommand::ChangeAuthorities(new_set)
```

`Pause` 必须位于 `ChangeAuthorities` 之前，避免旧 voter 在 forced-change 恢复过程中继续投票。

## 6. Justification 处理与最终确定

底层区块成功导入后，才处理之前取出的 justification。

```mermaid
flowchart TD
    A["inner 返回 ImportedAux"] --> B["defuse PendingSetChanges"]
    B --> C["发送必要的 Pause / ChangeAuthorities"]
    C --> D{"AppliedChanges 是 Standard false?"}
    D -- "是" --> D1["丢弃随块 justifications<br/>保证 change 按顺序处理"]
    D -- "否" --> E["提取 GRANDPA_ENGINE_ID justification"]
    D1 --> E
    E --> F{"找到 GRANDPA justification?"}
    F -- "否" --> G{"standard change 需要 justification?"}
    G -- "是" --> G1["ImportedAux.needs_justification = true"]
    G -- "否" --> R["返回 Imported"]
    F -- "是" --> H{"should_process_justification?"}
    H -- "否" --> H1["忽略非必要 justification"]
    H1 --> R
    H -- "是" --> I["decode_and_verify_finalizes"]
    I --> J{"校验成功?"}
    J -- "否且必需" --> J1["bad_justification = true<br/>needs_justification = true"]
    J -- "否且非必需" --> R
    J -- "是" --> K["environment::finalize_block"]
    K --> L{"finality 触发 authority change?"}
    L -- "是" --> L1["发送 ChangeAuthorities 给 voter"]
    L -- "否" --> R
    L1 --> R
    J1 --> R
```

### 6.1 是否需要处理 justification

`environment::should_process_justification` 的规则是：

- 如果区块命中 standard authority change，必须处理；
- 普通区块只在跨过 `justification_import_period` 周期边界时处理；
- 其他随块 justification 会被忽略，以避免同步过程中对每个区块执行昂贵验证。

`Standard(false)` 是特殊情况：即使区块携带 justification，也会主动丢弃。原因是它依赖更早的 standard change；同步层必须先获得并应用前面的 justification，之后再按顺序处理当前 change。

### 6.2 justification 校验

`import_justification` 使用以下上下文验证：

```text
目标区块        = (hash, number)
authority set   = current_authorities
set id          = authority_set.set_id()
```

`GrandpaJustification::decode_and_verify_finalizes` 会解码 justification，并验证其中的 commit、签名、投票权重和 ancestry 是否足以最终确定目标区块。

校验成功后调用：

```rust
environment::finalize_block(
    client,
    authority_set,
    None,
    hash,
    number,
    justification,
    initial_sync,
    justification_sender,
    telemetry,
)
```

该函数通过 Client 写入 finality，并在 standard change 生效时更新 authority set。此时返回的 `VoterCommand::ChangeAuthorities` 会被转发给 voter。

### 6.3 `ImportedAux` 如何影响同步层

| 字段 | 设置场景 | 同步层动作 |
| --- | --- | --- |
| `needs_justification = true` | standard change 没有 justification，或必需 justification 无效 | 请求当前区块的 justification |
| `bad_justification = true` | 必需 justification 校验失败 | 记录收到坏 justification，同时重新请求 |
| `clear_justification_requests = true` | forced change 已生效 | 清空旧 authority set 下积累的 justification 请求 |

`ImportResult::handle_justification` 会根据这些字段调用 justification sync link。普通、非必需 justification 校验失败不会阻止区块已经完成的导入，也不会设置重新请求标志。

## 7. 普通导入路径总结

```mermaid
flowchart LR
    A["检查 Header digest 和 pending changes"] --> B["必要时更新 pending / forced AuthoritySet"]
    B --> C["状态有修改时将 AuthoritySet auxiliary<br/>附加到 block"]
    C --> D["取出 justification"]
    D --> E["inner.import_block"]
    E --> F{"Imported?"}
    F -- "否" --> G["回滚内存 AuthoritySet"]
    F -- "是" --> H["保留 AuthoritySet 更新"]
    H --> I["处理 forced-change 命令"]
    I --> J["按需验证 GRANDPA justification"]
    J --> K["Client apply_finality"]
    K --> L["必要时切换 authority set<br/>并重建 voter"]
```

最重要的时序约束可以概括为：

1. **先登记 change，再导入区块**：确保 change 状态与区块 auxiliary 数据一起落盘；
2. **先取出 justification，再调用 inner**：确保只有 GRANDPA 校验通过后才能 finalization；
3. **区块导入失败就回滚 authority state**：保持内存与数据库一致；
4. **standard change 依赖 finality，forced change 依赖 best-chain depth**；
5. **多个 standard change 必须按顺序获得 justification 并生效**；
6. **voter 命令只在区块成功导入后发送**。

## 8. 关键代码入口

| 职责 | 入口 |
| --- | --- |
| `BlockImport::import_block` 主流程 | [`src/import.rs`](../src/import.rs) 中的 `impl BlockImport for GrandpaBlockImport` |
| authority digest 解析 | `find_scheduled_change`、`find_forced_change` |
| change 发现优先级 | `GrandpaBlockImport::check_new_change` |
| pending change、forced change 和回滚准备 | `GrandpaBlockImport::make_authorities_changes` |
| state import 后重建 authority set | `GrandpaBlockImport::import_state` |
| justification 解码、验证和 finalization | `GrandpaBlockImport::import_justification` |
| standard/forced change tree | [`src/authorities.rs`](../src/authorities.rs) |
| 最终确定和实际应用 standard change | [`src/environment.rs`](../src/environment.rs) 中的 `finalize_block` |
| authority set auxiliary 持久化 | [`src/aux_schema.rs`](../src/aux_schema.rs) |
