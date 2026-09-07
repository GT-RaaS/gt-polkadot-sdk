# Manual Seal 架构

本文描述 `sc-consensus-manual-seal` 当前实现的架构、运行流程、扩展点和安全边界。内容以本目录对应 crate 的源代码为准。

## 1. 定位

Manual Seal 是一个由外部命令驱动的区块生产引擎。它把“什么时候创建或终结区块”交给调用者，而不是通过 BABE/Aura 的 slot 调度、PoW 计算或其他共识协议决定。

它主要用于：

- 开发节点和测试环境；
- 需要通过 RPC 精确控制出块、终结或构造分叉的测试；
- 交易进入交易池后立即出块的 instant-seal 模式；
- 为期望 Aura/BABE digest 的 runtime 构造开发用区块；
- 定时出块、外部事件出块等自定义驱动方式。

它不提供：

- 多出块者之间的 leader 选举；
- 默认的区块作者身份或签名验证；
- 抗拜占庭分叉选择；
- 类似 GRANDPA 的投票最终性；
- 面向不可信生产网络的完整共识安全性。

因此，Manual Seal 更准确地说是一个“可编程的出块执行器”，而不是完整的生产级共识协议。crate 的 [README](../README.md) 和 [lib.rs](../src/lib.rs) 也将它限定为测试环境组件。

## 2. 目录和职责

| 文件 | 职责 |
| --- | --- |
| [lib.rs](../src/lib.rs) | 公共 API、导入队列、命令调度器、instant-seal 和延迟终结 |
| [seal_block.rs](../src/seal_block.rs) | 选择父块、创建 inherent、提议区块、构造导入参数并导入区块 |
| [finalize_block.rs](../src/finalize_block.rs) | 调用 client backend 终结指定区块 |
| [rpc.rs](../src/rpc.rs) | `engine_createBlock`、`engine_finalizeBlock` RPC 和命令/响应通道 |
| [error.rs](../src/error.rs) | 内部错误类型以及 JSON-RPC 错误码映射 |
| [consensus.rs](../src/consensus.rs) | `ConsensusDataProvider` 扩展接口 |
| [consensus/aura.rs](../src/consensus/aura.rs) | 生成 Aura pre-runtime digest |
| [consensus/babe.rs](../src/consensus/babe.rs) | 生成 BABE digest、维护 BABE epoch import intermediate |
| [consensus/timestamp.rs](../src/consensus/timestamp.rs) | 为 slot runtime 生成单调递增的模拟时间戳 |

## 3. 总体结构

```mermaid
flowchart LR
    RPC[JSON-RPC] -->|EngineCommand| Commands[commands_stream]
    Timer[定时器/外部事件] -->|EngineCommand| Commands
    Pool[Transaction Pool] -->|import notification| Instant[Instant Seal Adapter]
    Instant -->|EngineCommand| Commands

    Commands --> Runner[run_manual_seal]
    Runner -->|SealNewBlock| Seal[seal_block]
    Runner -->|FinalizeBlock| Finalize[finalize_block]

    Seal --> Select[SelectChain / 指定 parent]
    Seal --> Inherents[Inherent Data Providers]
    Seal --> Proposer[Environment + Proposer]
    Seal --> CDP[ConsensusDataProvider]
    Seal --> Import[BlockImport]

    Finalize --> Backend[Client Finalizer]
    Import --> Backend

    Network[网络区块] --> Queue[Manual Seal Import Queue]
    Queue --> Import
```

架构中有两条相互独立但最终汇合的路径：

1. **本地生产路径**：命令流经过 `run_manual_seal`，调用 `seal_block` 并直接使用传入的 `BlockImport` 导入新区块。
2. **网络导入路径**：网络收到的区块经过 `import_queue()` 创建的 `BasicQueue`，再进入传入的 `BlockImport`。

节点集成时必须让两条路径最终使用兼容的 block import 栈，例如 client、BABE adapter、GRANDPA adapter 或其他自定义导入层。

## 4. 核心命令模型

[rpc.rs](../src/rpc.rs) 定义了统一的 `EngineCommand<Hash>`：

```rust
pub enum EngineCommand<Hash> {
    SealNewBlock {
        create_empty: bool,
        finalize: bool,
        parent_hash: Option<Hash>,
        sender: Sender<CreatedBlock<Hash>>,
    },
    FinalizeBlock {
        hash: Hash,
        sender: Sender<()>,
        justification: Option<EncodedJustification>,
    },
}
```

### 4.1 `SealNewBlock`

- `create_empty`：如果交易池为空，或者提议结果只有 inherent，是否仍允许创建区块。
- `finalize`：把 `BlockImportParams.finalized` 设置为 `true`，在导入时直接终结区块。
- `parent_hash`：显式指定父块；未指定时通过 `SelectChain::best_chain()` 选择父块。
- `sender`：可选 oneshot 响应通道。RPC 使用它等待结果；自动驱动模式通常传 `None`，结果只记录日志。

显式 `parent_hash` 允许调用者在非最佳块上继续构造区块，因此 Manual Seal 可以主动创建分叉。

### 4.2 `FinalizeBlock`

- 直接终结指定 hash；
- 可附带编码后的 justification；
- justification 会被包装成 `(MANUAL_SEAL_ENGINE_ID, encoded_bytes)`，其中 engine ID 为 `manl`；
- 最终调用 `Finalizer::finalize_block(hash, justification, true)`，最后一个参数要求发送终结通知。

这里的终结是 client backend 操作，不包含投票或法定人数判断。它不等价于 GRANDPA 最终性。

## 5. 调度器和运行模式

### 5.1 `run_manual_seal`

`run_manual_seal` 是整个 crate 的核心调度器。它持有可变的 `Environment` 和 `BlockImport`，逐个消费 `commands_stream`：

```text
while command stream 未关闭:
    读取一个命令
    SealNewBlock  -> 等待 seal_block 完成
    FinalizeBlock -> 等待 finalize_block 完成
```

这意味着：

- 同一个 runner 内的命令严格串行执行；
- 一个最长可运行 10 秒的 proposal 会阻塞后续命令；
- 不会在同一个 runner 内并发修改 proposer 环境或 block import；
- 命令失败通常通过 oneshot 返回或记录日志，不会作为 `run_manual_seal` 的返回值向上冒泡；
- 命令流结束时 runner 正常退出；panic 或外层 essential task 策略由节点负责处理。

### 5.2 `run_instant_seal`

`run_instant_seal` 是 `run_manual_seal` 的薄适配层。它将交易池的 `import_notification_stream()` 映射成：

```rust
EngineCommand::SealNewBlock {
    create_empty: true,
    finalize: false,
    parent_hash: None,
    sender: None,
}
```

行为特征：

- 每次交易池导入通知产生一个命令；
- proposal 可以在第一个命令中打包多笔 ready transaction；
- 已排队的后续通知仍会继续触发 proposal；
- 因为 `create_empty = true`，突发导入时后续命令可能产生额外空块；
- 区块不会由 Manual Seal 立即终结。

因此，“一笔交易严格对应一个非空块”并不是该函数提供的保证。

### 5.3 `run_instant_seal_and_finalize`

该模式映射出的命令为：

```rust
EngineCommand::SealNewBlock {
    create_empty: false,
    finalize: true,
    parent_hash: None,
    sender: None,
}
```

它会立即终结成功导入的区块。如果一个 proposal 已经打包多笔交易，剩余通知再次执行时可能遇到空池，并以 `EmptyTransactionPool` 记录错误，而不是创建空块。

### 5.4 `run_delayed_finalize`

`run_delayed_finalize` 独立监听 client 的 `import_notification_stream()`。每收到一个导入通知，就 spawn 一个任务，在固定秒数后调用 `finalize_block`。

该实现：

- 对所有收到的 import notification 生效，并不只区分本地产生的块；
- 每个通知创建一个独立延时任务；
- 不会因后续 fork choice 变化取消旧任务；
- 不生成 justification；
- 必须与 `finalize = false` 的出块模式配合；
- 不能和 `run_instant_seal_and_finalize` 组合使用。

它是测试用的时间延迟终结模拟器，不是投票最终性协议。对应测试当前因 flakiness 被禁用，源代码中关联 issue `polkadot-sdk#3603`。

## 6. 区块生产流水线

`seal_block` 实现了一次完整的本地区块生产，流程如下。

### 6.1 空池预检查

当 `pool.status().ready == 0 && !create_empty` 时立即返回 `EmptyTransactionPool`。

交易池状态在异步 proposal 期间可能变化，所以该检查只是快速失败路径，后面还有一次基于实际 proposal 的检查。

### 6.2 选择父块

- 有 `parent_hash`：通过 `HeaderBackend::header()` 查询该 header，不存在时返回 `BlockNotFound`；
- 无 `parent_hash`：异步调用 `SelectChain::best_chain()`。

### 6.3 创建 inherent data

调用集成方提供的 `CreateInherentDataProviders<B, ()>`：

```text
create_inherent_data_providers(parent.hash(), ())
    -> providers.create_inherent_data()
    -> InherentData
```

Manual Seal 不固定 inherent 的种类。时间戳、slot、parachain validation data 等都由节点集成层提供。

### 6.4 初始化 proposer

调用 `Environment::init(&parent)` 获取 `Proposer`。通常节点会传入 `sc_basic_authorship::ProposerFactory`。

### 6.5 创建共识 digest

如果配置了 `ConsensusDataProvider`，在 proposal 前调用：

```rust
create_digest(&parent, &inherent_data)
```

返回值作为 `ProposeArgs.inherent_digests` 传给 proposer。没有 provider 时使用空 digest。

### 6.6 提议区块

`ProposeArgs` 包含：

- inherent data；
- 共识 digest；
- 固定的 `MAX_PROPOSAL_DURATION = 10s`；
- `ProofRecorder`；
- 注册了 `ProofSizeExt` 的 externalities extensions。

`ProofSizeExt` 是 parachain 场景需要的扩展。当前最大 proposal 时间是 crate 常量，不能通过 `ManualSealParams` 配置。

### 6.7 空块后检查

proposal 完成后，代码比较：

```rust
proposal.block.extrinsics().len() == inherent_data.len()
```

如果相等且 `create_empty == false`，返回 `EmptyTransactionPool`。这一步尝试识别最终区块是否只包含 inherent。

### 6.8 构造 `BlockImportParams`

默认设置为：

| 字段 | 值 |
| --- | --- |
| `origin` | `BlockOrigin::Own` |
| `body` | proposal 的 extrinsics |
| `finalized` | 命令中的 `finalize` |
| `fork_choice` | `LongestChain` |
| `state_action` | 直接应用 proposer 返回的 storage changes |

因为 proposer 已经执行过区块，所以本地导入使用 `StateAction::ApplyChanges`，避免重复执行。

### 6.9 补充 import 数据

如果配置了 `ConsensusDataProvider`，调用：

```rust
append_block_import(parent, params, inherent_data, storage_proof)
```

provider 可以：

- 添加 `post_digests`，例如 seal/signature；
- 插入 import intermediate；
- 使用 proposal 期间记录的 storage proof；
- 调整其他 import 参数。

### 6.10 导入并返回结果

在调用 `BlockImport::import_block()` 前，代码会把 `params.post_digests` 临时追加到 header 副本，以计算导入后真实的 block hash。

只有 `ImportResult::Imported(aux)` 被视为成功。返回的 `CreatedBlock` 包含：

- 最终 header hash；
- `ImportedAux`；
- 未压缩 storage proof 的编码大小。

`AlreadyInChain`、`KnownBad` 等其他 import result 都转换为 `BlockImportError`。

## 7. 网络导入队列

`import_queue()` 使用 `BasicQueue` 和私有的 `ManualSealVerifier`。

Verifier 只进行两项修改：

```rust
block.finalized = false;
block.fork_choice = Some(ForkChoiceStrategy::LongestChain);
```

它不校验：

- 出块者是否有权限；
- header 是否包含 Manual Seal digest；
- header 签名或 seal；
- leader/slot/round；
- equivocation。

源码注释将该 verifier 描述为“instantly finalizes”，但当前实际代码明确设置 `finalized = false`。集成和排障时应以实际行为为准。

`BasicQueue::new` 的 justification importer 参数为 `None`。如果节点需要特定共识或最终性协议的 justification 导入，应自行构造兼容的 import queue，而不是直接依赖这个便捷函数。

## 8. `ConsensusDataProvider` 扩展点

`ConsensusDataProvider<B>` 把 runtime/共识特有的数据与通用出块流程隔离开：

```rust
pub trait ConsensusDataProvider<B: BlockT>: Send + Sync {
    fn create_digest(
        &self,
        parent: &B::Header,
        inherents: &InherentData,
    ) -> Result<Digest, Error>;

    fn append_block_import(
        &self,
        parent: &B::Header,
        params: &mut BlockImportParams<B>,
        inherents: &InherentData,
        proof: StorageProof,
    ) -> Result<(), Error>;
}
```

两阶段设计的原因是：

- pre-runtime digest 必须在执行区块前进入 header；
- seal/signature 依赖 proposal 后的 header hash，只能在 proposal 后追加；
- 某些 block import（例如 BABE）还需要 out-of-band intermediate。

`ManualSealParams` 只接收一个 trait object。需要组合多个 provider 时，集成方应实现一个组合 provider，按确定顺序合并 digest 和 import 修改。

## 9. Aura 兼容层

`AuraConsensusDataProvider` 的目标是让 Manual Seal 生成的区块满足期望 Aura pre-runtime digest 的 runtime。

### 初始化

- `new(client)` 通过 runtime `AuraApi` 查询 slot duration；查询失败会 panic；
- `new_with_slot_duration(duration)` 由调用者直接提供 slot duration。

### 创建 digest

provider 从 timestamp inherent 读取时间戳，计算：

```text
aura_slot = timestamp / slot_duration
```

然后生成 Aura pre-runtime digest。`append_block_import` 不做任何事情，因此该 provider 不添加 Aura 签名，也不实现 Aura authority 轮换或作者资格验证。

它解决的是“开发节点产生的 header 格式与 Aura runtime 兼容”，不是把 Manual Seal 变成 Aura 共识。

## 10. BABE 兼容层

BABE 适配由两个组件组成。

### 10.1 `BabeConsensusDataProvider`

初始化需要：

- client；
- keystore；
- `SharedEpochChanges`；
- 非空的备用 authority 列表。

它从 runtime `BabeApi` 读取 `BabeConfiguration`。

创建 digest 时：

1. 从 inherent data 读取 BABE slot；
2. 查询该 parent/slot 对应的 viable epoch；
3. 尝试通过 keystore 正常 `claim_slot`；
4. claim 成功时生成相应 BABE pre-runtime digest；
5. claim 失败时进入开发环境 fallback：构造 authority index 0 的 secondary plain pre-digest，并可能直接修改本地 epoch authority 数据；
6. 对 signaled epoch 还会添加 `NextEpochData` consensus log。

proposal 后，`append_block_import` 查询或修正 epoch descriptor，并把 `BabeIntermediate` 插入 `BlockImportParams`，供 BABE block import 消费。

该 provider 不追加普通 BABE author seal。其 fallback 还会修改本地 epoch 视图，因此只能按源码注释所述用于 dev node，不应被视为正常 BABE 安全流程。

### 10.2 `BabeVerifier`

该 verifier 用于导入 Manual Seal 生成的 BABE-compatible block。它：

- 强制 `finalized = false`；
- 使用 `LongestChain` fork choice；
- 提取 BABE pre-digest；
- 根据 parent 和 slot 查询 epoch descriptor；
- 插入 `BabeIntermediate`。

它不执行普通 BABE verifier 的完整签名、VRF/secondary assignment 和未来 slot 校验。其职责是补齐 BABE block import 需要的 epoch intermediate，而不是提供生产级 BABE 验证。

## 11. Slot 时间戳模拟器

`SlotTimestampProvider` 为仍然要求 slot/timestamp 一致的 Aura/BABE runtime 提供可控的模拟时间。

### 11.1 初始化和恢复

`new_babe` 和 `new_aura` 分别查询 runtime slot duration，并调用 `with_header` 初始化内部 `AtomicU64`：

- best block 不是 genesis：从 best header 的 pre-digest 取 slot，初始化为下一个 slot 对应的毫秒时间；
- 仍在 genesis：使用当前系统时间。

因此节点重启后会从最佳块恢复，而不是从进程内旧值继续。

### 11.2 生成 inherent

每次 `provide_inherent_data` 调用使用 `fetch_add(slot_duration)`：

- 本次写入的是递增前的时间；
- 内部状态提前移动到下一个 slot；
- 使用 `SeqCst` 保证跨线程原子顺序。

时间会在“创建 inherent”时推进，而不是在区块成功导入时推进。因此 proposal 或 import 失败也会消耗一个模拟 slot。显式在旧 parent 上构造分叉时，时间基准仍来自初始化时的 best header 和后续全局原子计数。

`slot()` 和 `timestamp()` 返回内部当前值，即下一次待使用的模拟时间状态。

## 12. RPC 和响应通道

`ManualSeal<Hash>` 持有一个 `mpsc::Sender<EngineCommand<Hash>>`，并实现 jsonrpsee 生成的 `ManualSealApiServer`。

### 12.1 `engine_createBlock`

参数与 `SealNewBlock` 一致。调用流程为：

1. 创建 oneshot channel；
2. 把带 sender 的命令发送到 mpsc；
3. 等待 runner 返回；
4. 正确展开外层 channel result 和内层业务 result；
5. 返回 `CreatedBlock` 或映射后的 RPC error。

如果 mpsc 是有界通道，RPC 在队列满时会异步等待容量。

### 12.2 `engine_finalizeBlock`

该方法也通过 oneshot 等待 runner。但当前实现只判断 oneshot 是否成功收到消息，然后返回 `true`；收到的内层 `Result<(), Error>` 被丢弃。因此，backend finalization 返回业务错误时，RPC 当前仍可能返回 `true`。这是阅读调用结果时必须注意的现有语义。

### 12.3 无响应方命令

`sender = None` 常用于 instant-seal、定时出块和 delayed-finalize。`send_result` 此时不会回传结果，只会：

- 成功时记录 info 日志；
- 失败时记录 error 日志。

## 13. 错误模型

内部 `Error` 覆盖：

- block import 非 `Imported` 结果；
- 空交易池；
- proposer/consensus 错误；
- inherent 创建错误；
- backend finalization/区块链错误；
- 指定 parent 不存在；
- 字符串错误；
- mpsc/oneshot 关闭；
- boxed 其他错误。

JSON-RPC 错误码：

| 错误 | code |
| --- | ---: |
| server/channel shutting down | 10000 |
| block import failed | 11000 |
| empty transaction pool | 12000 |
| block not found | 13000 |
| consensus error | 14000 |
| inherents error | 15000 |
| blockchain/finalization error | 16000 |
| 未专门分类的错误 | 20000 |

RPC error data 当前固定为 `None`，具体信息位于 message。

## 14. 状态、并发和生命周期

### 状态所有权

- client、pool 通常通过 `Arc` 共享；
- runner 独占可变的 proposer environment 和 block import；
- `ConsensusDataProvider` 作为共享 trait object 使用；
- `SlotTimestampProvider` 用原子变量保存进程内模拟时间；
- RPC 每个调用有独立 oneshot sender。

### 背压

- `run_manual_seal` 一次只消费一个命令；
- mpsc 容量由集成方决定；
- RPC 的 `send().await` 支持背压；
- 使用 `try_send` 的定时器或外部触发器必须自行处理满队列错误；
- instant-seal 直接映射交易池 stream，没有内建去重、debounce 或 coalescing。

### 任务失败策略

crate 返回 future，但不决定如何 spawn。节点通常把 authorship runner 作为 essential blocking task 启动。是否因 runner 结束而停止节点，由 `TaskManager` 的 spawn 方式决定。

## 15. 最终性语义

Manual Seal 有三种本地终结方式：

1. `SealNewBlock.finalize = true`：随 block import 立即终结；
2. `FinalizeBlock`：显式调用 backend finalizer；
3. `run_delayed_finalize`：导入后定时调用 backend finalizer。

三者都没有投票。若要配合 GRANDPA：

- authored block 应使用 `finalize = false`；
- block import 栈需要保留 GRANDPA authority-set 变更处理；
- 节点需要单独启动 GRANDPA voter；
- 网络 import queue 还要正确处理 GRANDPA justification；
- 不应同时让 Manual Seal 直接终结同一条生产链上的区块。

Manual Seal crate 本身不创建、配置或启动 GRANDPA。

## 16. 安全边界

### 16.1 默认信任假设

默认实现假设命令来源、出块节点和接入环境是可信的。原因包括：

- RPC 可以指定任意已存在的 parent 来制造分叉；
- RPC 可以要求立即终结区块；
- 默认 verifier 不校验作者或签名；
- fork choice 固定为 longest chain；
- 没有 leader 选举、equivocation 处理或 Byzantine fault tolerance；
- instant-seal 节点可能在看到同一交易后同时出块。

RPC 不应直接暴露给不可信网络。访问控制、监听地址和认证由节点集成层负责。

### 16.2 多节点限制

多个 authority 同时运行 instant-seal 时，每个节点都可能响应同一交易池事件并创建不同区块。GRANDPA 可以为某条链提供最终性，但它不会替 Manual Seal 决定谁有权提出下一个块。

生产级事件驱动出块至少还需要：

- 确定性 leader 选择和故障切换；
- header author digest 和签名；
- 网络导入时验证 leader、签名和单调序号；
- 分叉和 equivocation 策略；
- 同步期间的 authoring 抑制；
- 事件去重、限流和资源保护。

## 17. 典型接入方式

### 17.1 手动 RPC 出块

```rust
let import_queue = sc_consensus_manual_seal::import_queue(
    Box::new(block_import.clone()),
    &task_manager.spawn_essential_handle(),
    config.prometheus_registry(),
);

let (command_sink, command_stream) = futures::channel::mpsc::channel(1024);

let runner = sc_consensus_manual_seal::run_manual_seal(
    sc_consensus_manual_seal::ManualSealParams {
        block_import,
        env: proposer,
        client: client.clone(),
        pool: transaction_pool,
        commands_stream: command_stream,
        select_chain,
        consensus_data_provider: None,
        create_inherent_data_providers,
    },
);

let rpc = sc_consensus_manual_seal::rpc::ManualSeal::new(command_sink);
```

集成方再将 `rpc.into_rpc()` 合并到节点 RPC module，并 spawn `runner`。

### 17.2 Instant seal

```rust
let runner = sc_consensus_manual_seal::run_instant_seal(
    sc_consensus_manual_seal::InstantSealParams {
        block_import,
        env: proposer,
        client,
        pool: transaction_pool,
        select_chain,
        consensus_data_provider,
        create_inherent_data_providers,
    },
);
```

最小节点的实际示例见 [templates/minimal/node/src/service.rs](../../../../../templates/minimal/node/src/service.rs)。Aura parachain dev node 的 provider 接入示例见 [cumulus/polkadot-omni-node/lib/src/nodes/aura.rs](../../../../../cumulus/polkadot-omni-node/lib/src/nodes/aura.rs)。

## 18. 测试覆盖

[lib.rs](../src/lib.rs) 当前测试覆盖：

- 交易池事件触发创建并导入区块；
- 手动创建区块后显式终结；
- 指定 parent 创建 fork block；
- provider 添加 post digest 后，`CreatedBlock.hash` 与实际导入 header hash 一致；
- 延迟终结流程的测试代码存在，但目前未启用。

当前 crate 内没有直接覆盖：

- JSON-RPC 错误码和 `engine_finalizeBlock` 内层错误传播；
- `ManualSealVerifier` 的恶意 header 场景；
- Aura/BABE provider；
- `SlotTimestampProvider` 的失败 proposal 和重启边界；
- instant-seal 突发交易、空块和背压行为；
- 与 GRANDPA 等外部最终性组件的组合。

## 19. 扩展建议

### 自定义事件驱动出块

优先复用 `run_manual_seal`，把业务事件转换为 `EngineCommand`。触发层应独立实现：

- bounded queue；
- 同类事件合并；
- 同一时刻只允许一个 proposal；
- proposal 后重新检查 ready pool；
- 最小间隔和最大积压；
- 节点同步状态检查；
- 可选 heartbeat 空块。

不要直接修改 `seal_block` 来耦合具体事件源，这会破坏当前清晰的“驱动/执行”边界。

### 自定义共识 header

实现 `ConsensusDataProvider`：

- 在 `create_digest` 添加 pre-runtime author/round 数据；
- 在 `append_block_import` 对 proposal header hash 签名并添加 post digest；
- 为网络路径实现与之匹配的 `Verifier`；
- 不要直接使用默认 `ManualSealVerifier` 接收不可信 peer block。

### 自定义最终性

保持 `finalize = false`，把 Manual Seal 只作为 authoring engine。最终性组件应通过自己的 block import adapter、网络协议、justification importer 和后台 voter 接入。

## 20. 关键不变量

维护或扩展该 crate 时，应保留以下不变量：

1. pre-runtime digest 必须在 proposer 执行前确定；
2. 依赖最终 header hash 的 seal 必须作为 post digest 添加；
3. 返回给调用者的 hash 必须包含全部 post digest；
4. proposal storage changes 只能对应其实际 parent 和 header；
5. `create_empty = false` 必须同时处理空池预检查和 proposal 后竞态；
6. 同一 runner 内的命令必须有明确的串行或并发语义；
7. 直接 backend finalization 与投票最终性必须在接口和文档上区分；
8. 为特定 runtime 生成兼容 digest，不代表恢复了对应共识协议的安全性。
