# Substrate Node 服务启动流程

本文描述 [`service.rs`](../src/service.rs) 中完整节点服务的启动流程。主调用链是：

```text
new_full -> new_full_base -> new_partial
```

## 流程图

```mermaid
flowchart TD
    Start["new_full(config, cli)"] --> CLI["解析 Mixnet、Statement Store<br/>和数据库路径配置"]
    CLI --> Backend{"选择网络后端"}
    Backend -->|Libp2p| Libp2p["new_full_base&lt;NetworkWorker&gt;"]
    Backend -->|Litep2p| Litep2p["new_full_base&lt;Litep2pNetworkBackend&gt;"]
    Libp2p --> Base
    Litep2p --> Base

    subgraph FullBase["new_full_base：装配完整节点"]
        Base["保存角色/authoring/GRANDPA/OCW 配置<br/>可选执行硬件检测"] --> PartialCall["调用 new_partial"]

        subgraph Partial["new_partial：构造可复用的基础组件"]
            PartialCall --> Runtime["创建 Telemetry、WasmExecutor"]
            Runtime --> Parts["new_full_parts<br/>Client + Backend + Keystore + TaskManager"]
            Parts --> Common["LongestChain + Transaction Pool"]
            Common --> ImportGrandpa["创建 GRANDPA BlockImport + Link"]
            ImportGrandpa --> ImportBeefy["用 BEEFY BlockImport 包装"]
            ImportBeefy --> ImportBabe["用 BABE BlockImport 包装"]
            ImportBabe --> ImportQueue["创建 BABE ImportQueue<br/>接入 GRANDPA justification importer"]
            ImportQueue --> Stores["创建 Statement Store<br/>可选创建 Mixnet API"]
            Stores --> RPCBuilder["构造 RPC Builder<br/>注入 BABE/GRANDPA/BEEFY 等依赖"]
            RPCBuilder --> PartialResult["返回 PartialComponents"]
        end

        PartialResult --> Protocols["注册 GRANDPA、BEEFY、Statement<br/>及可选 Mixnet 网络协议"]
        Protocols --> Warp["创建 GRANDPA Warp Sync Provider"]
        Warp --> Network["build_network<br/>得到 Network + SyncService"]
        Network --> Mixnet{"启用 Mixnet？"}
        Mixnet -->|是| StartMixnet["启动 Mixnet task"]
        Mixnet -->|否| CoreTasks
        StartMixnet --> CoreTasks["spawn_tasks<br/>启动核心服务任务和 RPC"]

        CoreTasks --> StartupHook["执行 with_startup_data 回调"]
        StartupHook --> Authority{"节点是 Authority？"}
        Authority -->|是| Babe["创建 ProposerFactory<br/>启动 BABE proposer"]
        Authority -->|否| Discovery
        Babe --> Discovery{"节点是 Authority？"}
        Discovery -->|是| StartDiscovery["启动 Authority Discovery"]
        Discovery -->|否| Beefy
        StartDiscovery --> Beefy["启动 BEEFY gadget"]

        Beefy --> MMR{"启用 Offchain Indexing？"}
        MMR -->|是| StartMMR["启动 MMR gadget"]
        MMR -->|否| Grandpa
        StartMMR --> Grandpa{"GRANDPA 未被禁用？"}
        Grandpa -->|是| StartGrandpa["启动 GRANDPA voter"]
        Grandpa -->|否| Statement
        StartGrandpa --> Statement["启动 Statement Handler"]

        Statement --> OCW{"启用 Offchain Worker？"}
        OCW -->|是| StartOCW["启动 Offchain Workers"]
        OCW -->|否| FullResult
        StartOCW --> FullResult["返回 NewFullBase"]
    end

    FullResult --> TaskManager["new_full 取出 TaskManager"]
    TaskManager --> Storage{"数据库有持久化路径？"}
    Storage -->|是| Monitor["启动 Storage Monitor"]
    Storage -->|否| Done["返回 TaskManager<br/>节点持续运行"]
    Monitor --> Done
```

## 简单讲解

### 1. `new_full`：选择最外层启动方式

[`new_full`](../src/service.rs) 是普通 CLI 启动完整节点时的入口。它先根据 CLI 构造 Mixnet 和 Statement Store 配置，然后根据 `network_backend` 选择：

- `Libp2p`：使用 `sc_network::NetworkWorker`；
- `Litep2p`：使用 `sc_network::Litep2pNetworkBackend`。

两条分支最终都会调用同一个 `new_full_base`。服务创建成功后，如果数据库有持久化路径，还会启动 Storage Monitor，最后返回 `TaskManager`。

### 2. `new_partial`：准备基础组件

`new_partial` 只创建尚未启动完整网络的可复用组件，包括：

- Client、Backend、Keystore 和 TaskManager；
- `LongestChain` 选择策略；
- Transaction Pool；
- Statement Store 和可选的 Mixnet API；
- BABE、BEEFY、GRANDPA 相关的 block import、link 和 RPC 依赖；
- BABE import queue；
- RPC builder。

区块导入栈按“从内向外”构造为：

```text
BABE BlockImport
    -> BEEFY BlockImport
        -> GRANDPA BlockImport
            -> Client / Backend
```

也就是说，网络区块先经过 BABE 校验和 epoch 处理，再依次经过 BEEFY、GRANDPA 的导入逻辑，最后写入数据库。

### 3. `new_full_base`：启动网络和后台任务

`new_full_base` 接收 `new_partial` 的结果，继续完成：

1. 注册 GRANDPA、BEEFY、Statement 和可选 Mixnet 网络协议；
2. 创建 GRANDPA warp sync provider；
3. 调用 `build_network` 创建网络与同步服务；
4. 调用 `spawn_tasks` 启动 RPC、交易池维护、网络服务等通用任务；
5. 根据节点角色和配置启动共识及辅助任务。

其中主要条件分支是：

| 条件 | 启动任务 |
| --- | --- |
| Authority 节点 | BABE proposer、Authority Discovery |
| 所有完整节点 | BEEFY gadget、Statement Handler |
| `disable_grandpa == false` | GRANDPA voter |
| 开启 offchain indexing | MMR gadget |
| 开启 offchain worker | Offchain Workers |
| 开启 Mixnet | Mixnet task |

### 4. BABE 与 GRANDPA 的职责

- BABE proposer 只在 Authority 节点启动，负责按 slot 创建新区块。
- BABE import queue 在所有完整节点使用，负责校验和导入收到的 BABE 区块。
- GRANDPA voter 在未设置 `disable_grandpa` 时启动，负责对已经产生的链进行最终性投票。
- BEEFY gadget独立启动，为链提供 BEEFY commitment 和 justification。

因此，`disable_grandpa` 只会跳过 GRANDPA voter，不会停止 BABE 出块，也不会把节点切换成其他出块协议。

### 5. `TaskManager` 是最终生命周期管理器

所有长期运行任务都挂在同一个 `TaskManager` 下。标记为 essential 的任务，例如 BABE、BEEFY、GRANDPA 或 MMR，在异常退出时可以带动节点服务退出，避免节点在关键共识组件失效后继续以不完整状态运行。
