BABE 产生区块 / 网络收到区块
↓
GrandpaBlockImport::import_block
↓
区块进入 Client 数据库
↓
GRANDPA voter 才能对该区块投票
↓
Prevote → Precommit → Commit
↓
Client.apply_finality


## 基于Babe改造存在的问题
- VRF计算导致可能多个authority可以同时claim同一slot
- 需要维护EpochChanges
- 复杂的block import流程
  - 维护 fork-aware EpochChanges
  - 检查 epoch transition 是否应该出现
  - 检查 slot 严格递增
  - 计算并保存每条分支的累计 BABE weight
  - 根据累计 weight 设置自定义 fork choice
  - 导入失败时回滚 epoch tree
  - state sync 后重建 epoch 信息
  - 将 epoch 和 block weight auxiliary 数据与区块原子提交


## 方案
- manual-seal + GRANDPA finality notification
- aura + GRANDPA finality notification

### 区块生产

### GRANDPA
- voting rules: 原voting rules会主动落后 best block，可能造成死锁。
- LongestChain替代
- 