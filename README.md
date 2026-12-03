# pilot-allocation — 紧急维修订单仓位分配服务

配件商紧急维修订单的本地 Go 服务：管理仓位容量版本、订单到达/更新/撤销、装车确认，
并在当前待分配订单之间求解带优先级的拆分分配。纯 Go 标准库实现（Go 1.22+，
本机工具链为 go1.27），无外部依赖，样例全部合成。

模块路径：`example.com/service-pilot/s06`。

## 目标函数（严格字典序）

对每个版本的当前状态，按以下顺序优化（整数、可拆单、可按边拆分）：

1. **最大化高优先级订单满足的总件数**（含已确认件）；
2. **再最大化普通订单满足的总件数**；
3. **再最小化总调拨成本**（`Σ 分配件数 × 该订单-仓位边的单位成本`，未给成本按 0）；
4. **同分时按输入业务 ID 的确定顺序稳定裁决**：订单按首次出现的输入序号
   （初始文档 `orders` 数组顺序，之后新订单按批次内出现顺序）优先；同一订单内
   按 `compatible` 声明的仓位顺序做边级稳定裁决。

实现上把三层目标与平局向量用混合进制（super-increasing）权重标量化为一个
任意精度整数边费用，在分组网络上做 successive-shortest-path 最小费用流
（`math/big` + SPFA），一次求解得到唯一的典范最优解。小数据由独立的穷举
参考实现 `internal/oracle` 逐向量枚举核对（300 组随机实例 + 随机确认，
见 `pilot_test.go`）。

## 关键业务规则

- **容量按版本固定**：每个提交批次提交后 `version` 递增；同一版本内容量不变。
  `upsert_slot` 可提交新的容量版本，但新容量不得低于该仓位上的已确认占用。
- **装车确认不可移动**：`confirm` 把当前临时分配的若干件转为已确认流；已确认
  `(订单,仓位)` 流量在后续所有重算中固定，并且始终占用实时容量
  （仓位可用容量 = `capacity - 已确认占用`）。
- **批次原子性**：一个批次内的所有操作先在深拷贝候选状态上校验；任一操作
  失败（数量非法、兼容性引用不存在/重复、成本引用非法、更新后需求量低于
  已确认总量、新兼容集丢掉持有已确认件的仓位、确认数超过当前临时分配、
  已确认占用超过容量、批次 ID 重复等）则整笔拒绝，返回 `422 validation_failed`
  与 reasons，**已提交版本、批次历史、分配结果完全不变**。
- **未确认订单可改配**：每次提交只重算受影响的交易分组，临时分配可在组内
  任意重排（含改配链，例如新到的单一来源订单把占仓的未确认订单逐级挤走）。
- **撤销**：无已确认件的订单可撤销，其临时占用立即释放并在重算中被其他
  订单复用（容量恢复）；携带已确认分配的订单不可撤销（同样走整笔校验）。
- **查询三分**：每条边同时给出 `confirmedUnits` / `temporaryUnits`；
  `allocations` 按已确认、临时两类逐条列出并带 `batchId`（改变该部分的提交
  批次）；订单视图给出 `fulfilledUnits` / `unmetUnits` 与
  `fulfilled|partial|unmet|cancelled` 状态；每个批次记录 `changes`
  （边/部分级 from→to 差异）与分组遍历/改配统计。

## 交易分组与增量重算

兼容图是“订单—仓位”二分图；其连通分量即**互不兼容的交易分组**（组间不共享
仓位、订单或容量约束）。

- 每次提交先从旧拓扑按批次涉及的种子节点（被改订单、其兼容仓位、被改容量
  的仓位、确认涉及的订单/仓位）扩张出**受影响区域**（旧连通分量并集）；
- 提交后只在该区域内做 BFS 发现新分量（覆盖合并/分裂），**只对这些分组调用
  求解器**；未受影响分组直接复用缓存的典范解；
- 批次报告 `groupsTotal` / `groupsTraversed` / `groupsReallocated` 及每个
  遍历组的 `groupId/orders/slots/reallocated/changedLines`；
- 提供 `Engine.RecomputeAll()` 全量重算作为等价性基准。
  `TestLargeMultiGroupIncrementalEqualsFull` 用 64+1 个分组、322 个订单
  （demo 用 128+1 组、642 单）验证：更新其中一单时 `GroupsTraversed == 1`，
  增量结果与全量重算逐边、逐分数完全相等，且不相干分组的分配与初次加载
  逐边一致——证明不会逐个扫描/重算不相干分组。合并（兼容边新增）与分裂
  （撤销桥接订单）路径也有专门测试。

## HTTP API（本机 JSON 服务）

启动：

```bash
go run ./cmd/server -addr 127.0.0.1:8080                 # 空服务
go run ./cmd/server -addr 127.0.0.1:8080 -load task/sample.json
# 或先构建： go build -o pilot-server.exe ./cmd/server && ./pilot-server.exe -load task/sample.json
```

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/healthz` | 探活 |
| POST | `/v1/reset`（或 `PUT /v1/state`） | 用初始文档全量重置（形状同 `task/sample.json`），提交为 B0001 |
| POST | `/v1/batches` | 提交一个原子批次 |
| GET | `/v1/state` | 完整查询快照（仓位/订单/分配/分数/分组/最后批次） |
| POST | `/v1/query` | 同 state，body 可带 `{"orderId":"..."}` 过滤 |
| GET | `/v1/batches` | 全部批次记录 |
| GET | `/v1/batches/{id}` | 单个批次（含 changes 与分组报告） |

### 初始文档（= `task/sample.json` 形状）

```json
{
  "capacity": { "a": 1, "b": 1 },
  "orders": [
    { "id": "flexible", "units": 1, "priority": "normal", "compatible": ["a", "b"], "cost": {"a": 2, "b": 1} },
    { "id": "fixed", "units": 1, "priority": "high", "compatible": ["a"] }
  ]
}
```

`priority` 可省略（默认 `normal`），也接受 `"high"/"normal"`（及 `H/N/1/0` 等
别名）；`cost` 可省略（默认 0），也可用别名 `costs`；还支持 `slots:[{"id","capacity"}]`
显式仓位列表。

### 批次

```json
{
  "batchId": "B-chain-1",
  "note": "新到单一来源订单",
  "ops": [
    { "type": "upsert_slot", "slot": { "id": "s1", "capacity": 1 } },
    { "type": "upsert_order", "order": { "id": "new1", "units": 1, "compatible": ["s1"] } },
    { "type": "confirm", "items": [ { "orderId": "old1", "slotId": "s2", "units": 1 } ] },
    { "type": "confirm", "orderId": "o" },
    { "type": "cancel_order", "orderId": "occ" }
  ]
}
```

操作类型也接受常见别名（`order/put_order/update_order`、`cancel/delete_order`、
`slot/set_capacity` 等）；订单字段也可内联在 op 上
（`{"type":"upsert_order","id":"o","units":2,"compatible":["a"]}`）；
`confirm` 不带 `items` 时确认该订单当前全部临时分配。

成功响应为 `{"batch": BatchRecord, "state": State}`；校验失败为
`422 {"error":"validation_failed","message":...,"reasons":[...]}`；
批次 ID 重复为 `409`；JSON 解析失败为 `400`；未知批次为 `404`。

### 查询输出要点（`GET /v1/state`）

- `scores`: `highFulfilled/normalFulfilled/highDemand/normalDemand/totalCost/temporaryCost`
- `slots[]`: `capacity/confirmedUsed/temporaryUsed/used/free`
- `orders[]`: `seq/priority/units/active/compatible/confirmedUnits/temporaryUnits/fulfilledUnits/unmetUnits/status`
- `allocations[]`: 每条 `{orderId,slotId,units,state:"confirmed|temporary",batchId}`
- `lines[]`: 边聚合视图，含 `confirmedUnits/temporaryUnits/state/batchId/confirmedBatchId/temporaryBatchId`
- `groups[]`: 当前全部分组；`lastBatch`: 最新批次完整记录
- `batch.changes[]`: `{kind: added|removed|increased|decreased|confirmed, orderId, slotId, state, fromUnits, toUnits, delta}`

## 运行验收

```bash
go test -count=1 ./...          # 全部测试（穷举核对 + 三大验收场景 + 大分组等价性 + HTTP）
go run ./cmd/demo                # 合成数据端到端叙事演示（退出码非 0 表示有检查失败）
go vet ./... && gofmt -l .       # 静态检查/格式
```

测试覆盖：

- `pilot_test.go`
  - `TestSampleDocument`：直接读取 `task/sample.json` 核对样例；
  - `TestTieBreakFollowsInputOrderNotLexical`：输入顺序而非 ID 字典序决定平局；
  - `TestPriorityLayersAndCost`：高优先级层与成本层；
  - `TestBruteForceRandomInstances`：300 组随机小实例（含随机确认）与穷举
    典范解逐边/逐分数一致；
  - `TestReallocationChain`：改配链（new1→s1，old1 s1→s2，old2 s2→s3）；
  - `TestConfirmThenUpdate`：确认后改需求、已确认约束拒绝、整笔无效保留版本、
    非法批次不写历史；
  - `TestCancelRecoversCapacity` / `TestCancelConfirmedRejectedAndCapacityStays`：
    撤销容量恢复与已确认撤销拒绝；
  - `TestLargeMultiGroupIncrementalEqualsFull`：65 组/322 单，更新 1 单
    `Traversed==1`、增量==全量、无关组不变，并多次更新不同分组复核；
  - `TestGroupMergeViaCompatibilityUpdate` / `TestGroupSplitViaCancellation` /
    `TestSlotCapacityCannotShrinkBelowConfirmed`：分组合并/分裂与容量确认约束；
  - `TestDeterministicAcrossEngines`：相同脚本两次运行 JSON 完全一致。
- `internal/api/api_test.go`：HTTP 路由/JSON/状态码/过滤的端到端处理器测试
  （使用 `httptest` 直接驱动 handler，不依赖端口绑定）。

> 环境说明：在当前隔离沙箱内操作系统禁止任何 loopback 监听
> （`listen ... WSAEACCES`，且无 Windows 端口排除范围），因此实时 TCP 冒烟
> 会被环境跳过；服务初始化与样例加载正常，HTTP 层由处理器级测试完整覆盖。
> 在常规本机环境 `go run ./cmd/server` 即可监听。

## 代码结构

```
domain.go                 领域类型、JSON DTO、批次/查询结构、校验错误
solver.go                 字典序标量化 + big.Int 最小费用流求解器（分组）
engine.go                 Engine：原子批次、校验、版本、确认台账、分组索引、
                          脏区域增量重算与缓存、变更 diff、状态快照
internal/oracle/oracle.go 独立穷举枚举参考实现（小数据核对）
internal/api/server.go    net/http JSON 服务（Go 1.22 方法路由）
cmd/server/main.go        服务入口（-addr / -load）
cmd/demo/main.go          合成验收演示（穷举+三场景+大分组+HTTP 冒烟）
pilot_test.go             核心验收测试
internal/api/api_test.go  HTTP 端到端测试
task/sample.json          题目给出的合成样例
```
