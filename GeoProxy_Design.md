# GeoProxy — 基于 Sidecar 的 Kvrocks 跨地域同步方案

> 版本：v2.0 | 状态：Implemented（重写完成，proto3 + segmented WAL only）
> 适用场景：单元化架构中的**全局可写数据**（String + Hash + Counter + TTL）跨地域同步
> 不侵入 Kvrocks，零改动

## v2.0 相对 v1.2 的变更摘要（重写版）

> 动机：v1.2 的实现路径上累积了若干历史包袱（自定义编码、SQLite WAL、混合 store）。本次从零重写，遵循"简单、单源、无包袱"原则。

| 主题 | v1.2 | v2.0（当前） |
|------|------|---------------|
| 编码 | 自定义二进制 + 部分 JSON | **proto3 唯一真相源**（`proto/geoproxy.proto`）；wire/WAL/snapshot 共用 |
| WAL 存储 | SQLite + segmented 文件混合 | **仅 segmented 文件** + per-target watermark + commitWM = min(targets) + CompactBefore |
| WAL 记录 | 自定义 header | varint 长度 + proto 字节 + CRC32 |
| 元数据 | 嵌入 SQLite | `VClockStore`：单 JSON 文件 + 后台 500ms flush + atomic tmp+rename |
| Snapshot | 未实现 | `internal/snapshot.Manager`：Build 扫描 vstore + backend 取真值 → `snap-<seq>.snap`；FullSync RPC 落地 |
| TTL | 不同步 | **OP_EXPIRE** 走 LWW（EXPIRE/PEXPIRE/EXPIREAT/PEXPIREAT/PERSIST） |
| Bitmap | 计划完整支持 | **只读放行**（GETBIT），SETBIT/BITOP/BITCOUNT 全部 deny |
| E2E 后端 | 真实 Kvrocks | **miniredis**（纯 Go 内存，启动快，CI 友好） |
| 同步层并发 | outbound + inbound 分别调 stream.Send | 加入单 sender goroutine + sendCh 串行化（gRPC stream Send 非线程安全） |
| Dispatcher 状态 | 直接读写 localVClock | `vcMu` 收口 + `bumpLocal()/mergeLocal()`；NextDedup 改 atomic |
| WAL 兼容 | 字段往后兼容 | **不兼容历史 WAL**，部署时 wipe（开发阶段约定） |

### v2.0 实现拓扑

```
internal/
  resp/        RESP2/3 codec (Reader.ReadCommand / Writer.* / EncodeCommand)
  backend/     go-redis 包装：Set/Get/Del/HSet/HGet/HDel/IncrBy/PExpireAt/Do
  crdt/        VClock + LWWWinner + VClockStore (Meta: kind/vc/ts/origin/tomb/expire/observed)
  wal/         Segmented WAL: Append/RegisterTarget/AckTarget/GetUnackedFor/CompactBefore/Notify
  proxy/       Router (whitelist) + Dispatcher (handlers) + merge (ApplyRemote)
  sync/        gRPC Server + PeerLink + linkSession (sender/outbound/inbound) + FullSync
  snapshot/    Manager: Build(scan vstore→backend) + StreamLatest(env stream)
  server/      RESP front-door TCP server
proto/         单一 .proto 定义；OP 集合：SET_STRING/DELETE_KEY/SET_FIELD/DELETE_FIELD/DELTA/EXPIRE
e2e/           harness（NewCluster + miniredis 后端）+ string/hash/counter/expire/whitelist/partition/snapshot 测试
```

### v2.0 测试覆盖

```
go test -race -count=10 ./...   # 全部通过
```

- e2e/string: LWW 收敛、并发同 key 收敛、删除后写
- e2e/hash: 字段独立 LWW、字段删除独立
- e2e/counter: PN-Counter 加性收敛（20×2 INCR 并发）、INCR/DECR 混合
- e2e/expire: TTL 跨域传播、PERSIST 因果覆盖 EXPIRE
- e2e/whitelist: LPUSH/SADD/ZADD/XADD/PUBLISH/FLUSHALL/EVAL/KEYS/BITCOUNT 一律 deny
- e2e/partition: 双向断开 → 不收敛 → 双向重连 → 收敛
- e2e/snapshot: FullSync 把 src 状态完整流给 late-joiner
- internal/snapshot: Build/StreamLatest 闭环单测

### v2.0 同步层关键修复

1. **Dispatcher.localVClock 并发竞争**：本地写 (Dispatch) 与远端 merge (ApplyRemote) 都改 vclock。`vcMu` 互斥锁收口；所有 6 个 handler 改用 `bumpLocal() (vc, ts)`，merge 走 `mergeLocal(other)`；`NextDedup` 改 `atomic.AddUint64`。

2. **gRPC stream Send 非线程安全**：linkSession 中 outbound（发 batch）和 inbound（在 applyBatch 里发 Ack）会并发调 stream.Send，导致计数器收敛偶发超时。修复：单独的 `sender` goroutine + `sendCh chan *Envelope` 串行化所有 Send；`outbound` 空轮询从 200ms 缩到 50ms。

3. **Mesh 重复投递导致 PN-Counter 多算**：在 N 个节点的全互联拓扑下，每对 (A,B) 之间会建立**两条** gRPC 流（A 主动 dial B 的 server + B 主动 dial A 的 server）。同一条 WalEntry 因此可能在 A 上被 inbound 应用两次。诊断现场：`rep0 ctr=41`、`rep1 ctr=40`（应=40）。修复：在 Dispatcher 加 `seen map[origin]uint64` + `applyMu`，`ApplyRemote` 入口对 (origin, seq_id) 进行幂等性检查，重复消息直接丢弃；同时 `applyDelta`（本地 INCR 路径）也持 `applyMu`，串行化 Counter Observed map 的 RMW。

4. **linkSession 退出时不等 goroutines**：原始版本只 select 第一条 errCh 就返回，剩下两个 goroutine 继续访问 WAL 文件，与 `t.TempDir()` cleanup 竞争触发 `unlinkat: directory not empty`。修复：用 `sync.WaitGroup` 等所有 3 个 goroutine（sender/outbound/inbound）退出后再返回。

---

> 版本：v1.2（历史） | 状态：Draft（实现已对齐本版本）
> 适用场景：单元化架构中的**全局可写数据**（String + Hash + Counter）跨地域同步
> 不侵入 Kvrocks，零改动

## 设计哲学（卷首声明）

**GeoProxy 是同步协议 sidecar，不是存储引擎。**
它通过外挂 CRDT 元数据 + 跨 region WAL/Snapshot，给**任意标准 Redis/Kvrocks 后端**叠加全球多写能力。
后端始终是数据的 source of truth；proxy 只持有同步协议自身的状态机（vclock、watermark、WAL outbox、catch-up snapshot）。

由此推出一条**永久性的架构边界**：

> **凡是元素不具备业务唯一标识（non-identifiable）、顺序由调用历史决定的数据结构——List / Stream / Pub/Sub——永远不在 GeoProxy 的全球同步语义内。**
> 这类工作负载只接受两种合法部署形态：
> 1. **中心写 + 中心读**：单 region 闭环，不跨 region
> 2. **中心写 + 全球读**（star 拓扑）：唯一中心 region 写入，下游 region 只读消费
>
> 任何"全球多写 + 局部退化为本地"的折中（即先前的 `collection_policy: local_only`）都是反模式——它让 sidecar 默默吞下一个永远不会被同步的写，把架构错配的代价延迟到运维事故时才暴露。
>
> 我们选择 **"strict whitelist + default deny"**：未在白名单的命令一律返回 `-ERR`。

这条边界是**架构性的**，不是"暂未实现"。Redis Enterprise CRDB 之所以能做 List CRDT，是因为它选择了 fork 并魔改 Redis 内核（位置标签 LSEQ/RGA、tombstone、源码级数据结构改造）；那条路的代价是闭源 + 锁死单一 backend。GeoProxy 选择 sidecar 路线，物理上排除这条路，是**有意为之**。

## v1.2 相对 v1.1 的变更摘要

| 主题 | v1.1 | v1.2（当前） |
|------|------|---------------|
| 命令准入 | 黑白名单混合：CRDT 白名单 + Deny 黑名单 + Collection `local_only/deny` 策略 + 其余 `Passthrough` 兜底 | **strict whitelist**：CRDT + Passthrough 两个白名单 + Deny 黑名单；不在白名单的全部 `-ERR` |
| 路由档位 | 四档：`Passthrough / CRDT / LocalOnly / Deny` | **三档**：`Passthrough / CRDT / Deny`，移除 `LocalOnly` |
| Collection（List/Set/ZSet/Stream/PubSub） | 默认 `local_only`，可选 `deny` | **架构性 deny**（不再有 local_only 配置项；non-identifiable 永不支持） |
| 配置项 | `proxy.collection_policy` | 已删除 |
| 设计文档 | 第六章描述 collection 策略选项 | 第六章升级为「命令白名单原则」，把"non-identifiable 永不同步"作为架构红线 |

## v1.1 相对 v1.0 的变更摘要

| 主题 | v1.0 | v1.1 |
|------|------|------|
| 拓扑 | 仅"对端双写"（mesh） | **mesh（多写 CRDT）+ star（单写 fan-out）双轨**：`Peers` 双向，`Targets` 单向 |
| AOF / Snapshot | 不在 v1.0 范围 | **新增**：周期性 backend SCAN + vclockStore → `snap-<seq>.snap`，配合 `CompactBefore` 做 WAL 压缩 |
| Proxy 对外形态 | 只有 standalone | **新增 cluster 模式**：proxy 自答 `CLUSTER SLOTS / NODES / SHARDS / KEYSLOT / INFO`，让 cluster 客户端无障碍接入 |
| 命令扩展性 | 写定路由表 | **新增 Hook 链**：`PreHook` 可改写 / 拦截命令；`PostHook` 观察执行结果。所有命令先经 RESP 解析再前缀派发，不再"裸字节透传" |
| 后端形态 | 隐含 standalone | **配置化**：`backend.mode = standalone | cluster`，且支持多个 backend 实例 fan-out |
| WAL | 单 commit watermark | **per-target watermark**，commitWM = min(各 target wm)；新增 `RegisterTarget` 防止水位错跨 |
| 同步消息编解码 | 设想用 protobuf | 实现用 `encoding/gob`（消除 protoc 工具链依赖；消息形态完全等价） |
| Counter | INCR 同步语义模糊 | **PN-Counter（op-based delta）+ DedupID 幂等**，跨重放 at-most-once |
| Tombstone | 用空值表达删除 | **显式 `IsTombstone` 字段**，区分"SET 空字符串"与"DEL"，避免 LWW 误判 |
| VClockStore 持久化 | 仅 vclock | **持久化 (vclock, ts, originReplica)**，崩溃恢复后 LWW 仍然正确 |

---

## 一、总体架构

```
┌──────────── Region: 北京 ────────────┐   ┌──────────── Region: 新加坡 ──────────┐
│                                       │   │                                       │
│  ┌──────┐    ┌──────────────┐        │   │        ┌──────────────┐    ┌──────┐   │
│  │ App  │───→│  Geo Proxy   │──→ Kvrocks    │        │  Kvrocks ←──│ Geo Proxy  │←── App│
│  │      │←───│  (sidecar)   │←──        │   │        │       →──│ (sidecar)   │──→     │
│  └──────┘    │              │        │   │        │              │    └──────┘   │
│              │ ┌──────────┐ │        │   │        │ ┌──────────┐ │              │
│              │ │ CRDT     │ │  ←────────双向同步────────→  │ │ CRDT     │ │              │
│              │ │ Engine   │ │        │   │        │ │ Engine   │ │              │
│              │ └──────────┘ │        │   │        │ └──────────┘ │              │
│              │ ┌──────────┐ │        │   │        │ ┌──────────┐ │              │
│              │ │ Proxy    │ │        │   │        │ │ Proxy    │ │              │
│              │ │ WAL      │ │        │   │        │ │ WAL      │ │              │
│              │ └──────────┘ │        │   │        │ └──────────┘ │              │
│              └──────────────┘        │   │        └──────────────┘              │
│                                       │   │                                       │
└───────────────────────────────────────┘   └───────────────────────────────────────┘
```

**核心原则：**
- Kvrocks 零改动，每个地域一个独立的标准 Kvrocks 集群（单主模式）
- Geo Proxy 以 sidecar 形式部署，与 App 同机/同 Pod
- Proxy 之间直连，无中心协调节点
- String → LWW-Register，Counter → PN-Counter，Hash → OR-Map (per-field LWW)

---

## 二、组件设计

### 2.1 Geo Proxy 内部结构

```
┌──────────────────────────────────────────────────────┐
│                    Geo Proxy                          │
│                                                      │
│  ┌─────────────┐  ┌─────────────┐  ┌──────────────┐ │
│  │ Redis       │  │ Command     │  │ Peer         │ │
│  │ Protocol    │→ │ Router      │  │ Sync         │ │
│  │ Parser      │  │             │  │ Manager      │ │
│  └─────────────┘  └──────┬──────┘  └──────┬───────┘ │
│                          │                │          │
│               ┌──────────┴─────┐   ┌──────┴───────┐ │
│               │  Passthrough   │   │  CRDT Engine │ │
│               │  (List/ZSet/   │   │  (String/     │ │
│               │   PubSub/Read) │   │   Hash only)  │ │
│               └───────┬────────┘   └──────┬───────┘ │
│                       │                   │          │
│               ┌───────┴───────────────────┴───────┐ │
│               │         Proxy WAL                 │ │
│               │    (本地 SQLite / 小 RocksDB)       │ │
│               └───────────────────────────────────┘ │
│                                                      │
│  ┌─────────────────────────────────────────────────┐│
│  │              Health Monitor                      ││
│  │  (对端连通性、延迟、lag 指标)                     ││
│  └─────────────────────────────────────────────────┘│
└──────────────────────────────────────────────────────┘
```

### 2.2 各模块职责

| 模块 | 职责 | 关键逻辑 |
|------|------|---------|
| **Protocol Parser** | 解析 Redis RESP 协议 | 识别命令类型和参数 |
| **Command Router** | 分流命令 | 读 → 直通；String/Hash 写 → CRDT Engine；其他写 → 直通 |
| **CRDT Engine** | 执行 CRDT merge | LWW-Register / PN-Counter / OR-Map |
| **Peer Sync Manager** | 对端通信 | gRPC 双向流，gossip 握手，批量推送 |
| **Proxy WAL** | 本地持久化未完成同步的操作 | 写前日志，崩溃恢复重放 |
| **Health Monitor** | 对端健康检查 | 心跳、lag 上报、自动重连 |

---

## 三、数据模型

### 3.1 向量时钟

```protobuf
// 每个 Proxy 实例启动时生成全局唯一的 replica_id
message VectorClock {
  map<string, uint64> counters = 1;  // replica_id → 操作计数
}
```

**比较逻辑：**
```
vclock_a ≤ vclock_b  ⇔  ∀ replica in vclock_a, vclock_a[replica] ≤ vclock_b[replica]
vclock_a ∥ vclock_b  ⇔  【存在 r 使 a[r] < b[r]】且【存在 s 使 a[s] > b[s]】→ 并发冲突
```

### 3.2 Proxy WAL 记录格式

```protobuf
message WalEntry {
  uint64 seq_id        = 1;   // 本地单调递增序列号
  string key           = 2;   // 用户 key
  DataType type        = 3;   // STRING / HASH
  CommandType cmd      = 4;   // SET / HSET / DEL / INCR ...
  bytes value          = 5;   // 操作值（对 Hash 是 field+value）
  VectorClock vclock   = 6;   // 本次操作后的 vclock
  int64 timestamp_ms   = 7;   // 本地物理时间戳（用于 LWW 仲裁）
  
  enum SyncStatus {
    PENDING  = 0;  // 尚未发送到任何对端
    PARTIAL  = 1;  // 部分对端已确认
    COMMITTED = 2; // 所有对端已确认
  }
  SyncStatus status  = 8;
}
```

### 3.3 同步消息格式

```protobuf
message SyncBatch {
  string source_region   = 1;   // "beijing"
  string source_replica  = 2;   // proxy 实例 ID
  uint64 batch_seq       = 3;   // 批次号
  repeated SyncEntry entries = 4;
  VectorClock batch_end_vclock = 5;  // 这批操作后的 vclock
}

message SyncEntry {
  OperationType op       = 1;   // SET / HSET / HDEL / INCR_BY / DEL
  string key             = 2;
  optional string field  = 3;   // Hash field（仅 HSET/HDEL 需要）
  optional bytes value   = 4;   // 新值 / 增量值
  int64 timestamp_ms     = 5;   // LWW 时间戳
  VectorClock op_vclock  = 6;   // 该操作发生时的 vclock
}
```

---

## 四、核心流程

### 4.1 写操作流程（String / Hash）

```
App 发送: SET user:config:123 "{theme:dark}"
    ↓
┌─────────────────────────────────────────────────────────┐
│ Geo Proxy 处理流程                                       │
│                                                         │
│ 1. Parser 解析命令                                       │
│ 2. Router 识别: SET, String 类型 → CRDT Engine         │
│ 3. CRDT Engine:                                         │
│    a) 读取本地 Kvrocks 中 user:config:123 的当前值      │
│    b) 写入新的值（标准 SET）                              │
│       ┌──────────────────────────────────────┐         │
│       │ Kvrocks 中的 value 不加 vclock 元数据！│         │
│       │ Kvrocks 存的就是裸数据                 │         │
│       └──────────────────────────────────────┘         │
│    c) 本地 vclock[北京] += 1                            │
│    d) 写入 Proxy WAL:                                   │
│       { key: "user:config:123",                         │
│         cmd: SET,                                       │
│         value: "{theme:dark}",                          │
│         vclock: {北京:16, 新加坡:8},                     │
│         timestamp: 1718710000000,                       │
│         status: PENDING }                               │
│    e) 返回 "OK" 给 App  ← 此时已本地持久化              │
│                                                         │
│ 4. Peer Sync Manager（异步，不阻塞 App）:                │
│    - 从 WAL 取 status=PENDING 的记录                    │
│    - 打包为 SyncBatch，通过 gRPC stream 发送到新加坡     │
│    - 收到新加坡的 ACK 后: status → COMMITTED            │
└─────────────────────────────────────────────────────────┘
```

### 4.2 对端到达时的 Merge 流程

```
新加坡 Proxy 收到 SyncEntry{key="user:config:123", op=SET, value="{theme:dark}", vclock={北京:16, 新加坡:8}, ts=1718710000000}
    ↓
┌───────────────────────────────────────────────────────────┐
│ CRDT Engine Merge:                                        │
│                                                           │
│ LWW-Register merge:                                       │
│   1. 读本地 vclock: {北京:12, 新加坡:20}                   │
│   2. 读本地 Kvrocks: GET user:config:123 → "{theme:light}"│
│   3. 比较 vclock:                                         │
│      本地 vclock: 北京=12 < 远程=16，新加坡=20 > 远程=8   │
│      → vclocks 不可比较（同时）：并发冲突                  │
│   4. LWW 仲裁:                                            │
│      远程 ts=1718710000000 > 本地 ts=1718700000000       │
│      → 远程胜出                                           │
│   5. 写入本地 Kvrocks: SET user:config:123 "{theme:dark}" │
│   6. 更新本地 vclock: {北京:16, 新加坡:20} ← 取各 replica 的 max│
│   7. 不产生新的 WAL 条目 ← 关键！避免无限循环同步         │
└───────────────────────────────────────────────────────────┘
```

### 4.3 Hash 操作的 OR-Map Merge

```
场景:
  北京: HSET order:999 status "paid"
  新加坡: HSET order:999 logistics "shipped"
  同时: HSET order:999 status "refunding"  ← 对同一 field 的并发写

SyncEntry: {key="order:999", field="status", op=HSET, value="refunding", vclock={北京:17, 新加坡:9}, ts=...}
    ↓
   1. 本地 WAL 中查找 order:999.status 的记录
      → 找到: field="status", value="paid", vclock={北京:15, 新加坡:8}, ts=T_paid
   2. vclock 比较: {15,8} ∥ {17,9} → 并发冲突
   3. LWW: ts_refunding > ts_paid → "refunding" 胜出
   4. 执行: HSET order:999 status "refunding"
   5. 对于 field="logistics": 本地无记录 → 直接写入
   6. 更新本地 vclock: {北京:17, 新加坡:9}
```

### 4.4 INCR/DECR 的 PN-Counter Merge

```
场景:
  北京: INCR global:counter → 1
  新加坡: INCR global:counter → 2（本地先到 2）

SyncEntry: {key="global:counter", op=DELTA, delta=+1, vclock={北京:16, 新加坡:1}}

Merge:
  1. 本地 vclock: {北京:15, 新加坡:2}，本地当前值: 2
  2. vclock 比较: {15,2} ∥ {16,1} → 并发
  3. PN-Counter 逻辑（不是 LWW！）:
     - 不比较时间戳，而是:
     - 计算需要加上的增量 = remote_delta - 已知的本地已计入部分
     - 已知 local 已经包括了 北京的 15 次操作的贡献
     - remote 声称北京现在已经到了 16，delta = +1
     - 这意味着北京的第 16 次操作贡献了 +1
     - 本地已经加入了 15，还没加第 16 次 → 加上 +1
  4. 执行: INCRBY global:counter 1  → 结果: 3 ✅
```

**PN-Counter 的核心递归公式：**
```
merge(local_val, local_vclock, remote_delta, remote_vclock):
  for each replica r:
    known_delta[r] = min(local_vclock[r], remote_vclock[r]) 下已计入的增量
    new_delta[r]    = remote_vclock[r] > local_vclock[r] 时的增量差
    
  result = local_val + Σ new_delta[r]
```

### 4.5 DEL 操作的处理

```
DEL 在 CRDT 中不等于"删除"，等于"写一个空值"：

北京: DEL user:config:123
  → WAL: {key="user:config:123", op=DEL, value=nil, vclock={北京:17}, ts=...}
  → 本地 Kvrocks: DEL user:config:123

新加坡收到:
  → LWW 比较: 如果 ts_delete > ts_last_write → 执行 DEL
  → 如果 ts_delete < ts_last_write（本地有更新的写入） → 忽略删除

关键:
  - 不引入 tombstone（因为我们只处理 String 和 Hash field，
    不存在"SADD 后 SREM"的复杂 tombstone 问题）
  - DEL 就是一个带高时间戳的 "写 nil"
```

### 4.6 只读、透传与拒绝

GeoProxy 采用**严格白名单**模型，所有命令在 router 层做三档判决：

```
读操作: GET / HGET / HGETALL / MGET / EXISTS / TTL / INFO / PING ...
  → Router 命中 passthroughCmds 白名单
  → 直接转发到本地 Kvrocks，零额外开销

CRDT 写操作: SET / DEL / INCR / INCRBY / HSET / HDEL ...
  → Router 命中 crdtCmds 白名单
  → fan-out 到本地 backend → 写 vclockStore → 写 WAL → 异步发送对端

非 identifiable 写操作: LPUSH / ZADD / SADD / PUBLISH / XADD / MULTI ...
  → Router 白名单未命中
  → 直接返回:
       -ERR command "LPUSH" is not supported by GeoProxy
       (non-identifiable collection / unsafe / not yet modeled).
       Pin the workload to a single region or use a CRDT-modeled type.
  → 不下推到 backend，不写 WAL，不发同步
```

**关键**：白名单未命中**永远** = `-ERR`，没有"本地静默执行"的兜底。这是为了保证 sidecar 永远不会让一个写入"看起来成功了但实际上从未离开本 region"。详细论证见 §6。

---

## 五、拓扑：星型（star）与双向多主（mesh）

GeoProxy 同时支持两种部署形态，且**可在一套二进制中混合使用**：

### 5.1 星型（hub-spoke）

```
                 ┌─────────────┐
                 │   Hub Proxy │  （写源）
                 │  (region=A) │
                 └──────┬──────┘
                        │ outbound only
            ┌───────────┼───────────┐
            ▼           ▼           ▼
       Target B    Target C    Target D
```

适用：**单点写、全球读**。Hub 是唯一写入源，spoke 只接收变更并 ack。
配置：在 hub 的 yaml 中填写 `targets`，spoke 留空。

### 5.2 双向多主（mesh / multi-master）

```
       Region A  ⇆  Region B
           ↘     ⇆      ↙
              Region C
```

适用：**多区域并发写**。任一节点都可写，CRDT merge 解决冲突。
配置：每个节点把对端填入 `peers`；并配置 `peer_listen_addr` 接收对端连接。

### 5.3 区域掉线行为

- **客户端写入永不阻塞对端状态**：写路径只经过 backends fan-out + 本地 WAL append。同步是后台 goroutine 的事，对端是否在线与客户端响应延迟解耦。
- 每个对端 / target 有**独立 watermark**。任何一个对端断线只冻结那一条 watermark，不影响其他对端的回收和 GC。
- 重连后从 `targetWM[addr]+1` 起继续重发，本身就是 CRDT，重放幂等（counter 由 `DedupID` 保证）。
- 长断后再连，若 vclock 差距过大可触发 **FULL_SYNC**（基于最新 snapshot + WAL tail）。

---

## 六、命令白名单原则（架构红线）

> **本章是 GeoProxy 的架构红线。修改此处的判定规则之前，必须先在 PR 描述里论证为什么不会破坏多 region 写入的语义保证。**

### 6.1 准入模型：strict whitelist + default deny

GeoProxy 的命令准入由 router 在解析后判决，**只有三档**：

| 档位 | 含义 | 来源 |
|------|------|------|
| `RouteCRDT` | 完全 CRDT 化（fan-out + WAL + merge） | `crdtCmds` 白名单 |
| `RoutePassthrough` | 安全转发到本地 backend，不参与同步 | `passthroughCmds` 白名单 |
| `RouteDeny` | `-ERR command not supported` | `denyCmds` 黑名单 ∪ 白名单未命中 |

**关键**：白名单未命中 = `-ERR`，没有任何"本地静默执行"的兜底。

> 历史上 v1.0/v1.1 曾允许 `collection_policy: local_only` —— 一个 region 接受 LPUSH 但永远不复制出去。这条路径在 v1.2 被**永久性地关闭**：它给运维一个虚假的成功信号，把架构错配延迟到事故时才暴露。

### 6.2 当前白名单

**CRDT 白名单**（命中后走 §4 的同步流水线）：

```
String LWW:    SET, SETNX, DEL, UNLINK
Counter PN:    INCR, INCRBY, DECR, DECRBY
Hash LWW:      HSET, HDEL
```

**Passthrough 白名单**（命中后直接转发本地 backend）：

```
连接管理:      PING, ECHO, AUTH, HELLO, SELECT, QUIT, RESET, CLIENT
集群应答:      CLUSTER（通常被 clusterEmu 提前拦截）
String 读:     GET, MGET, GETRANGE, STRLEN, GETBIT
Hash 读:       HGET, HGETALL, HMGET, HKEYS, HVALS, HLEN, HEXISTS, HRANDFIELD
键元信息:      EXISTS, TYPE, TTL, PTTL, EXPIRETIME, PEXPIRETIME, OBJECT, RANDOMKEY
服务/自检:     INFO, DBSIZE, TIME, COMMAND, LATENCY, MEMORY, WAIT
```

**Deny 黑名单**（即使在白名单也优先拒绝）：

```
危险/集群级:   FLUSHALL, FLUSHDB, DEBUG, CONFIG, REPLICAOF, SLAVEOF, SHUTDOWN
任意代码:      SCRIPT, EVAL, EVALSHA, FUNCTION
不安全枚举:    KEYS, SCAN（多 backend fan-out 下结果不稳定）
运维指令:      MIGRATE, SWAPDB, FAILOVER, MONITOR
```

**所有其他命令——包括下面这一大串——一律 deny**：

```
List:          LPUSH, RPUSH, LPOP, RPOP, LREM, LSET, LRANGE, LLEN, ...
Set:           SADD, SREM, SPOP, SMEMBERS, SCARD, SISMEMBER, SINTERSTORE, ...
ZSet:          ZADD, ZREM, ZINCRBY, ZRANGE, ZSCORE, ZRANK, ZPOPMIN, ...
Stream:        XADD, XDEL, XTRIM, XACK, XGROUP, XREAD, XLEN, ...
Pub/Sub:       PUBLISH, SUBSCRIBE, UNSUBSCRIBE, PSUBSCRIBE, ...
事务:          MULTI, EXEC, DISCARD, WATCH, UNWATCH
Geo/Bitmap/HLL: GEOADD, BITFIELD, BITOP, PFADD, PFCOUNT, PFMERGE, ...
其他未建模写:  SETEX, MSET, MSETNX, APPEND, GETDEL, HMSET, HSETNX, HINCRBY, INCRBYFLOAT, ...
```

### 6.3 为什么 List / Stream / Pub/Sub **架构性永远不支持**

判定准则：**元素是否具备业务级唯一标识（identifiable）？**

| 类型 | 元素是否 identifiable | 跨 region 多主可行 |
|------|----------------------|---------------------|
| String | key 自身就是身份 | ✅ |
| Hash | field 是身份 | ✅ |
| Counter | key 是身份，值是 PN-counter | ✅ |
| Set (OR-Set) | element 是身份 | ✅（未来扩展） |
| ZSet | member 是身份 | ✅（未来扩展） |
| Bitmap | bit-position 是身份 | ✅（未来扩展） |
| HyperLogLog | union 幂等 | ✅（未来扩展） |
| **List** | ❌ 仅有"位置" | ❌ **架构性不支持** |
| **Stream** | 有 ID 但跨 region 各自分配，无全局序 | ❌ **架构性不支持** |
| **Pub/Sub** | 完全无状态，无身份 | ❌ **架构性不支持** |

非 identifiable 类型缺少 merge 函数的客观依据：
- **List**：并发 LPUSH 在两个 region 各产生一个 head，没有客观规则决定 merge 后的顺序；唯一办法是引入 LSEQ/RGA 之类的**位置标签算法**，但这要求修改存储引擎本身（Redis Enterprise 走的就是这条路：fork Redis、改 `t_list.c`）。
- **Stream**：ID 由 server 端分配，跨 region 并发写必然冲号；只能"每 region 独立 stream"，那就退化为单 region 闭环。
- **Pub/Sub**：本来就是即发即忘的局部信道，没有"状态"可同步。

> **这不是"暂不支持"，是"sidecar 模式下物理上做不了"。** 任何要求"GeoProxy 支持 List 跨 region"的需求，本质上是在要求"我们 fork Redis 内核、放弃 sidecar 路线"。这两件事必须二选一，v1.2 明确选择保留 sidecar 路线。

### 6.4 三种合法部署形态

业务遇到 List / Stream / Pub/Sub 时，**只接受**以下三种形态：

#### 形态 A：单 region 闭环（中心写中心读）

```
适用：FIFO 任务队列、事件流、临时缓冲
路由：业务全部路由到主 region；其他 region 不读不写该 key
GeoProxy 行为：在所有 region 都返回 -ERR
业务话术：
  "你这个 List 是任务队列，所有 worker 在哪？"
  "都在北京。"
  "那让上游路由到北京 backend，不要经过 GeoProxy。"
```

#### 形态 B：中心写 + 全球读（star 拓扑，下游只读）

```
适用：全球分发的 timeline / 排行榜（如果业务坚持用 List 而非 ZSet）
拓扑：单一中心 region 写，其他 region 只读
GeoProxy 行为：所有 region 都返回 -ERR
业务自行处理：业务侧用其他工具（Kafka MirrorMaker / 应用层 fan-out）
            把 List 状态做"全状态复制"分发到下游 region 的 backend
注意：因为不存在并发写入，"同步"退化为单向 state replication，
      不需要 CRDT —— 但这件事 GeoProxy 不做，由业务侧或专用工具完成。
```

#### 形态 C：根本不该用 List

```
适用：业务把 List 当作"按时间/优先级排序的队列"
建议：换成 ZSet（CRDT 化后），score = 时间戳 / 优先级
对话：
  "你的 List 顺序由什么决定？"
  "时间。"
  "那不是 List 的语义需求，是 ZSet。改用 ZSet 即可全球多写。"
```

### 6.5 判定流程图

任何一个 key 在跨 region 部署前，按此流程过一遍：

```
┌──────────────────────────────────────────┐
│   这个 key 要跨 region 吗？              │
└──────────────────┬───────────────────────┘
                   │
        ┌──────────┴──────────┐
        │ 否                  │ 是
        ▼                     ▼
   单 region              ┌──────────────────────────┐
   (形态 A)               │  元素有业务唯一键吗？     │
                          │  (string/hash field/     │
                          │   set member/zset member)│
                          └────────┬─────────────────┘
                                   │
                         ┌─────────┴─────────┐
                         │ 是                │ 否
                         ▼                   ▼
                   ┌──────────────┐  ┌──────────────────────┐
                   │ 多 region    │  │ 多 region 都要写吗？ │
                   │ 都要写吗？   │  └────────┬─────────────┘
                   └──────┬───────┘           │
                          │           ┌───────┴────────┐
               ┌──────────┴──┐        │ 是             │ 否
               │ 是          │ 否     ▼                ▼
               ▼             ▼     架构上不可能     形态 B
               Mesh         Star    重新建模         (中心写
              多主CRDT     单写多读  (改成 ZSet      全球读)
                                     或路由到单
                                     region)
```

### 6.6 配置接口

v1.2 不再有 `proxy.collection_policy` 配置项。准入名单**编码在 router 内**，运维不可调整 collection 行为。

如果用户的 backend 暴露了一个 GeoProxy 不认识的扩展命令（例如 Redis Modules），可以在程序入口通过 router API 显式扩展白名单：

```go
srv.Router().AddPassthroughCommand("MY_MODULE.QUERY") // 加入 passthrough 白名单
srv.Router().AddCRDTCommand("MY_NEW_OP")              // 加入 CRDT 白名单（用户负责配套 hook + merge）
```

但 `AddCRDTCommand` 的注册者必须自行保证：
1. 该命令是 commutative & idempotent
2. 命令的所有写效应都通过 PreHook 重写为 GeoProxy 已建模的 CRDT 操作之一
3. 否则用户在自损跨 region 一致性，GeoProxy 不背锅

---

## 七、AOF Snapshot（长期掉线快速对比）

### 7.1 动机

WAL 段被 GC 后无法回放。如果一个对端断线时间超过 WAL 保留窗口，
就只能让它"重新对齐世界"。两种做法：

1. **Live SCAN**：每对端断线一次都从生产 backend 拉一遍。
   缺点：O(N) 阻塞、SCAN 不一致、抓不到 vclock，在客户端持续写入下数据漂移。

2. **Snapshot 文件**：周期性把 backend 状态 + vclockStore 凝固到磁盘文件。
   长断对端读 snapshot + 后续 WAL tail 即可。

GeoProxy 选择方案 2。

### 7.2 文件格式

```
wal_dir/
├── 00000000000000000001.wal   ← 已 ack 已 GC 的段（可能不存在）
├── 00000000000000010000.wal   ← 当前活跃段
├── snap-00000000000000009999.snap   ← 上次快照
└── state.json                  ← commitWM / per-target watermarks
```

`SnapshotFile` 内容（gob 编码）：

```go
type SnapshotFile struct {
  Version    uint32
  SeqUpTo    uint64    // WAL seq 一致点：snap 之后的所有 op 由 WAL 重放
  CreatedAt  time.Time
  SourceMeta map[string]string  // region, replica id, etc.
  Entries    []SnapshotEntry    // 每个 key / (key,field) 的最新 (value, vclock, ts)
}
```

### 7.3 产生流程

```
runStateSnapshotter goroutine（每 N 秒）:
  1. seqUpTo := wal.NextSeq() - 1
  2. 对 backend SCAN，对每个 string/hash key:
       meta := vclockStore.Get(key)         // 已持久化 vclock, ts, origin
       value := backend.GET / HGETALL
       append SnapshotEntry
  3. WriteSnapshot 原子落盘（tmp + rename）
  4. 若 commitWM >= seqUpTo:
       CompactBefore(seqUpTo, retain=2)
       → 删除 endSeq < seqUpTo 的所有 sealed segments
       → 保留最新 2 个 snapshot（让正在读的对端不被打断）
```

### 7.4 长断对端 catch-up 协议

```
peer-A（断线 24h，WAL 已被 compact）reconnect 到 peer-B：
  1. Hello → 对端比较 vclock，发现 A 落后 snapshot 之前的状态
  2. 对端发 FULL_SYNC_CHUNK：
       - 从最新 snapshot 流式发送 SnapshotEntry → SyncEntry
       - 然后从 snapshot.SeqUpTo+1 开始流式发送 WAL tail
  3. peer-A 应用所有 SyncEntry，结束后切回增量
```

### 7.5 与 v1.0 设计的兼容

v1.0 的 §5 仅描述了 SQLite WAL；v1.1 把存储具体化为 segmented gob WAL，
并叠加 snapshot/compaction。**对外 API 完全保持**：`Append`, `GetUnackedFor`,
`AckTarget`, `CommitWatermark` 接口未变；snapshot 完全是新增能力。

---

## 八、Proxy 客户端形态：standalone / cluster

GeoProxy 既支持：
- **后端**是 standalone Redis 还是 cluster Redis（`backend.mode`）
- **客户端**面对的是 standalone 协议还是 cluster 协议（`proxy.mode`）

四种组合都允许：

| backend | proxy.mode | 场景 |
|---------|------------|------|
| standalone | standalone | 单实例 sidecar，最简部署 |
| cluster | standalone | 后端是 cluster，但客户端用 standalone 协议接 proxy（proxy 内部用 cluster client SDK 路由槽） |
| standalone | cluster | 单实例 backend，但客户端是 cluster 风格 SDK（lettuce-cluster / jedis-cluster），proxy 假装是单节点 cluster |
| cluster | cluster | 全 cluster 链路，proxy 转发并广播 CRDT 元命令 |

### 8.1 cluster 模式自答的命令

| 命令 | 行为 |
|------|------|
| `CLUSTER INFO` | `cluster_enabled:1, state:ok, slots_assigned:16384` |
| `CLUSTER MYID` | proxy 实例的稳定 40-hex node id（基于 replica_id 派生） |
| `CLUSTER NODES` | 单行：本节点 myself,master 拥有全部槽位 |
| `CLUSTER SLOTS` | 一段 [0, 16383] → 本节点 |
| `CLUSTER SHARDS` | 单 shard 单 node |
| `CLUSTER KEYSLOT <key>` | 应用 hash tag → CRC mod 16384 |
| `CLUSTER COUNTKEYSINSLOT` | 0（不追踪） |
| `CLUSTER COUNT-FAILURE-REPORTS / RESET` | 0 / OK |

> 注：proxy 不下发 `-MOVED / -ASK`。在用户视角，**所有键在所有 proxy 都是本地**——跨区域同步是 proxy 的内部协议，不暴露到 redis-cluster 协议层。

### 8.2 多 proxy 想以 cluster 形式联动？

明确不在 v1.1 范围内。原因：那等价于做一个真正的分布式 Redis cluster，
跟"sidecar 简单透明"的设计原则相悖。如果有此需求，更合理的方案是
让客户端层做"region-aware 写路由 + 读最近 proxy"，而不是依赖 cluster 协议。

---

## 九、命令 Hook 机制

### 9.1 接入点

```
RESP Parser → dispatch:
  ├── (a) CLUSTER 命令 → clusterEmu 自答
  ├── (b) PreHook 链   → 可改写 cmd 或短路返回
  ├── (c) Router       → CRDT / LocalOnly / Passthrough / Deny
  ├── (d) Handler      → fan-out + WAL + 同步
  └── (e) PostHook 链  → 观察 reply
```

**重要变更**：`server.go` 不再"读取 cmd 后直接 byte-proxy 到 backend"，
而是统一走 `dispatch(cmd, writer)`。这样所有命令都是已解析的结构化对象，
hook 可以基于 cmd.Name 前缀派发。

### 9.2 Hook 接口

```go
type Hook interface {
  Name() string
  PreHook(ctx, cmd) HookAction
  PostHook(ctx, cmd, replyKind, err)
}

type HookAction struct {
  Halt  bool        // true → 不再向下走，直接用 Reply 回客户端
  Reply *HookReply  // Halt=true 时使用；nil → +OK
  Cmd   *resp.Command  // 不为 nil → 后续阶段使用改写后的 cmd
}
```

注册：

```go
srv.Hooks().Register(myHook, "SET", "DEL")     // 仅 SET / DEL
srv.Hooks().Register(auditHook, "*")            // 所有命令（前置）
```

### 9.3 典型用例

1. **多租户 key 前缀**：PreHook 把 `SET k v` 改写成 `SET tenant_42:k v`
2. **配额 / 限流**：PreHook 检查租户配额，超额时 `Halt=true, Reply=ReplyErr("quota exceeded")`
3. **审计**：PostHook 把所有写命令打到外部审计日志
4. **影子流量**：PostHook 观察主路径结果，异步重放到测试 backend
5. **业务级 ACL**：基于命令名 + key pattern + 客户端 IP 拒绝危险操作

### 9.4 与设计原则的关系

Hook 让 proxy 从"协议中转器"演进为"可编程边车"，且这一演进**完全不破坏 CRDT 同步语义**——
hook 在 router 之前/之后运行，CRDT 层只看到 router 通过的命令；
即使 hook 重写了 key，重写后的 key 仍然走 CRDT 路径。

---

## 五、Proxy WAL 与故障恢复

### 5.1 WAL 存储选型

```
方案对比:
  SQLite       → 简单、可靠、单文件、事务 ACID ✅ 推荐
  小 RocksDB   → 性能更好但引入额外依赖
  直接文件     → 太底层，需要自己实现事务

推荐: SQLite，单表设计:
  CREATE TABLE wal (
    seq_id      INTEGER PRIMARY KEY AUTOINCREMENT,
    key         TEXT NOT NULL,
    field       TEXT,              -- NULL for String, field name for Hash
    type        INTEGER NOT NULL,  -- 0=String 1=Hash
    cmd         INTEGER NOT NULL,  -- 0=SET 1=DEL 2=HSET 3=HDEL 4=INCR_DELTA
    value       BLOB,
    vclock_json TEXT NOT NULL,
    timestamp_ms INTEGER NOT NULL,
    status      INTEGER DEFAULT 0, -- 0=PENDING 1=PARTIAL 2=COMMITTED
    created_at  INTEGER DEFAULT (strftime('%s','now'))
  );
  
  CREATE INDEX idx_wal_status ON wal(status, seq_id);
```

### 5.2 崩溃恢复流程

```
Proxy 启动时:
  1. 读取 SQLite WAL，扫描所有 status != COMMITTED 的记录
  2. 按 seq_id 重放到 CRDT Engine（这批操作可能已经在崩溃前写入 Kvrocks
     了，重放是幂等的——LWW-Register 的重写是幂等的，PN-Counter 需要注意去重）
  3. 与每个对端重建 gRPC 连接
  4. 发送 SyncBatch（包含所有待同步的操作）
  5. 对端返回 ACK，标记为 COMMITTED

幂等性保证:
  - String LWW: 重写同一个值 → 幂等 ✅
  - Hash field LWW: 重写同一个 field+value → 幂等 ✅
  - PN-Counter delta: 重放需要去重！
    → 对端维护 received_batch_seq 位点
    → 重发时使用相同 batch_seq，对端根据 seq 去重
```

### 5.3 WAL 清理策略

```
定期清理:
  每隔 poll_interval（如 60 秒）:
    DELETE FROM wal WHERE status = 2 AND created_at < now() - retention_seconds

配置:
  wal_retention_seconds: 3600  （保留 1 小时的 COMMITTED 记录用于故障分析）
  wal_max_size_mb: 512        （硬上限，超限时强制清理最旧的 COMMITTED 记录）
```

---

## 六、对端通信协议

### 6.1 连接模型

```
使用 gRPC 双向流（Bidirectional Streaming）:

service GeoProxy {
  rpc SyncStream(stream SyncBatch) returns (stream SyncAck);
}

建立流程:
  Proxy A ──TCP──→ Proxy B
    ↓
  1. TLS 握手（双向 mTLS 认证）
  2. 发送 Hello { region: "beijing", replica_id: "bj-proxy-01", known_vclock: {...} }
  3. 对端回复 HelloAck { region: "singapore", replica_id: "sg-proxy-01", known_vclock: {...} }
  4. 比较 vclock:
     - 如果对方 vclock 比自己的旧 → 发送追赶数据（catching up）
     - 如果持平 → 进入增量同步模式
  5. 进入稳态: 持续发送增量 SyncBatch，收到 SyncAck
```

### 6.2 心跳与健康检查

```
SyncAck 消息自带心跳功能:
  message SyncAck {
    uint64 last_batch_seq = 1;      // 确认收到的最后批次号
    VectorClock ack_vclock = 2;     // 对端当前 vclock
    int64 server_time_ms = 3;       // 对端时间（用于时钟偏移检测）
  }

超时策略:
  如果在 sync_timeout_ms（默认 5000ms）内未收到 SyncAck:
    → 标记对端为 disconnected
    → 指数退避重连（1s → 2s → 4s → ... → 最大 60s）
```

### 6.3 全量同步（冷启动 / 长时间断连恢复）

```
当 vclock 差距过大时（超过 max_delta_threshold）:

  1. 发起方: FULL_SYNC_REQUEST { region, replica_id, target_keys_pattern }
  2. 响应方:
     - 扫描本地 Kvrocks 中匹配 pattern 的 key
     - 对于每个 key，附上自己的 vclock
     - 分页返回: FULL_SYNC_RESPONSE { page, total_pages, entries[] }
  3. 发起方收到后:
     - entry by entry 做 CRDT merge
     - 与本地数据做 LWW 比较
     - 写入 Kvrocks
     - 不产生新的 WAL 记录（全量同步的 merge 结果就是最终态）
```

---

## 七、配置与部署

### 7.1 配置文件

```yaml
# geoproxy.yaml
proxy:
  listen_addr: "0.0.0.0:6379"    # 对 App 暴露的端口（伪装成 Redis）
  replica_id: "bj-proxy-01"      # 全局唯一实例 ID
  region: "beijing"

kvrocks:
  addr: "127.0.0.1:6666"         # 本地 Kvrocks 地址
  password: ""                   # Kvrocks AUTH 密码
  pool_size: 64                  # 连接池大小

peers:
  - region: "singapore"
    addr: "sg-geoproxy.example.com:16379"  # 对端 Proxy gRPC 地址
    tls: true
    cert_file: "/etc/geoproxy/certs/sg.pem"

sync:
  batch_interval_ms: 10          # 批量打包间隔
  batch_max_entries: 1000        # 每批最大操作数
  sync_timeout_ms: 5000          # 对端超时
  max_delta_threshold: 100000    # 触发全量同步的 vclock 差异阈值

wal:
  engine: "sqlite"
  path: "/var/lib/geoproxy/wal.db"
  retention_seconds: 3600
  max_size_mb: 512

crdt:
  enabled_types: ["string", "hash"]  # 只处理这两类
  lww_clock_skew_ms: 100             # 时钟偏移容忍度
  merge_workers: 4                   # merge 协程数

logging:
  level: "info"
  format: "json"
```

### 7.2 部署拓扑

```
推荐: Proxy 和 App 同机部署（最低延迟）

K8s 部署:
  ┌──────────────── Pod ────────────────┐
  │  ┌──────┐         ┌──────────────┐  │
  │  │ App  │──localhost:6379──→│  Geo Proxy  │  │
  │  │      │←────────────────│  (sidecar)  │  │
  │  └──────┘         └───────┬──────┘  │
  │                           │          │
  ├───────────────────────────┼──────────┤
  │                           ↓          │
  │              localhost:6666          │
  └──────────────────────────────────────┘
                            ↓
              ┌── Kvrocks Service ──┐
              │  Kvrocks Master     │
              │  + Slaves           │
              └─────────────────────┘

非 K8s 部署:
  Proxy 作为独立进程或 systemd service
  App 配 redis_host=localhost, redis_port=6379
```

---

## 八、关键边界与限制

### 8.1 明确不支持的场景

| 场景 | 原因 | 替代方案 |
|------|------|---------|
| 跨地域并发写 List/ZSet/Set | 无 merge 语义 | 路由到主副本 |
| 多 key 事务 (MULTI/EXEC) 跨地域 | 无法保证原子性 | 业务层补偿 |
| WATCH 跨地域 | 乐观锁在不同的 vclock 下无意义 | 使用 String LWW |
| Hash 的 HINCRBY 的跨地域累加 | 当前不支持（复杂度高） | 用单独 String 存计数器 |
| 跨地域的 TTL/EXPIRE 同步 | TTL 是物理时间，跨地域无统一时钟 | App 层管理过期逻辑 |

### 8.2 性能预期

```
延迟增量:
  App → Geo Proxy → Kvrocks: ~0.2ms（localhost）
  对端同步: 取决于网络延迟，通常在 50-300ms（异步，不阻塞 App 写入）

吞吐量:
  在 8 核机器上:
    String SET: ~80K ops/s（含 WAL 写入）
    Hash HSET: ~60K ops/s（需读 field 状态做 merge）
    透传命令: 与直连 Kvrocks 几乎相同

瓶颈:
  SQLite WAL 写入可能成为瓶颈（单文件串行写入）
  → 优化: 批量 commit，每 10ms 或每 1000 条操作 flush 一次
```

### 8.3 一致性模型

```
保证:
  - 最终一致性（Eventual Consistency）— 对端最终会看到所有写入
  - 读己之写（Read Your Writes）— 本地写入立即可见
  - 因果一致性（需 Pending Queue）— 依赖操作按序 apply

不保证:
  - 线性一致性（Linearizability）— 两个地域可能看到不同的顺序
  - 事务性隔离 — SET key1 和 SET key2 之间无原子性保证
```

---

## 九、监控指标

```yaml
metrics:
  # CRDT Engine
  geoproxy_crdt_merge_total{type,region}     # merge 次数
  geoproxy_crdt_conflict_total{type,region}  # 冲突次数（LWW 仲裁数）
  geoproxy_crdt_lag_seconds{region}          # 对端同步延迟
  
  # WAL
  geoproxy_wal_size_bytes                    # WAL 文件大小
  geoproxy_wal_pending_count                 # 待发送记录数
  geoproxy_wal_committed_cleanup_total       # 已清理记录数
  
  # Command Router
  geoproxy_command_total{cmd,type}           # 各命令计数
  geoproxy_command_passthrough_total{cmd}    # 直通命令计数
  
  # Peer Sync
  geoproxy_peer_connected{region}            # 对端连接状态 (0/1)
  geoproxy_peer_sync_batch_total{region}     # 发送批次计数
  geoproxy_peer_sync_bytes_total{region}     # 同步字节数
  geoproxy_peer_reconnect_total{region}      # 重连次数
```

---

## 十、实施路线

```
Phase 1: 基础框架 (4 周)
  ├── Redis RESP 协议解析器
  ├── Command Router（直通逻辑）
  ├── 本地 Kvrocks 连接池
  └── 健康检查 + 基础日志

Phase 2: CRDT Engine (6 周)
  ├── VectorClock 数据结构 + 比较逻辑
  ├── LWW-Register（String）merge
  ├── OR-Map（Hash）merge
  ├── PN-Counter merge
  └── 单元测试（每个场景）

Phase 3: 同步层 (4 周)
  ├── gRPC 双向流
  ├── SyncBatch 协议
  ├── 全量同步（冷启动）
  └── 增量同步（稳态）

Phase 4: WAL (2 周)
  ├── SQLite WAL 实现
  ├── 崩溃恢复逻辑
  └── 定期清理

Phase 5: 生产加固 (4 周)
  ├── 指标 + 监控
  ├── 压测 + 性能优化
  ├── 混沌测试（网络分区、Proxy 崩溃）
  └── 运维文档

总计: 20 周 (约 1 人全职开发 + 1 人测试)
```

---

## 十一、与 Kvrocks 社区的关系

```
短期:
  Geo Proxy 作为独立项目，不依赖 Kvrocks 社区审批
  在 GitHub 独立仓库维护

中期:
  如果积累了一定用户量和生产案例:
    → 在 Kvrocks Discussions 中分享设计和实际效果
    → 收集社区反馈

长期:
  如果 Geo Proxy 被证明是真实需求:
    → 可提案将核心 CRDT 逻辑下沉到 Kvrocks 内核
    → 届时 Geo Proxy 变为轻量级路由层
```

---

> **设计原则总结：**
> 1. 只做 String + Hash — 覆盖 95% 全局可写数据场景
> 2. Kvrocks 零改动 — 降低准入门槛和维护风险
> 3. Proxy WAL 保证不丢操作 — 崩溃也可恢复
> 4. 异步同步不阻塞本地写入 — 性能不受对端延迟影响
> 5. LWW 作为冲突仲裁的兜底 — 简单、可预测、够用
