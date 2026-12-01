# HTTP 接口

所有接口前缀 `/api/v1`。除块读写的写体外，请求/响应体均为 JSON。
块数据读写使用原始二进制（`application/octet-stream`），字节偏移通过 query
参数传递，避免对二进制载荷做编码。

错误响应统一为：

```json
{ "error": "NotFound|Conflict|BadRequest|MigrationUnavailable|RecoveryUnavailable", "detail": "..." }
```

| 含义               | HTTP 状态码 |
|--------------------|-------------|
| 参数/越界错误       | 400         |
| 对象不存在或已删除  | 404         |
| 名称冲突等          | 409         |
| 卷切换中/已迁出     | 503（带 `Retry-After` 与新位置） |
| 组恢复切换窗口      | 503（带 `Retry-After` 与 request_id） |

## 健康与运维

### `GET /health`
返回 `{"status":"ok"}`。

### `GET /api/v1/stats`
返回计数：活跃卷/快照数、root 数、entry 数、活跃租约数，以及 `blocks/`、
`tmp/`、`trash/` 中的文件数。

### `POST /api/v1/gc`
同步执行一次垃圾回收，返回报告：

```json
{
  "scanned": 12, "unreachable": 4, "reaped": 3, "busy": 1,
  "pinned": 0, "stale_readers": 0, "stale_leases": 0,
  "tmp_reaped": 1, "trash_reaped": 0
}
```

### `GET /api/v1/verify`
对所有可达 entry 引用的块做存在性 + sha256 校验：

```json
{ "ok": true, "reachable_blocks": 8, "missing": [], "corrupt": [] }
```

## 卷 Volumes

### `POST /api/v1/volumes` （201）
```json
{ "name": "vol1", "size": 65536, "block_size": 4096 }
```
* `size` 必须是 `block_size` 的整数倍；块大小范围 64B ~ 1MiB。
* 活跃卷名称唯一；删除后名称可复用。
* 返回卷对象（含 `id`、`head_root_id` 等）。

### `GET /api/v1/volumes`
列出所有活跃卷。

### `GET /api/v1/volumes/{vid}`
获取单个卷；已删除返回 404。

### `DELETE /api/v1/volumes/{vid}` （204）
删除卷。其快照仍可用于克隆；已存在的克隆内容不受任何影响。对该卷的新请求
一律 404，已经开始的读可以完成。

## 块 IO

### `GET /api/v1/volumes/{vid}/blocks?offset=<int>&length=<int>`
按字节偏移读取，返回原始字节。未写区域为零字节；越界返回 400。

### `PUT /api/v1/volumes/{vid}/blocks?offset=<int>`
请求体为原始字节，从 `offset` 开始写入，可跨任意多个块。整个写入是一个原子
事务：要么所有块的新版本一起可见，要么完全不可见。响应 `{"written": <n>}`。
越界返回 400；单请求体上限 64MiB。

### `POST /api/v1/volumes/{vid}/discard`
```json
{ "offset": 0, "length": 4096 }
```
`offset` 与 `length` 必须按块对齐。把该整块范围重置为零，并写入显式零墓碑，
**遮蔽父层**——即使克隆的父快照里有数据，discard 后也只会读到零。

## 快照 Snapshots

### `POST /api/v1/volumes/{vid}/snapshots` （201）
在当前已提交状态上创建只读快照，O(1)。返回快照对象（含冻结的 `root_id`）。
快照必然对应某次完整写事务之前或之后的状态。

### `GET /api/v1/snapshots[?volume_id=<vid>]`
列出活跃快照（可按卷过滤）。

### `GET /api/v1/snapshots/{sid}`
获取快照；已删除返回 404。

### `DELETE /api/v1/snapshots/{sid}` （204）
删除快照。**不需要**先删除其克隆：克隆通过自身 root 的父链继续保持内容，
GC 只回收真正无任何对象依赖的块。

## 克隆 Clones

### `POST /api/v1/snapshots/{sid}/clone` （201）
```json
{ "name": "clone1" }
```
从快照创建独立可写卷。创建过程不复制载荷，克隆与快照、兄弟克隆之间共享底层
块；此后任一方的写入互不影响（copy-on-write）。克隆的块大小/卷长与源卷一致。

## 在线卷迁移 Migrations

在同一主机的两个存储目录之间后台迁移一个活跃卷；目标端接管原卷 ID、名称、大小与
内容，源端旧地址在切换后明确告知新位置。完整语义见 [`MIGRATION.md`](MIGRATION.md)。

### `POST /api/v1/migrations` （202）
```json
{ "volume_id": "<vid>", "target_store": "/abs/path/to/target-store",
  "request_id": "可选，自定义幂等 ID" }
```
* `target_store` 必须是已存在的、与源不同的存储目录。
* 目标端已有相同卷 ID 或相同卷名（含隐藏半成品）时返回 409，原卷与目标端已有数据
  都保留。
* 不传 `request_id` 时服务端生成；**相同 `request_id` 重试是幂等的**：不会创建第二个
  卷，也不会覆盖接管后在目标端写入的内容。
* 搬运在后台进行，立即返回作业状态（`done=false`），通过进度接口轮询。

### `GET /api/v1/migrations`
列出本存储上的全部迁移作业。

### `GET /api/v1/migrations/{rid}`
查询单个作业，字段含 `state`（`initializing|copying|cutover|completed|cancelled|
failed`）、`blocks_total/copied/verified`、`bytes_total/copied`、`error`、
`new_location`、`done`。

### `POST /api/v1/migrations/{rid}/cancel`
切换前取消：源卷继续服务，目标端隐藏卷被删除、不残留可访问卷。已进入 `cutover`
或已完成时返回 409。

### `POST /api/v1/migrations/{rid}/continue`
对 `failed` 作业继续执行，复用全部已校验块，不重传未变化的载荷。

### 旧地址行为（503 与重定向）
* `cutover` 窗口内，该卷的块读写/discard/快照返回 503，带 `Retry-After: 1`，提示
  客户端稍后重试；
* `completed` 后，对源端旧地址的该卷请求返回 503，并在 JSON 中明确给出新位置：

```json
{
  "error": "MigrationUnavailable",
  "detail": "volume ... has migrated to store /data/tgt ...; re-issue ...",
  "request_id": "r1", "state": "completed",
  "volume_id": "<原卷ID>", "new_location": "/data/tgt"
}
```

## 卷组恢复点 Recovery Points

把分布在**至少两个**已配置存储目录中的现有活跃卷冻结成一个恢复点，并可之后原地整组
复原。完整语义与崩溃/并发论证见 [`RECOVERY.md`](RECOVERY.md)。参与目录在服务启动时
通过 `--peer-dir 'store_id=/abs/path'`（或环境变量 `BLOCKVAULT_PEER_DIRS`）配置，本进程
的 `--store` 目录固定以 `store_id="local"` 参与。

### `POST /api/v1/recovery-points` （201）
```json
{
  "point_id": "upgrade-1",
  "members": [
    {"store_id": "local", "volume_id": "<vid-a>"},
    {"store_id": "b", "volume_id": "<vid-b>"}
  ]
}
```
* `point_id` 可省略；成员必须去重、跨至少两个目录、卷均为现有活跃卷，否则 400/404/409。
* 冻结在每卷写锁内取当前 head root，O(1) 且不复制载荷；应用无需停机或暂停写入。
* 返回恢复点对象，含固定成员列表与每个成员冻结的 `root_id`。

### `GET /api/v1/recovery-points[?]` / `GET /api/v1/recovery-points/{pid}`
列出或查询恢复点。响应含 `point_id`、`created_at`、`member_count`、`members`。

### `DELETE /api/v1/recovery-points/{pid}` （204）
删除恢复点及其在各成员目录的锚点；有进行中恢复引用时返回 409。删除后仅由该点保留的
块在下次 GC 时释放。

### `POST /api/v1/recovery-points/{pid}/restores` （202）
```json
{ "request_id": "可选，自定义幂等 ID" }
```
发起绑定该恢复点的整组恢复请求，立即返回请求状态（`done=false`），通过请求接口轮询。
请求状态机为 `preparing | flipping | completed | failed`。整组先全部静默并核验（成员
被删/迁走、块缺失或损坏则整组 `failed`，无成员 head 改变），再逐成员原子翻转 head。

### `GET /api/v1/recovery-requests` / `GET /api/v1/recovery-requests/{rid}`
列出/查询恢复请求，字段含 `state`、`done`、`point_id`、`error`、`finished_at`、`members`。
已完成请求用同一 `request_id` 重试返回原结果，并保留恢复之后已确认的新写。

### `POST /api/v1/recovery-requests/{rid}/continue` （202）
显式续跑；完成态返回原结果，非终态由协调服务器重新驱动，复用全部已核验步骤。

### 切换窗口行为（503）
恢复静默期间，成员卷的块读写/discard/快照返回 503，带 `Retry-After: 1`：

```json
{
  "error": "RecoveryUnavailable",
  "detail": "volume ... is being group-restored (request_id=rr-1); retry shortly",
  "request_id": "rr-1"
}
```

非成员卷继续服务；切换窗口内分别发出的请求可跨越切换，最终到达同一完成态。

## 并发与一致性提示

* 同一卷的写与快照由服务端每卷排他锁串行化，跨多个 web 进程同样生效（`flock`）。
* 读不阻塞写、写不阻塞读（SQLite WAL）；读在一个只读事务的一致快照上解析映射。
* 后台 GC 默认每 30 秒尝试一次（`--gc-interval`，0 关闭）；多进程同时运行时，
  全局 GC 锁保证只有一个回收者实际执行。
