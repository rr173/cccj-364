# HTTP 接口

所有接口前缀 `/api/v1`。除块读写的写体外，请求/响应体均为 JSON。
块数据读写使用原始二进制（`application/octet-stream`），字节偏移通过 query
参数传递，避免对二进制载荷做编码。

错误响应统一为：

```json
{ "error": "NotFound|Conflict|BadRequest", "detail": "..." }
```

| 含义               | HTTP 状态码 |
|--------------------|-------------|
| 参数/越界错误       | 400         |
| 对象不存在或已删除  | 404         |
| 名称冲突等          | 409         |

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

## 并发与一致性提示

* 同一卷的写与快照由服务端每卷排他锁串行化，跨多个 web 进程同样生效（`flock`）。
* 读不阻塞写、写不阻塞读（SQLite WAL）；读在一个只读事务的一致快照上解析映射。
* 后台 GC 默认每 30 秒尝试一次（`--gc-interval`，0 关闭）；多进程同时运行时，
  全局 GC 锁保证只有一个回收者实际执行。
