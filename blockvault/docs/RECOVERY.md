# 卷组恢复点（Volume-Group Recovery Points）

把一个测试应用的**日志卷和数据卷**分别放在同一主机的两个（或更多）BlockVault
存储目录里。升级失败时，运维需要把这一组卷**一起**恢复到升级前的同一时刻，避免
用新版日志打开旧版数据。卷组恢复点就是为这个场景设计的：一次操作冻结分布在多个
存储目录中的一组活跃卷在某一时刻的已提交内容，并可在之后原地整组复原。

## 1. 核心不变量

* **成员固定**：创建恢复点时传入一组 `(存储目录标识, 卷 ID)`，成员必须是**现有活跃
  卷**，且分布在**至少两个不同目录**。恢复点创建后成员集合不可变。
* **同一时刻的已提交内容**：每个成员在该目录的每卷写锁内冻结当前 head root，因此
  冻结点只会落在某次完整写事务之前或之后，绝不会看到半次跨块写。**不要求应用停机，
  也不需要应用自行暂停写入**；创建之后写入照常进行，恢复点内容不随后续写改变。
* **零载荷复制**：恢复点只在成员目录的元数据里登记一行指向现有 root 的锚点
  （`recovery_roots`），与快照同为 O(1)，不复制任何卷载荷，也不逐块扫描整个逻辑
  地址空间。
* **块长期可用**：块按内容寻址且不可变，锚点参与 GC 可达性闭包（与快照锚点同级），
  所以恢复点引用的块在被覆盖、清零、删除普通快照以及垃圾回收之后仍然可用。
* **可重复使用、可并存**：一个恢复点可多次发起恢复；同一卷可以拥有历史上不同的多个
  恢复点，互不影响。

## 2. 参与目录的启动配置

只有启动时显式配置的存储目录才能参与恢复点或被恢复操作触碰，目录标识在请求里以
`store_id` 引用：

```bash
python -m blockvault.cli --store /var/lib/bv/a --peer-dir b=/var/lib/bv/b \
    --peer-dir c=/var/lib/bv/c --host 127.0.0.1 --port 8080
# 也可用环境变量 BLOCKVAULT_PEER_DIRS='b=/var/lib/bv/b,c=/var/lib/bv/c'
```

本进程自己的 `--store` 目录固定以 `store_id="local"` 参与；`--peer-dir` 给出的目录
必须在启动时已存在。请求里出现未配置的 `store_id` 会被 400 拒绝，绝不会在陌生路径
上新建存储。

## 3. 数据布局

组级状态放在协调存储（发起请求的服务器的本地目录）与**每个成员目录**各自的
`recovery-coord/` 下，采用 tmp + fsync + 原子 rename 写 JSON，崩溃原子：

```
<store>/recovery-coord/
├── group.flock                  # 组级串行：建点/删点/发起恢复
├── point-<point_id>/
│   ├── point.flock              # 单恢复点锁（恢复期间禁止删点）
│   └── point.json               # 固定成员、各自冻结 root、目录路径
└── request-<request_id>/
    ├── request.flock            # 单恢复请求串行（跨进程 flock）
    └── request.json             # 状态机、成员暂存 root、错误与完成时间
```

成员目录的 SQLite 增加两张表：

```sql
recovery_roots(point_id, volume_id, root_id, created_at)
  -- 冻结锚点；GC 可达闭包把它和快照锚点同等对待，保护整条父链子图
recovery_switches(request_id, volume_id, state, created_at, updated_at)
  -- state = 'preparing' | 'committed'
  -- 行存在即让该卷对新请求返回 503 + Retry-After（切换窗口）
```

恢复点与请求描述符会**镜像写入每个成员目录**的 `recovery-coord/`。这样即使只承载
某个成员、并不了解整组拓扑的服务器重启，也能凭本地的 switch 行继续维持切换窗口，
而不会把一个它无法解析的外协调者请求误判失败。

## 4. 创建恢复点

`POST /api/v1/recovery-points`，body：

```json
{
  "point_id": "upgrade-2026-12-01",
  "members": [
    {"store_id": "local", "volume_id": "<日志卷ID>"},
    {"store_id": "b",     "volume_id": "<数据卷ID>"}
  ]
}
```

* `point_id` 可省略，由服务端生成；成员去重、至少跨两个目录、目录标识与卷 ID 合法性
  都会校验。
* 服务端按 `(目录路径, 卷 ID)` 稳定排序后，依次在每个成员目录取**每卷资格 flock**
  （与在线迁移/删除共用同一把锁），在写锁内登记锚点。任一成员失败则回滚已登记锚点，
  不产生半成品恢复点。
* 恢复点可通过 `GET /api/v1/recovery-points` 与
  `GET /api/v1/recovery-points/{point_id}` 查询；删除见第 8 节。

## 5. 恢复请求的状态机与原地复原

恢复以**请求**为单位，请求 ID 与某个恢复点绑定：

```
preparing ──► flipping ──► completed
   │             │
   └─► failed    └─（崩溃后凭持久状态继续，不落 failed）
```

### 5.1 preparing：先全部静默并核验，再动任何 head

对每个成员（同样按稳定排序）：

1. 取每卷资格 flock，并写入持久 `recovery_switches` 行（`preparing`）。**从此刻起该卷
   的新请求收到 503 + `Retry-After: 1`**；其他卷继续正常服务。
2. 检查卷仍然存在且活跃：已删除、已迁走（`migrated`）、隐藏迁移副本（`migrating`）或
   存在进行中的迁移，都会让**整组**恢复失败。
3. 核对恢复点锚点仍在，并把锚点沿 root 父链解析出的**有效内容**（显式 zero 墓碑也
   包含）物化进一个私有的、暂不被任何 head 引用的暂存 root，同时逐个核验引用到的块
   本地存在且 sha256 匹配。**缺失或损坏即整组失败**。

只有**所有成员**都通过静默与核验，请求才持久进入 `flipping`；此前没有任何卷 head
改变，失败时清理暂存 root 并解除静默，卷内容与失败前逐字节相同。

### 5.2 flipping：逐成员原子翻转 head

每个成员用**一个 SQLite 事务**把卷 head 指向已核验的暂存 root：

* 原地复原字节内容，**稀疏区（隐式零）与已清零块（显式 zero 墓碑）都还原**；
* 卷 ID、名称、容量、已有快照、克隆以及其他卷一律不变；
* 暂存 root 自包含（`parent='__empty__'`），翻转只是改 head 指针，不复制载荷；
* 每翻完一个成员把 switch 行置为 `committed`，全部完成后 `_finalize` 统一清除 switch
  行并把请求置为 `completed`。

### 5.3 为什么多进程也不会放出“半新半旧”的内容

* 成员的静默由**持久 switch 行**承载，而非内存态。即使负责恢复的进程被 SIGKILL，
  内核释放 flock 后，switch 行仍在；任何 web 进程上该卷的新请求都继续得到 503，不可能
  出现一部分成员开放旧内容、另一部分已开放恢复内容的混合态。
* 重启后协调服务器的 `recover()` 依据持久描述符续跑同一请求：`preparing` 中断则重新
  静默/核验（暂存 root 重建是幂等的），`flipping` 中断则只补翻剩余成员。分别发出的
  请求可以跨越这次切换，最终都到达同一完成态。
* 资格 flock 与迁移/删除共用：组成员的迁移切换、卷删除与组恢复争用时，**先取得资格的
  一方继续，另一方收到 409 冲突**。

## 6. 幂等、并发与重试

* **请求 ID 绑定一个恢复点**：同一 `request_id` 重发返回原请求，不能改绑别的恢复点。
* **已完成请求的重试返回原结果**，并保留恢复之后应用已确认的新写——重试时若 head 已
  指向该暂存 root，则跳过翻转，绝不覆盖新写。
* **涉及同一成员的恢复请求并发执行会被拒绝（409）**；成员互不相交的请求可并存。
* 进行中的恢复会锁定所用恢复点，`DELETE` 返回 409。
* 切换窗口内成员 IO 返回：

```json
{
  "error": "RecoveryUnavailable",
  "detail": "volume ... is being group-restored (request_id=...); retry shortly",
  "request_id": "rr-1"
}
```

  响应带 `Retry-After: 1`，客户端稍后重试即可；非成员卷不受影响。

## 7. 与垃圾回收的互动

* 建点登记的 `recovery_roots` 锚点进入 GC 可达闭包，其冻结 root 的整条父链与引用块都
  被保留，覆盖、写零、删除普通快照、DAG 压缩都不会回收这些块。
* 恢复暂存 root 在 `preparing` 阶段不被任何 head 引用，但它引用的块全部由恢复点锚点
  保护，因此暂存期间 GC 也安全；崩溃留下的暂存 root 是普通无引用元数据，由后续 GC 回收。
* 翻转后旧 head 的私有历史按既有 DAG 压缩规则正常回收。

## 8. 删除恢复点与块释放

`DELETE /api/v1/recovery-points/{point_id}`：

* 若存在引用该点的进行中（非终态）恢复请求，返回 409；
* 否则删除所有成员目录上的锚点与镜像描述符。此后**仅由该恢复点保留的块**在下次 GC 时
  按普通可达性规则释放；仍被活卷 head、快照或其他恢复点引用的块不受影响。

## 9. HTTP 接口一览

前缀 `/api/v1`：

| 方法 | 路径 | 说明 |
|------|------|------|
| POST | `/recovery-points` | 创建恢复点（201），body 含 `members` 与可选 `point_id` |
| GET  | `/recovery-points` | 列出恢复点 |
| GET  | `/recovery-points/{pid}` | 查询单个恢复点及其固定成员 |
| DELETE | `/recovery-points/{pid}` | 删除恢复点（204），进行中恢复引用时 409 |
| POST | `/recovery-points/{pid}/restores` | 发起恢复（202），body 可选 `request_id` |
| GET  | `/recovery-requests` | 列出恢复请求 |
| GET  | `/recovery-requests/{rid}` | 查询请求状态/错误/成员 |
| POST | `/recovery-requests/{rid}/continue` | 显式续跑（完成态返回原结果） |

请求状态：`preparing | flipping | completed | failed`，响应里的 `done` 在终态为 true。

## 10. 项目配额对整组恢复的影响

恢复按**每个存储目录、每个项目的整批净变化**判定额度，而不是逐卷判断：

* `preparing` 阶段在所有成员静默并核验通过后、任何 head 翻转之前，对每个 `(目录, 项目)`
  汇总该组中归属该项目的成员恢复后将**新增**的不同块字节数（恢复点里有、当前 head 已不
  再计费的块；净减少的成员只释放额度）。汇总值通过 `quota_reservations`
  （`kind='recovery'`）一次性预留。
* 任一目录的任一项目额度不足，整组恢复落为 `failed`：不翻转任何 head，全部成员保留原
  内容与用量，预留与静默标记一并撤回，成员卷重新可服务。额度恢复后用新的恢复请求（或在
  允许时续跑）即可完成。
* 预留是持久的：进入 `flipping` 后即使进程被 SIGKILL，续跑沿用同一获准结果，逐成员在
  预留保护下结算台账；切换期间其他写与该项目的上限调整不能占用预留（改上限收到
  `503 + Retry-After`），但**其他项目仍可正常服务**。全部成员翻转完成后统一删除预留。
* 恢复点锚点本身不计费：仅由恢复点保留的块在恢复前不占项目额度，恢复使其重新成为 head
  的可读内容时才计入。

## 11. 崩溃恢复对账（启动时 `recover()`）

1. 清理本存储上的孤儿 switch 行（请求描述符已不存在者），避免卷被永久静默；
2. 对每个非终态请求，**仅当本服务器的目录配置能解析全部成员时**才驱动状态机
   （`_can_drive`）；只承载单个成员的被动主机只维持 switch 准入，不驱动外组请求；
3. `preparing` 失败且未翻转任何 head 时持久落为 `failed` 并解除静默；`flipping` 阶段的
   异常不改变持久状态，靠同一请求 ID 续跑补齐。
