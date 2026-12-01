# 存储格式与一致性语义

## 1. 目录布局

```
<store>/
├── meta.sqlite          # 仅元数据（WAL 模式：meta.sqlite-wal / -shm）
├── blocks/
│   └── xx/
│       └── <64 位 sha256 hex>     # 不可变块载荷，按哈希前两字节分桶
├── tmp/
│   ├── <rid>-staging-<hash>-<uuid> # 写事务的暂存文件，rename 后进入 blocks/
│   │                                # （按 '-' 切分后第 3 段为哈希，供 tmp 回收识别）
│   └── migration/                # 在线迁移的暂存文件（独立回收，见 MIGRATION.md）
├── trash/
│   └── <hash>-<uuid>             # GC 摘除、待 unlink 的块
├── locks/
│   ├── vol-<vid>.lock            # 每卷写/快照排他锁
│   ├── reader-<rid>.lock         # 租约存活探测锁（持有者保持 flock）
│   └── block-<hash>.lock         # 每块读共享 / GC 排他锁
├── gc.lock                       # 全局 GC 单实例锁
├── migration-coord/              # 仅源端：在线迁移的协调状态（见 MIGRATION.md）
│   ├── source.flock
│   ├── target.flock
│   └── job-<request_id>/
│       ├── job.flock
│       ├── state.json
│       └── cancel.flag           # 协作式取消标记（无锁，块边界轮询）
└── recovery-coord/               # 卷组恢复点协调状态（见 RECOVERY.md），镜像到每个成员目录
    ├── group.flock               # 组级串行：建点/删点/发起恢复
    ├── point-<point_id>/
    │   ├── point.flock           # 单恢复点锁（恢复期间禁止删点）
    │   └── point.json            # 固定成员、各自冻结 root、目录路径
    └── request-<request_id>/
        ├── request.flock         # 单恢复请求串行（跨进程 flock）
        └── request.json          # preparing/flipping/completed/failed 状态机
```

块大小在创建卷时固定（64B ~ 1MiB），卷长必须是块大小的整数倍。全零块不产生
块文件。

## 2. SQLite 元数据 schema

```sql
schema_meta(key, value)
volumes(id, name, block_size, size, state, head_root_id, created_at, deleted_at, project)
  -- 活跃卷名唯一（部分唯一索引）；
  -- state = 'active' | 'deleted' | 'migrating' | 'migrated'
  --   migrating: 目标端隐藏的迁移半成品，常规接口不可见
  --   migrated : 源端切换后已迁出的卷，旧地址请求返回 503 + 新位置
  -- project: 计费项目，随卷终身不变；v1 旧数据回填为不设限的 'default'
snapshots(id, volume_id, root_id, state, created_at, deleted_at, project)
  -- state = 'active' | 'deleted'；root_id 是冻结的版本；project 沿用源卷
roots(id, volume_id, parent_id, created_at)
  -- 版本 DAG 节点；parent_id 指向上一版本，根为共享锚点 '__empty__'
entries(root_id, lba, state, hash)
  -- PRIMARY KEY(root_id, lba)；state = 'data' | 'zero'
  -- data: hash 为块内容的 sha256；zero: 显式零墓碑，hash 为空串
readers(id, lease_kind, created_at)      -- 'read' | 'write' | 'migration' 租约
pins(reader_id, hash)                    -- 写暂存期间对块的保护
migration_pins(request_id, hash, created_at)
  -- 在线迁移暂存块的持久保护；发布前块只由此锚定，GC 不可回收
recovery_roots(point_id, volume_id, root_id, created_at)
  -- 卷组恢复点锚点；与活跃快照同级进入 GC 可达闭包，保护冻结 root 的整条父链，
  -- 因此恢复点引用的块在覆盖/清零/删除普通快照/GC 后仍可用
recovery_switches(request_id, volume_id, state, created_at, updated_at)
  -- state='preparing'|'committed'；行存在即让该卷在恢复切换窗口对新请求返回 503，
  -- 由持久行（非内存态）承载，故进程被 SIGKILL 后多进程也不会放出半新半旧内容
projects(name, quota_bytes, created_at, updated_at)
  -- 项目配额（schema v2）；quota_bytes 为 NULL 表示不设限；'default' 永不设限
project_usage(project, block_hash, block_size, refcount)
  -- 每项目的即时计费台账：一行 = 该项目内一个不同非零内容块及其计费引用数。
  -- 计费视图仅含活跃卷 head 与仍可用的普通快照 root；同项目内共享只增 refcount，
  -- refcount 归零即删行并立即释放额度，与 GC 是否回收磁盘文件无关。
quota_reservations(request_id, project, kind, bytes, created_at)
  -- kind='migration'|'recovery'；一次切换获准的净增量额度。行是持久准入标记：
  -- 存在期间普通写与上限调整都不能占用该预留，进程崩溃后续跑沿用同一校验结果。
gc_jobs(id, started_at, finished_at, reaped, detail)
```

### 项目计费台账（project_usage）的维护纪律

* **只增量维护，热路径不做全量扫描。** 普通写/discard 只访问变动块的哈希与该项目的
  台账/预留行：先解析受影响 lba 的旧有效内容，再按 `_head_billing_delta` 计算本 head
  视图真正停止/开始暴露的哈希（同内容仍在未变动 lba 可读时不计增删），最后在**同一个
  SQLite 事务**内改台账、做额度校验、翻转 head。超限抛 `QuotaExceeded` 触发回滚，字节与
  计费同时保持原值。
* **结构性操作按视图整体结算。** 建快照、删快照、克隆、删卷、迁移发布/迁出、卷组恢复
  翻转会对相关 root 做一次有效内容（nearest-first）结算，但都只触及该视图与项目台账，
  不扫描项目下的全部卷/快照，也不扫卷的逻辑地址空间。
* **恢复点/迁移/租约不进台账。** `recovery_roots` 锚点、`migration_pins`、读/写 `pins`
  仅参与 GC 可达闭包，保证块文件存活，但不产生计费引用；因此“运维恢复点、暂存或在途读
  保留的块不占项目额度”。
* **v1 -> v2 升级**在一个事务内由当前全部计费视图重建整张台账，并把旧卷/快照归入
  `default` 项目；此后运行期始终增量维护，可由 `verify_project_ledger()` 对账。
* **切换预留防超卖。** 迁移切换、卷组恢复在任何内容移动前先按目标目录/项目的净增量写入
  `quota_reservations`；普通写的额度判断把 `used + 其它预留 + 本次新增` 与上限比较，
  多 web 进程由 SQLite 写事务串行化，故竞争额度不会超卖；切换发布或撤回时删除预留。

连接参数：`journal_mode=WAL`、`synchronous=FULL`、`busy_timeout=30s`、
`foreign_keys=ON`，应用层显式 `BEGIN IMMEDIATE` / `COMMIT`。

### 读解析（root 链）
对 `(head_root_id, lba)`，从当前 root 沿 `parent_id` 向上，第一个定义了该 lba
的 entry 生效；整条链都没有则视为隐式零。`state='zero'` 的 entry 是显式墓碑，
解析到此停止，父层同 lba 的数据被遮蔽。

## 3. 写事务的原子性与持久性

一次（可能跨多块的）写入在**单个 SQLite 事务**内完成：

1. `BEGIN IMMEDIATE`，取每卷排他 `flock`（跨进程串行化同卷写者与快照）。
2. 解析受影响 lba 的旧内容（部分块改写时读出旧块并在内存合并）。
3. 对每个新内容块：
   * 全零 -> 记 `zero` entry，不写文件；
   * 否则计算 sha256，若 `blocks/` 中不存在，则写 `tmp/` → `fsync` →
     原子 `rename` 到 `blocks/xx/<hash>` → `fsync` 目录，并在 pins 表登记保护。
4. 插入新 root（parent = 旧 head）与全部新 entries，翻转 `volumes.head_root_id`，
   解除暂存 pin，`COMMIT`。

**顺序保证**：块文件及其目录项在元数据提交前已落盘，因此提交后任何被引用的块
都已崩溃安全。元数据 commit 使整次写同时可见；崩溃在 commit 之前则整次写不可见
（暂存文件成为垃圾，由 GC/启动对账回收）。SQLite WAL + FULL sync 保证已提交事务
不丢。

## 4. 快照与克隆

* **快照**：在卷锁内把当前 `head_root_id`（空卷用 `'__empty__'` 锚点）写入
  `snapshots`，与写事务互斥，故只可能落在完整写事务的前/后。
* **克隆**：插入一个新的空 root，其 `parent_id` = 快照的 `root_id`，并建一个
  head 指向它的新卷。不复制任何块；读解析自然穿过父链得到快照内容。克隆之后的
  写只在克隆自己的新 root 上追加 entries，原卷与兄弟克隆互不影响。
* **discard**：插入一个含若干 `zero` 墓碑 entry 的新 root，遮蔽整条父链。

## 5. 可达性与垃圾回收

### 5.1 可达 root 闭包
* 每个**活跃快照**的 root 是锚点，其完整父链子图全部保留（克隆随时可能基于它）。
* 每个**活跃卷**只保留当前 `head_root_id` 本身；head 之上、又不在任何锚点子图
  内的版本是无锚点的**私有历史**，可以删除。
* 共享锚点 `'__empty__'` 永远保留。

### 5.2 root DAG 压缩（删除私有历史但不改变读语义）
设 root `C` 存活，而其父链经过若干将被删除的 root `D1, D2, ...`：

1. 从 `C` 的直接父开始向上遍历死链（最近的祖先优先）；
2. 对每个死 root 的每个 lba，只有当 `C` 当前未定义该 lba 时，才把该 entry
   物化（复制）到 `C`——`C` 自身及更近祖先的条目始终遮蔽更远祖先；
3. 把 `C.parent_id` 重指到链上第一个存活祖先；链走到底则指向 `'__empty__'`，
   保证不存在悬挂的 NULL 父指针；
4. 最后删除所有死 root 及其 entries。

压缩后对 `C` 的任意 lba 解析结果与压缩前逐字节相同。块哈希随后重新计算可达集。

### 5.3 块文件回收
对每个在磁盘上但不在可达哈希集内的块：

1. 尝试非阻塞获取该块的排他 `flock`；被读线程持有共享锁则跳过（计 busy）。
2. 在排他锁内**复查 entries 表**：若该内容寻址块仍被任何 entry 引用（例如并发
   写新引用了相同内容），跳过（计 referenced）。
3. 否则 `rename` 到 `trash/`（fsync 两个目录）再 `unlink`，真正释放数据文件。

内容寻址 + 不可变块意味着：读即使在无锁窗口遇到文件消失，重试解析也只会得到
另一个现存块或显式零，绝不会读到陈旧或撕裂数据。

### 5.4 读屏障（在途读完成保证）
GC 对 root DAG 的压缩会改写父指针，而一个已经开始的读必须能完成——即使其卷在
读取过程中被删除。为此设置一把独立于 SQLite 的进程级 `flock`（
`locks/read-barrier.lock`）：

* 每次读在**共享锁**内完成「只读事务解析 + 打开所需块文件」全过程，多个读并发；
* GC 仅在其元数据压缩事务期间持有该锁的**排他锁**，等待所有在途读结束，并在这
  个很短的窗口内阻止新读进入压缩；块文件的物理回收仍逐块加锁，读随即恢复。

该屏障是纯 `flock`，不经过 SQLite 写锁，因此不阻塞写者；GC 的外层 `gc.lock`
与读屏障是两把不同的锁，且每条 GC 路径只获取一次 `gc.lock`（见 5.5），避免同
进程多 fd 对同一文件 `flock` 自死锁。

### 5.5 租约与强杀
* 写租约在 `locks/reader-<rid>.lock` 上保持排他 flock；进程被 SIGKILL 后锁由
  内核自动释放。GC 通过能否再次获取该锁判断租约死活，清理其 readers/pins 行。
* `tmp/` 中无存活写者持有的暂存文件、`trash/` 中遗留文件，在 GC 与启动
  `reconcile()` 中回收；因此回收可在重启后继续，不需要删除标记常驻。

## 6. 多进程

* 多个 web 进程打开同一目录、各自持有 SQLite 连接；WAL 允许多读单写，
  `busy_timeout` 处理瞬时写竞争。
* 每卷 `flock` 保证同卷写/快照跨进程串行；全局 `gc.lock` 保证 GC 单实例。
* 后台 GC 线程在每个进程内都可运行，但只有抢到 `gc.lock` 的进程实际回收。
* 锁的获取必须遵循「一把锁一个 fd」：后台调度器以非阻塞方式拿到 `gc.lock`
  后调用无锁内核 `_gc_locked()`，HTTP 触发的 `gc()` 则自行加锁后进入同一内核。
  绝不能在已持有 `gc.lock` 的同一进程里用**另一个 fd** 再次 `flock` 同一文件——
  Linux 会把它当作冲突而永久阻塞（同进程自死锁）。读屏障锁同理，读只取共享、
  GC 只取排他，互不嵌套第二把同名锁。

## 7. 崩溃恢复对账（启动时 `reconcile()`）

1. 清除锁已释放的死租约及其 pins；
2. 删除 `tmp/` 中无存活写者的暂存文件（不含 `tmp/migration/` 子目录）；
3. 清理 `tmp/migration/` 中既无 `migration_pins` 保护、又不被任何 entry 引用的
   孤儿迁移暂存文件；
4. 清空 `trash/` 中上次中断回收的残留；
5. 元数据由 SQLite WAL 自动恢复到最后一个已提交事务；
6. `verify()` 可随时核对每个可达块存在且 sha256 匹配，确保克隆不会悬挂到
   不存在的块。

## 8. 在线迁移相关的回收不变量

* 目标端隐藏卷（`state='migrating'`）在发布前不产生 entry，其暂存块仅由
  `migration_pins` 锚定。GC 的可达闭包把 migration pin 并入保护集合，逐块回收前
  也复查该表，因此迁移仍需的块不会被回收；取消或发布（同事务删除 pin）后不再使用
  的块才按普通可达性规则释放。
* 迁移暂存文件位于独立的 `tmp/migration/`，常规写暂存回收不扫描它；其专用回收只
  删除无 pin、无引用的孤儿文件，杜绝 GC 在 `rename` 前误删在途载荷的竞态。
* 源端迁移中的块由迁移读租约的 `pins` 保护；卷切换为 `migrated` 后，其私有历史
  按第 5 节 DAG 压缩正常回收，活跃快照锚点与其块继续保留。
* 完整的在线迁移协议、状态机与崩溃/取消语义见 [`MIGRATION.md`](MIGRATION.md)。

## 9. 卷组恢复相关的回收不变量

* `recovery_roots` 锚点与活跃快照锚点在可达闭包中同级：其冻结 root 的整条父链与
  引用块都被保留，覆盖、写零、删除普通快照、DAG 压缩都不会回收恢复点需要的块。
* 恢复在 `preparing` 阶段物化的暂存 root 不被任何 head 引用，但其块全部由恢复点锚点
  保护；崩溃遗留的暂存 root 是普通无引用元数据，由后续 GC 回收。
* 恢复翻转后旧 head 的私有历史按第 5 节规则正常压缩；删除恢复点（移除锚点）后，仅由
  该点保留的块才成为可达性之外的垃圾并在下次 GC 释放。
* 完整的卷组恢复协议、状态机、切换窗口与跨进程崩溃语义见 [`RECOVERY.md`](RECOVERY.md)。
