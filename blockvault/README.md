# blockvault — 本地 CoW 块卷服务

一个用 Python 实现的本地块卷（block volume）服务：FastAPI 提供 HTTP 接口，SQLite
只存元数据，真实块数据放在普通文件中，**不依赖任何现成的虚拟磁盘或快照工具**。

卷由固定大小的逻辑块组成，支持按字节偏移读写；一次写入可跨多个块，并且
**全成或全败**。未写区域读零，越界访问被拒绝。支持任意时刻创建只读快照、从快照
O(1) 创建独立可写克隆、按整块 discard 遮蔽父层，以及真正释放磁盘空间的垃圾回收。
还支持把活跃卷**在线迁移**到同一主机上另一个存储目录：源端在搬运期间持续服务，
切换后目标端接管原卷 ID/名称/大小/内容，旧地址明确告知新位置（见
[`docs/MIGRATION.md`](docs/MIGRATION.md)）。此外支持**卷组恢复点**：把分布在至少两个
存储目录中的一组活跃卷在同一时刻冻结，升级失败时整组原地复原，成员在恢复期间短暂
静默、其他卷继续服务，且恢复可跨进程崩溃续跑（见
[`docs/RECOVERY.md`](docs/RECOVERY.md)）。最后支持**按目录的项目配额**：运维可按存储
目录设置项目字节上限并查询上限与已用量，建卷指定项目、快照与克隆沿用，配额按不同非零
内容块计费、同项目内天然去重，并约束在线迁移与整组恢复（见
[`docs/API.md`](docs/API.md) 与 [`docs/STORAGE_FORMAT.md`](docs/STORAGE_FORMAT.md)）。

## 为什么能做到这些（核心设计）

* **内容寻址块存储**：每个块以 `sha256(块内容)` 命名，存于 `blocks/xx/<hash>`。
  相同内容只存一份，天然去重；块文件一旦写入即不可变。全零块不落盘。
* **版本即 root**：每次写产生一个新的不可变 root（版本），通过 `parent_id` 连成
  链；读操作沿链解析每个逻辑块（lba），最近的条目生效。
* **快照 = 冻结当前 root id**，O(1) 完成。**克隆 = 新建一个 parent 指向快照 root
  的空 root**，不复制任何载荷；克隆起始内容与快照逐字节相同。
* **零即墓碑**：discard（或写全零块）写入 `state='zero'` 的显式条目，读解析到
  此即停止，因此父层数据不会重新出现。
* **原子跨块写**：一次写的所有新 root 条目 + head 翻转在**单个 SQLite 事务**里
  提交。快照因此只能落在某次完整写事务之前或之后，绝不会看到半次写。
* **崩溃安全**：块文件先写 `tmp/` → fsync → 原子 rename 进 `blocks/` → fsync
  目录，**然后**才提交引用它的元数据事务（WAL + `synchronous=FULL`）。已确认的写
  不会丢；未确认的写只能整次出现或整次不出现。
* **真正的 GC**：基于可达性闭包分析（活卷 head + 活快照 root 的父链子图），对
  无锚点的私有历史 root 做 **DAG 压缩**——把仍被存活 root 需要的条目物化进存活
  root、重指 parent，再删除死 root 与无引用块文件。删除父卷/父快照**不要求**先
  删克隆。
* **多进程共享同一目录**：SQLite WAL 多连接 + 每卷 `flock` 串行化写者/快照，
  GC 用全局 `flock` 保证同一时刻只有一个回收者。读在只读事务的一致快照上解析，
  GC 回收每个块前在排他 `flock` 内复查元数据可达性，与并发读互不破坏。

详见 [`docs/STORAGE_FORMAT.md`](docs/STORAGE_FORMAT.md)。

## 目录结构

```
blockvault/
├── pyproject.toml
├── README.md
├── docs/
│   ├── API.md              # HTTP 接口说明
│   └── STORAGE_FORMAT.md   # 磁盘布局与崩溃/GC 语义
├── src/blockvault/
│   ├── __init__.py
│   ├── store.py            # 存储引擎（CoW、快照、克隆、discard、GC、恢复）
│   ├── migration.py        # 在线卷迁移（后台拷贝、追赶、切换、取消、续传）
│   ├── recovery.py         # 卷组恢复点（跨目录冻结、整组恢复、切换窗口、崩溃续跑）
│   ├── api.py              # FastAPI 应用 + 后台 GC / 迁移 / 恢复调度
│   └── cli.py              # 进程入口
└── tests/
    ├── conftest.py
    ├── test_engine.py      # 引擎功能：跨块写、快照、克隆、discard、GC
    ├── test_compaction.py  # root DAG 压缩、共享/独立 GC、运行时大卷
    ├── test_api.py         # HTTP 接口（ASGI 进程内客户端）
    ├── test_recovery.py    # 卷组恢复：跨目录冻结/复原、整组失败、GC 保留、崩溃续跑
    ├── test_migration.py   # 迁移引擎：并发写/清零、取消、冲突、GC 保护、续传
    ├── test_migration_api.py# 迁移 HTTP：真实 uvicorn 双目录、SIGKILL 恢复
    ├── test_recovery_api.py# 恢复 HTTP：真实 uvicorn 多目录、恢复途中 SIGKILL 续跑
    ├── test_quota_engine.py# 项目配额：台账/去重/快照克隆/清零释放/v1 升级回填
    ├── test_quota_migration.py# 配额如何改变迁移与整组恢复的结果（引擎级）
    ├── test_quota_api.py   # 配额 HTTP 接口、413 拒绝、迁移/恢复网关
    ├── test_quota_multiprocess.py# 多 web 进程竞争额度不超卖、SIGKILL 后用量对应
    └── test_multiprocess.py# 多进程共享目录 + SIGKILL 强杀恢复
```

## 安装与运行

```bash
# 依赖（已在 Python 3.11 上验证）
python -m pip install fastapi 'uvicorn[standard]' pydantic pytest httpx

# 启动服务（多个 web 进程可指向同一个 --store 目录）
PYTHONPATH=src python -m blockvault.cli --store ./data --host 127.0.0.1 --port 8080
```

也可用 uvicorn 多 worker 共享目录：

```bash
PYTHONPATH=src uvicorn --workers 4 --host 127.0.0.1 --port 8080 \
    --factory 'blockvault.api:create_app'
```

> 注意：`--factory` 需要把 `create_app(store_path)` 包装成无参工厂，例如设置环境
> 变量 `BLOCKVAULT_STORE` 后用一层薄封装；直接用 CLI 多开进程是最简单的方式。

## 快速体验

```bash
# 建卷：4KiB 块、共 16 块（64KiB）
curl -s -XPOST localhost:8080/api/v1/volumes \
  -H 'content-type: application/json' \
  -d '{"name":"vol1","size":65536,"block_size":4096}'

# 跨块写（原始字节体，偏移走 query 参数）
printf 'hello world, this write spans blocks' |
  curl -s -XPUT 'localhost:8080/api/v1/volumes/<id>/blocks?offset=4000' \
       --data-binary @-

# 按偏移读
curl -s 'localhost:8080/api/v1/volumes/<id>/blocks?offset=4000&length=34'

# 快照 -> 克隆 -> discard
SID=$(curl -s -XPOST localhost:8080/api/v1/volumes/<id>/snapshots | jq -r .id)
curl -s -XPOST localhost:8080/api/v1/snapshots/$SID/clone \
  -H 'content-type: application/json' -d '{"name":"clone1"}'
curl -s -XPOST localhost:8080/api/v1/volumes/<clone>/discard \
  -H 'content-type: application/json' -d '{"offset":0,"length":4096}'

# 主动回收 / 完整性校验 / 统计
curl -s -XPOST localhost:8080/api/v1/gc
curl -s localhost:8080/api/v1/verify
curl -s localhost:8080/api/v1/stats
```

### 在线迁移到另一个存储目录

先在同一主机上准备好目标存储目录（由另一个 BlockVault 进程服务，可有独立的多个
web 进程）：

```bash
# 发起（后台搬运；request_id 可选，用于幂等重试）
curl -s -XPOST localhost:8080/api/v1/migrations \
  -H 'content-type: application/json' \
  -d '{"volume_id":"<id>","target_store":"/var/lib/blockvault/tgt","request_id":"m-001"}'

# 查询进度
curl -s localhost:8080/api/v1/migrations/m-001

# 切换前取消 / 失败后继续
curl -s -XPOST localhost:8080/api/v1/migrations/m-001/cancel
curl -s -XPOST localhost:8080/api/v1/migrations/m-001/continue
```

完成后源端旧地址对该卷的请求返回 `503`，JSON 里带 `new_location` 指明新存储目录；
目标端用**同一个卷 ID/名称**独立服务读写，不再依赖源目录。详见
[`docs/MIGRATION.md`](docs/MIGRATION.md)。

### 卷组恢复点（跨目录整组恢复）

启动时配置可参与的其他存储目录（本进程 `--store` 固定以 `store_id="local"` 参与）：

```bash
python -m blockvault.cli --store /var/lib/bv/a \
    --peer-dir b=/var/lib/bv/b --peer-dir c=/var/lib/bv/c --port 8080
```

把日志卷和数据卷（位于不同目录）在升级前冻结成一个恢复点，应用无需停机：

```bash
# 创建：成员用 (store_id, volume_id) 指定，必须跨至少两个目录
curl -s -XPOST localhost:8080/api/v1/recovery-points \
    -H 'content-type: application/json' \
    -d '{"point_id":"pre-upgrade","members":[
          {"store_id":"local","volume_id":"<日志卷ID>"},
          {"store_id":"b","volume_id":"<数据卷ID>"}]}'

# 升级失败后整组恢复（request_id 可自定义，用于幂等重试）
curl -s -XPOST localhost:8080/api/v1/recovery-points/pre-upgrade/restores \
    -H 'content-type: application/json' -d '{"request_id":"rollback-1"}'

# 轮询状态：preparing | flipping | completed | failed
curl -s localhost:8080/api/v1/recovery-requests/rollback-1
```

恢复原地复原所有成员的字节（含稀疏区与已清零块），卷 ID/名称/容量/快照与其他卷不变；
成员在切换窗口短暂返回 `503 + Retry-After`，其他卷继续服务。恢复点仅登记 root 锚点，
不复制载荷、不扫描逻辑地址空间，其块在覆盖/清零/删快照/GC 后仍可用；删除恢复点后
GC 才释放仅由它保留的块。详见 [`docs/RECOVERY.md`](docs/RECOVERY.md)。

### 项目配额（按存储目录独立计费）

```bash
# 为某目录配置项目 alpha 的字节上限（null/省略表示不设限），并查询用量
curl -s -XPUT localhost:8080/api/v1/projects/alpha \
    -H 'content-type: application/json' -d '{"quota_bytes":1048576}'
curl -s localhost:8080/api/v1/projects/alpha
# {"name":"alpha","quota_bytes":1048576,"used_bytes":65536,"reserved_bytes":0}

# 建卷指定该目录已配置的项目；省略 project 则归入不设限的 default
curl -s -XPOST localhost:8080/api/v1/volumes -H 'content-type: application/json' \
    -d '{"name":"vol-a","size":65536,"block_size":4096,"project":"alpha"}'
```

用量是该目录中所有活跃卷当前内容与仍可用普通快照引用的**不同非零内容块**字节总和：
卷、快照、克隆共享的块在同一项目内只计一次，在不同项目/目录分别计费；清零遮蔽的旧块、
仅由恢复点/暂存/在途读保留的块不占额度，最后一个计费引用消失即释放。普通写入超限时整笔
拒绝（HTTP 413），字节与计费保持原值；达到上限后用量不增长的写入与清零仍可进行。在线
迁移保留项目归属并由目标目录按自己的额度与实际引用判定接管，卷组恢复按每目录每项目的
整批净变化判定、任一项目不足则整组保留原状。切换期间受影响项目的改配额/用量请求会收到
`503 + Retry-After`，其他项目不受影响。

## 运行测试

```bash
PYTHONPATH=src python -m pytest -q
```

测试载荷全部是**运行时生成的小字节数组**（确定性 pattern），不提交任何整盘镜像。
多进程测试会真实拉起 uvicorn 子进程并在写入/GC 过程中发送 `SIGKILL`，再重启
校验：已确认写不丢、未确认写整体出现或不出现、克隆不会悬挂到缺失块、暂存垃圾在
重启后继续回收。迁移测试在另一个独立进程里对源卷持续做跨块写与清零，同时完成
在线迁移，并演示搬运/切换中断（SIGKILL）后的查询、续传、取消与目标端独立接管。
卷组恢复测试覆盖跨目录冻结与原地复原（含稀疏/清零块）、成员删除或块损坏时的整组
失败、恢复点块在覆盖/清零/删快照/GC 后的保留与删点后的释放，以及在恢复切换途中对
web 进程发送 SIGKILL 后由新进程凭同一请求 ID 续跑完成整组恢复。
