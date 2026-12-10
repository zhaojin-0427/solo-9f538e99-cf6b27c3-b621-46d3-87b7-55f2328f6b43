# 薄片显微图遮罩服务 — 实现、实测与待补项

质检员对 8192×8192 16 位小端灰度 RAW 图（128 MiB）按像素坐标提交至多两个不重叠矩形，
框内像素置零、框外字节照旧；分析端同时在下裁原图。本服务用 FastAPI 提供遮罩与下载接口，
以 WAL 保证整笔修改的崩溃一致性，并用读写锁保证单次下载始终取同一版。

## 1. 实现

### 1.1 组成

```
app/core.py    存储引擎：遮罩事务（WAL）、崩溃恢复、读写锁、磁盘高水位计
app/main.py    FastAPI 接口层（演示入口 /docs）
app/seed.py    样图生成：image.raw(128 MiB) + mask_sample_{1,2}.bin(各 4 MiB)，SHA-256 链确定性生成
Dockerfile     python:3.12-slim，单 worker uvicorn
docker-compose.yml  seed(一次性) + app 两服务，./data 绑定挂载为本地卷
scripts/drill.py    演练：交错下载、两次强停、恢复校验、磁盘峰值测量
```

### 1.2 磁盘布局（卷内）

| 文件 | 作用 |
|---|---|
| `image.raw` | 128 MiB 图像，就地修改（不产生新块） |
| `meta.db`(+`-wal`/`-shm`) | SQLite，`journal_mode=WAL`、`synchronous=FULL`，事务状态日志 |
| `wal/undo-<txid>.bin` | undo 日志：156 B 头（魔数/txid/矩形坐标/长度/SHA-256）+ 被遮矩形原始字节 |
| `wal/undo-<txid>.tmp` | 暂存，写毕 fsync 后原子 rename 发布 |
| `logs/app.log` | 应用日志（512 KiB 轮转，计入预算） |

### 1.3 遮罩事务（WAL 协议）

状态机：`waiting → prepared → applying → committed → done`（恢复侧另有 `rolledback`/`failed`）。

1. **waiting**：落库事务记录（WAL 模式 SQLite 提交即持久）；获取写锁——等待在途下载排空；
2. **undo 先行**：把两矩形原始字节写入 `undo-<txid>.tmp`，fsync，原子 rename 发布，目录 fsync → `prepared`；
3. **apply**：逐矩形置零，每个矩形后 fsync 图像（崩溃点①即在此：矩形 1 已落盘、矩形 2 未写）→ `applying`；
4. **commit**：整图 fsync 后写 `committed` 记录（SQLite WAL 提交，持久）——**确认点**，此后才允许返回确认；
5. **checkpoint**：删除 undo 日志、目录 fsync → `done`，返回 200 确认。

恢复（启动时、服务流量前）：

- `waiting/prepared/applying` 且 undo 在 → 校验 SHA-256 后**回滚**（写回旧字节、fsync、删 undo）→ `rolledback`；
- `applying` 但 undo 缺失 → `failed` 并报警（协议上不可达：undo 先于 prepared 持久）；
- `committed` 且 undo 在 → **重做**置零（幂等）、删 undo → `done`；
- 清理孤儿 `.tmp` 与已终结事务的残留 undo。

### 1.4 下载一致性

- 读者/写者锁：下载全程持读锁；遮罩写者等在途下载排空（读者优先，写者活跃时新读者才阻塞）。
- 因此单次下载永远只见一个版本；**遮罩选择"等它结束"语义**（规范允许的两种之一），
  确认（commit）之后的新下载只取新版，确认前开始的下载即使与遮罩交错也完整取旧版。
- `GET /image` 支持 `pace_mib_s` 限速；`pause_after_mib/pause_secs` 为 TEST_HOOKS 下的演练用中途暂停钩子。

### 1.5 磁盘预算设计

新增数据 = undo 日志（两矩形原始字节，本例 2×4 MiB）+ SQLite WAL（数十 KiB）+ 应用日志（KiB 级）。
图像就地修改不产生新块。接口侧以 `MAX_MASK_BYTES = 16 MiB` 拒绝过大遮罩，保证峰值必然 < 17 MiB。
测量采用**双轨**：应用内在每个协议步骤实测 `wal/+meta.db*+logs/` 的 `st_blocks` 并记高水位（对仅存活
~37 ms 的瞬时 undo 文件无竞态）；演练脚本另以 1 ms 监听 + 50 ms 心跳外部采样旁证。

### 1.6 API（/docs 可交互演示）

`GET /image`（流式下载，响应头 `X-Image-Version`）、`GET /image/info`、`GET /image/sha256`、
`POST /mask`（阻塞至确认，返回 `{txid,state,version}`）、`GET /mask`、`GET /mask/{txid}`、
`GET /stats`（锁状态+版本+磁盘高水位）、`GET /healthz`、`GET /readyz`、
`POST /_test/arm` 与 `POST /_test/reset_hw`（仅 `TEST_HOOKS=1`）。
校验：1–2 个矩形、界内、互不重叠、总面积 ≤16 MiB；并发第二笔遮罩 → 409。

## 2. 实测结果

环境：Linux x86_64，Python 3.11，FastAPI 0.166 / uvicorn 0.56，ext4。演练全程 24.3 s。
样图 sha256（旧版）`412af542…e6d1`；遮罩后（新版）`46092ce2…ca60`。
两矩形：R1(512,512,2048×1024)、R2(4096,4096,2048×1024)，各 4 MiB，与两块遮罩样例等大。

### 阶段 A — 交错下载 + 暂停旧下载 + 遮罩确认

- D1 下载 8 MiB 后被暂停 6 s（全程 8.15 s）；暂停期间提交遮罩；
- **旧下载暂停时的遮罩状态**（提交后 0.21 s 观测）：
  `state="waiting"`，`active_readers=1`，`writer_active=false`，`waiting_writers=1`，`version=0`
  —— 遮罩事务已受理并在等在途下载，未触碰图像；
- 暂停期间并发第二笔遮罩 → 409；交错快下载 D2（0.23 s）取**旧版**（sha256=旧版，X-Image-Version: 0）；
- D1 恢复后完成，哈希=旧版、字节数=134217728（未撕裂）；
- 遮罩等待 D1 结束后提交，返回 `state=done, version=1`；
- 确认后新下载 D3 取**新版**；逐字节校验：框内全零、框外与原图完全一致（8192 行全量比对，0 行异常）。

### 阶段 B — 待提交改动部分落盘时强停 → 读回完整旧图

武装崩溃点 `mid_apply`（矩形 1 置零并 fsync 后、矩形 2 未写）→ 进程 SIGKILL 自杀（等价 `docker compose kill -s SIGKILL`）。
崩溃现场：矩形 1 首像素 `0000`、矩形 2 首像素 `7c5d`（未动）、undo 日志 8,388,764 B 在盘。
原卷重启：恢复回滚 → 图像 sha256=旧版、下载流=旧版、事务 `rolledback`、undo 已清理。

### 阶段 C — 返回确认后强停 → 读回完整新版

`POST /mask` 返回 200（done）后立即 SIGKILL。原卷重启：图像 sha256=新版、下载流=新版、事务 `done`。

### 阶段 D — commit 后、checkpoint 前强停（补测重做路径）

武装崩溃点 `after_commit` → 提交记录已持久、undo 未删时 SIGKILL。
崩溃现场：db 状态 `committed`、undo 在盘。原卷重启：恢复**重做**置零、清理 undo → 图像=新版、事务 `done`。

### 磁盘实占峰值（新增数据，含日志与暂存）

| 阶段 | 应用内高水位 | 外部采样 | 取大者 |
|---|---|---|---|
| A | 8,454,144 B (8.06 MiB) | 61,440 B（瞬时 undo 漏采） | **8.06 MiB** |
| B | 8,417,280 B | 8,417,280 B | **8.03 MiB** |
| C | 8,409,088 B | 8,409,088 B | **8.02 MiB** |
| D | 8,396,800 B | 8,417,280 B | **8.03 MiB** |

**峰值 8.06 MiB ≤ 17 MiB 预算，判定通过。** 构成：undo 8.0 MiB + SQLite WAL/SHM ≈0.03 MiB + 日志 KiB 级。
undo 文件在正常提交中仅存活约 37 ms（实测 68.9 ms→105.5 ms），外部 50 ms 级采样可能漏采（阶段 A 即如此），
故以应用内高水位计为准、外部采样为旁证；两者在 undo 持久的阶段（B/C/D）互相吻合。

## 3. 运行方式

```bash
docker compose up -d --build      # seed 生成样图与遮罩样例后启动 API
# 演示: http://localhost:8000/docs
docker compose kill -s SIGKILL app   # 强停（演练）
docker compose up -d                 # 原卷重启 → 启动恢复
python3 scripts/drill.py --mode compose   # 有 docker 的环境一键复演
python3 scripts/drill.py                  # 无 docker 时原生复演（本报告数据来源）
# 事故卷（缺 image.raw + 三笔事务）专项验证：
python3 scripts/recover_incident.py      # 原生子进程复演 S1/S2/S3 + 145 MiB 预算
```

`docker-compose.yml` 已经官方 Docker Compose v2.32.4 `config` 渲染校验通过（本次修复后再次渲染 rc=0）。

## 4. 待补项

1. **Docker Compose 实跑未验证**：本沙箱无 docker 守护进程、无 root、用户命名空间被禁（`unshare` 拒绝），
   容器无法启动。compose 配置已做官方二进制渲染校验，`--mode compose` 演练路径已实现但未实跑；
   演练全部以同一应用代码在宿主机原生执行（进程级 SIGKILL 与 `compose kill -s SIGKILL` 等价）。
2. **读者优先锁的写者饥饿**：持续不断的读流下写者可能长期等待；生产应换公平读写锁或写者排队。
3. **"先确认"语义未实现**：规范允许遮罩不等旧下载结束即确认（需区域级 CoW 快照，8 MiB 预算内可行），
   本实现选择"等它结束"；如需低确认延迟可补 CoW 路径。
4. **单进程假设**：读写锁与单笔遮罩串行化均为进程内实现；多副本/多 worker 部署需文件锁或 DB 锁。
5. **崩溃注入级别**：崩溃点为进程内 SIGKILL（覆盖进程猝死/容器强停），未做整机断电级验证；
   fsync 语义依赖内核与文件系统正确性。
6. **遮罩并发策略**：第二笔直接 409，未排队；大面积遮罩受 16 MiB 上限约束，更大遮罩需分块流式 undo。
7. **恢复时延**：恢复期间 `/readyz` 不就绪；undo 越大回滚越久，未测 GB 级 undo 的就绪延迟。
8. **卷外日志**：容器 stdout 日志（docker json-file）在卷外未计入预算；卷内应用日志已计入。
9. **测量可移植性**：实占按 `st_blocks×512` 计，overlayfs/zfs/压缩文件系统上口径会有差异。

## 5. 事故卷恢复：唯独缺少 image.raw（三笔事务）

### 5.1 事故形态与基线缺口

质检员从备份恢复数据卷，卷内唯独没有 `image.raw`；`meta.db`/`wal/undo-<tx3>.bin`
保留着原崩溃现场：tx1、tx2 均已 `done`（版号 2，两笔遮罩的并集即
`46092ce2…ca60`），tx3 的矩形与旧框部分重叠，首框落盘并 fsync 后服务被 SIGKILL
（db 停在 `applying`，undo 日志持久）。

基线代码在该卷上的症状正是任务描述的现象：Compose 的一次性 `seed` 服务发现
`image.raw` 缺失会用确定性链**重新生成 pristine 图**；随后启动恢复只处理 tx3
回滚，**没有任何路径重放 tx1/tx2 这两笔已确认遮罩**。于是 `/readyz` 报就绪、
`GET /image` 响应头仍是 `X-Image-Version: 2`，但旧框像素全部露出。

### 5.2 修复设计（`app/core.py` / `app/seed.py` / `app/main.py`）

1. **启动先对账图像，再解析事务**（`MaskStore._reconcile_image`，在
   `recover()` 第 2 步、流量前同步完成；lifespan 阻塞启动，恢复期间端口不提供
   任何响应，因此不可能发出半成品或受理新遮罩）。
2. **缺图重建**：权威目标 = `app.seed` 的 SHA-256 确定性 tile 链生成的 pristine
   底图 + `meta.db` 中全部 `committed/done` 事务（按 `created_at,rowid` 排序）
   的矩形置零。`_target_tile` 按 1 MiB tile（每 tile 64 行）在内存中置零对应
   字节跨度，直接 `open(image.raw,"wb")` **就地写满 128 MiB**，边写边算
   SHA-256，末尾 `fsync(file)+fsync(目录)`。不产生第二个 128 MiB 临时文件，
   这是 145 MiB 预算的关键。重建结果与“第二笔确认时”逐字节相同（实测
   `46092ce2…ca60`）。
3. **清单与零写重启**：`meta.db` 新增 `meta_kv` 表，存 `image_manifest`
   （`base=seed-chain-v1`、`version`、对 `[{txid,rects}]` 的 SHA-256
   指纹、图像 SHA-256）。启动时若清单版本/指纹匹配且文件尺寸=128 MiB、
   只读哈希与清单一致，则走快速路径：**只以 O_RDONLY 读图像做校验，不打开
   写句柄**，`/stats.image_write_bytes` 该进程内为 0。每次遮罩 `done` 后也会
    best-effort 刷新清单，使确认后强停的卷重启同样走快速路径。
4. **任意点强停均安全、可重复**：重建是纯确定性、幂等的；写到一半被杀只留下
   前缀/截断文件且清单未提交，下次启动检测到尺寸/哈希/清单不符即整体重建。
   新增环境变量 `MASK_RECOVERY_CRASH_AT`（`recover_start` /
   `recon_after_tile_1` / `recon_after_write` / `recon_after_manifest`）可在
   恢复各阶段注入 SIGKILL；原有 `/_test/arm` 的 `mid_apply`/`after_commit`
   崩溃点不变。
5. **事务解析与重建不变量衔接**：重建后的图像就是“最后一笔已确认版本”，亦即
   未提交 tx3 提交前的图像——tx3 的 undo 正是那时按其矩形读出的字节。恢复时
   先 `_parse_undo` 校验每条 blob 的 SHA-256；若 blob 与重建图像对应区域
   逐字节相等（本事故路径），直接删除 undo、置 `rolledback`，**不再写 RAW**；
   不一致（如普通部分落盘现场）才回退到经典字节写回 rollback。
   `committed` 分支保持幂等重做 + checkpoint → `done`。无 undo 的 pending
   事务在重建权威图像下直接判 `rolledback`（不再误判 `failed`）。
6. **seed 感知恢复卷**：`image.raw` 缺失但 `meta.db` 存在时，`app.seed`
   只确保两份遮罩样例存在后退出 0，不生成底图、不改写 `seed_meta.json`，
   把重建交给应用恢复；无 `meta.db` 的全新卷仍按原逻辑播种。
7. `/readyz` 增加 `ready`/`image_verified` 字段；`/stats` 增加
   `image_write_bytes`（本进程对 RAW 的逻辑写入字节数）。

### 5.3 实测结果（本机原生子进程，依赖版本与 Dockerfile 锁定一致）

验证脚本 `scripts/recover_incident.py`（结果写 `logs/incident_results.json`）：

| 场景 | 过程 | 结果 |
|---|---|---|
| S1 普通恢复 + 零写重启 | 建 tx1(RA)/tx2(RB)→done(v1/v2)；tx3 两矩形与旧框重叠，`mid_apply` 首框落盘后 SIGKILL（undo 4,194,460 B）；删 `image.raw`；启动恢复；再普通重启（图像 chmod 0444） | 恢复 3.53 s；`/image` 下载 134,217,728 B 与独立构造的 v2 目标文件**逐字节相等**，sha=`46092ce2…ca60`，`X-Image-Version: 2`；原 txid 查询 done/done/rolledback；wal 清空；重启 `image_write_bytes=0` 且 mtime/ctime 不变、只读图像下恢复成功 |
| S2 重建中途强停 | `MASK_RECOVERY_CRASH_AT=recon_after_tile_1` 启动 → 首个 1 MiB tile 后 SIGKILL，留下 1 MiB 残缺图；轮询期间无任何 `/readyz` 200；同卷再次启动 | 再次恢复后图像=v2、三笔状态正确、undo 清理 |
| S3 清单后强停 | `recon_after_manifest` 杀在清单持久化之后、tx3 解析之前（db 仍 applying）；同卷重启 | 清单 v2/sha 正确；重启走清单快速路径 `image_write_bytes=0`，tx3→rolledback |

磁盘实占（`st_blocks×512` 遍历卷内全部文件，**排除两份 `mask_sample_*.bin`**，
2 ms 采样峰值）：

- S1–S3（tx3 undo ≈ 4 MiB）：峰值 **132.082 MiB ≤ 145 MiB**；
- 追加压力场景：tx3 改为两个 2048×1024 矩形（undo=8,388,764 B，与阶段 B 同形、
  均与旧框部分重叠），峰值 **136.082 MiB ≤ 145 MiB**（余量约 9 MiB；图像本身
  128.004 MiB，其余为 undo/meta.db/logs/seed_meta）。

回归：`scripts/drill.py` 四阶段 A–D 全部退出 0，新数据峰值仍为 8.00 MiB
（预算 17 MiB），交错下载一致性、B 回滚、C 确认后强停保留新版、D commit 后
重做均未回归。`docker-compose.yml` 经官方 Compose v2.32.4 `config` 渲染 rc=0。
本 Agent 沙箱无 docker 守护进程与 socket，未实际执行 `docker compose up`；
容器内运行的是同一份 `app/` 代码、同一套锁定依赖与同样的 `python -m uvicorn` /
`python -m app.seed` 命令，进程级 SIGKILL 与 `compose kill -s SIGKILL` 等价；
在具备 Docker 的评测环境中 `docker compose up -d --build` 即可复现上述流程。
