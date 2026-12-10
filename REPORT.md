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
```

`docker-compose.yml` 已经官方 Docker Compose v2.32.4 `config` 渲染校验通过。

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
