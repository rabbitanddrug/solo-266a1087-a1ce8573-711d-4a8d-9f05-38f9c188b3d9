# 采样帧仓 HTTP API（Sampling Frame Repository）

面向路测车乱序回传采样帧的**热/冷双持久卷**帧仓服务：整批写入多帧（通道 + 微秒时间戳 +
1 B～256 KiB 二进制载荷）、按通道与微秒闭区间抹除禁采时段、基于提交点（快照）按时间
升序流式回放，并可把热卷中不晚于微秒截止时刻的**有效帧**迁入独立冷卷（保留原写入序号、
不发新号）；在无快照/在途流时对两卷分别在线压实，使每卷占用收敛到
`本卷有效净载荷 × 1.1 + 2 MiB` 以内。

- 纯 Python 3 标准库实现（HTTP + SQLite/WAL），无第三方依赖；
- 数据落在两个持久卷：热卷 `/data`（Docker Compose 命名卷 `frame-repo-data`，
  保持原单卷布局 `frames.db` 在根目录）与独立冷卷 `/data/cold`
  （命名卷 `frame-repo-cold-data`）；本地直跑时冷卷缺省为 `$DATA_DIR/cold`；
- 崩溃安全：写入/迁冷/压实中途 `SIGKILL`、任一卷残留截断或临时文件后，挂原双卷
  单次或多次重启，已回执改动保持有效、序号单调递增，未完成改动不生效，帧不丢不重、
  已抹帧不重现；
- 读、迁冷与压实均为流式/有界内存，额外内存不随卷总容量增长。

## 快速启动

```bash
docker compose up -d --build
# 健康检查
curl -s http://localhost:8080/healthz
# 查看 API 目录（在线自描述）
curl -s http://localhost:8080/ | python3 -m json.tool
```

主端口 **8080**（同时在容器内监听 8000 并发布 `8000:8000`，兼容常见约定）。
若宿主机端口被占用，可改 `docker-compose.yml` 的 `ports`，或用
`LISTEN_PORTS` / `DATA_DIR` 环境变量调整。

本地直接运行（无 Docker 时）：

```bash
DATA_DIR=./.localdata LISTEN_PORTS=8080 python3 -m app.server
```

自带端到端自测（会拉起多个临时子进程并做 kill -9/重启/压实/并发/容量校验）：

```bash
python3 tests/selftest.py        # 原单卷接口回归（196 项）
python3 tests/cold_selftest.py   # 热冷双卷迁冷专项（迁移语义/跨卷抹除/并发/
                                 #   慢流交错/分卷容量/kill-9 双卷恢复/Compose）
```

## 核心语义

### 序号（seq）

- 每一个**被接受并落盘的变更**（一个整批写入，或一次区间抹除）在同一个事务内获得
  一个全局单调递增序号，从 1 开始，持久化在卷上；重启后继续递增，绝不复用。
- 整批校验失败（批内 `(channel, ts)` 重复、任一载荷越界、字段非法）→ 整批拒收
  （HTTP 400），**不分配、不消耗序号**。
- 批内所有帧共享该批序号；流式读出的每一帧带 `seq`（即其所属写入批的序号）。

### 重叠与抹除

- 同一 `(channel, ts)` 跨批重复写入时，以**较大序号**的版本为有效帧
  （upsert 语义，历史版本在压实时回收）。
- 抹除操作 `E`（序号 `e`）对通道 `C`、闭区间 `[t0, t1]` 生效：屏蔽满足
  `t0 <= ts <= t1` 且帧写入序号 `w <= e` 的有效帧。
- 抹除之后（`w > e`）才补入同区间的帧序号更大，**照常可见**——对应乱序回传、
  先抹禁采时段后补传的场景。
- 快照定格创建时刻的当前最大序号 `S`，读视图只含 `seq <= S` 的写入与抹除。

### 快照与流

- `POST /v1/snapshots` 取得 `snapshot_id` 与定格序号 `seq`。
- 通过快照读帧期间，服务端以分块流式（chunked）逐行/逐帧输出，单帧即时落盘读取、
  即时写出，不在内存囤积整仓或整个结果集。
- `DELETE /v1/snapshots/{id}` 关闭快照；关闭后新的读请求返回 **410
  `snapshot_closed`**；已经在传输中的流会读完（压实会等待所有在途流与未关快照结束）。

### 压实与容量

- 后台压实器在变更后按 ~0.25 s 合并触发；`POST /v1/compact` 可同步触发一次完整周期。
- 双卷压实锚定序号 `H`（全局计数器在热卷，`H` 取当前最大序号；写/抹/迁冷共用
  一把写锁，周期内 `H` 稳定），按**有序的单库步骤**执行：先 GC 热卷帧
  （删同键旧版本——含对侧卷中更新版本——删被 `seq <= H` 抹除屏蔽的热帧），
  再 GC 冷卷帧（用热卷抹除表与两卷版本并集做同样判定），**两卷 GC 都提交后**
  才把已纳入 `H` 的抹除记录从热卷删除；随后两卷各自把存活载荷重写进新生成文件、
  `wal_checkpoint(TRUNCATE)` + `VACUUM` 重建库文件。这样强停在任意步骤后重启，
  启动恢复会幂等重跑 GC 收敛元数据，已抹帧不会重现。
- 破坏性压实仅在**无未关快照且无在途流**时取得写门闩；否则本次返回
  `compacted:false, reason:"gate_busy"`，后台会在门闩清空后自动完成。
  在线压实与并发写入、抹除、迁冷、慢快照流互不失败、不丢已确认数据。
- 门闩清空后的完整压实使**每一卷**各自满足
  `hot_volume_bytes <= hot_net_payload_bytes * 1.1 + 2 MiB` 与
  `cold_volume_bytes <= cold_net_payload_bytes * 1.1 + 2 MiB`；
  `GET /v1/stats` 同时返回总计 `max_seq`、`net_payload_bytes`、`volume_bytes`
  与热/冷分卷净载荷和字节数。

### 热冷双卷与崩溃恢复

- 热卷是主卷：全局 `next_seq` 计数器、`frame`/`erase` 表与所有新写入都在热卷；
  冷卷只有迁冷来的帧行（序号原样）与独立的载荷生成文件。
- 迁冷采用“冷库先提交、热库后删除”的分块协议；跨两个 WAL 库的单事务在 `kill -9`
  下不保证原子（实测一侧可能已提交），因此不依赖跨库事务：两提交之间的残留重复
  身份由启动对账删除热侧副本，合并读按 `(channel,ts,seq)` 去重；未提交的冷块
  载荷尾由冷卷截断恢复清掉。
- 启动时清理两卷 `*.tmp`、`*.vacuum`、`etilqs_*` 等残留，并按各库
  `MAX(poff+plen)` 截断活动载荷文件的撕裂尾、删除孤儿 `payload-gN.dat`。
- 挂原双卷单次或多次重启后：已回执的写入、抹除与迁冷仍有效，序号取自热卷持久
  计数器继续递增；未回执的变更按 SQLite/分块协议回滚或幂等前滚到一致状态；
  帧不丢、不重计，已抹帧不重现。

## HTTP API

所有请求/响应默认 JSON（UTF-8）。载荷在 JSON 中用 **base64 字符串**表示
（字段名 `payload` / `payload_b64` / `data` 均可；也接受 0..255 整数数组；
`payload_encoding:"hex"` 可指定十六进制）。时间戳为**微秒整数**（int64）。
通道接受字符串或整数（整数规范化为十进制字符串）。

服务对常见路径/字段命名提供了大量别名；`GET /` 返回实时端点目录。

### 1. 健康与统计

```bash
curl -s http://localhost:8080/healthz
curl -s http://localhost:8080/v1/stats | python3 -m json.tool
```

`/v1/stats` 关键字段（同时提供多个别名键）：

```json
{
  "ok": true,
  "max_seq": 12,            // 当前最大变更序号（亦别名 seq/current_seq）
  "net_payload_bytes": 1048576,   // 全仓有效净载荷（两卷生效版本之和）
  "volume_bytes": 1310720,        // 两卷目录全部文件字节数之和
  "hot_net_payload_bytes": 786432,   // 热卷有效净载荷（按生效版本所在卷计）
  "cold_net_payload_bytes": 262144,  // 冷卷有效净载荷
  "hot_volume_bytes": 900000,        // 热卷字节数
  "cold_volume_bytes": 410720,       // 冷卷字节数
  "db_bytes": 1310720, "wal_bytes": 0, "shm_bytes": 32768,
  "hot_db_bytes": 900000, "cold_db_bytes": 410720,
  "volumes": {"hot": {"dir": "/data", "net_payload_bytes": 786432,
                      "volume_bytes": 900000, "files": {...}},
              "cold": {"dir": "/data/cold", "net_payload_bytes": 262144,
                       "volume_bytes": 410720, "files": {...}}},
  "snapshots_open": 0, "active_streams": 0,
  "compaction": {"cycles": 3, "last": {...}, "last_error": null}
}
```

`net_payload_bytes` / `volume_bytes` 保留为**全仓总计**（与单卷时代语义一致）；
`hot_*` / `cold_*` 与嵌套 `volumes.hot` / `volumes.cold` 增报每卷有效净载荷
（按**生效版本所在卷**归属：跨卷同键取大序号后的胜者在哪一卷就计入哪一卷）与
每卷字节数。`GET /v1/volumes` 只返回两卷块。

### 2. 整批写入

`POST /v1/frames/batch`（别名 `POST /v1/batches`、`POST /v1/frames`、
`/frames/batch`、`/api/v1/frames/batch`）

```bash
curl -s -X POST http://localhost:8080/v1/frames/batch \
  -H 'Content-Type: application/json' \
  -d '{
    "frames": [
      {"channel": "vehicle-07", "ts": 1733700000000000,
       "payload": "'"$(head -c 1024 /dev/urandom | base64 -w0)"'"},
      {"channel": "vehicle-07", "ts": 1733700000500000,
       "payload": "aGVsbG8="}
    ]
  }'
```

成功：`200 {"ok":true,"seq":7,"max_seq":7,"count":2}`（也兼容 `201`）。

校验失败：`400 {"ok":false,"error":"duplicate_frame_in_batch|payload_out_of_range|
invalid_timestamp|invalid_channel|...","message":...}`，整批不落盘。

其它写法：

- 单帧原始二进制（通道/时间戳在路径，body 为 1..256 KiB 裸字节）：
  `PUT /v1/frames/{channel}/{ts}`，例如
  `curl -X PUT --data-binary @frame.bin http://localhost:8080/v1/frames/vehicle-07/1733700000000000`；
- `Content-Type: application/x-ndjson` 的批量请求体：每行一个帧对象。

### 3. 区间抹除

`POST /v1/erases`（别名 `/v1/erasures`、`/v1/erase`、`/erases`）

```bash
curl -s -X POST http://localhost:8080/v1/erases \
  -H 'Content-Type: application/json' \
  -d '{"channel":"vehicle-07","from":1733700000000000,"to":1733700100000000}'
# 200 {"ok":true,"seq":8,"channel":"vehicle-07","from":...,"to":...}
```

区间为**闭区间**，要求 `from <= to`。字段别名：`start/end`、`t0/t1`、
`start_us/end_us`、`from_us/to_us`、嵌套 `{"interval":{"from":..,"to":..}}`
或 `"range":[a,b]`。

等价的查询参数形式（REST 别名）：

```bash
curl -X DELETE 'http://localhost:8080/v1/frames?channel=vehicle-07&from=...&to=...'
```

### 4. 快照

```bash
# 建快照（定格当前序号）
SNAP=$(curl -s -X POST http://localhost:8080/v1/snapshots)
SID=$(echo "$SNAP" | python3 -c 'import sys,json;print(json.load(sys.stdin)["snapshot_id"])')

# 查快照元数据
curl -s http://localhost:8080/v1/snapshots/$SID

# 关闭快照（之后新读 410；在途流继续读完）
curl -s -X DELETE http://localhost:8080/v1/snapshots/$SID
```

### 5. 流式读取有效帧

快照读：

```
GET /v1/snapshots/{sid}/frames?channel=C&from=T0&to=T1&format=json|ndjson|binary
```

无快照、直接按提交点读（`seq` 缺省为当前最大序号）：

```
GET /v1/frames?channel=C&from=T0&to=T1&seq=S&format=ndjson
```

查询参数别名：`ch/channel_id`；`start/start_us/t0/begin` 对应 `from`；
`end/end_us/t1/finish` 对应 `to`；`at/commit/commit_seq/as_of` 对应 `seq`。
时间范围为闭区间，结果按 `ts` 升序。

三种输出格式：

- `format=json`（默认）：分块流式输出一个 JSON 数组，元素为
  `{"channel","ts","seq","payload_b64","payload_len", ...}`，
  可直接 `response.json()`；
- `format=ndjson`（推荐回放/大结果集）：每行一个帧 JSON（同上字段），
  `Content-Type: application/x-ndjson`，逐行 flush；
- `format=binary`：自描述定长记录流，每条记录为
  `u32LE channel_len | channel UTF-8 | i64LE ts | u64LE seq | u32LE payload_len | payload`，
  `Content-Type: application/x-framed-frames`。

示例（NDJSON 逐行）：

```bash
curl -sN 'http://localhost:8080/v1/snapshots/$SID/frames?channel=vehicle-07&from=0&to=9999999999999999&format=ndjson'
```

### 6. 压实

```bash
# 同步触发一个压实周期（门闩被占用时快速返回 gate_busy，后台会稍后自动完成）
curl -s -X POST http://localhost:8080/v1/compact -H 'Content-Type: application/json' -d '{"wait":true}'
# 仅调度后台压实
curl -s -X POST http://localhost:8080/v1/compact -d '{"wait":false}'
```

### 7. 热冷双卷与迁冷（migrate-to-cold）

服务维护两个相互独立的持久卷：**热卷**（`HOT_DATA_DIR`，缺省即 `DATA_DIR`，
原 `frames.db` / `payload*.dat` 布局不变）与**冷卷**（`COLD_DATA_DIR`，
缺省 `<HOT>/cold`；Compose 中是独立命名卷 `frame-repo-cold-data` 挂载到
`/data/cold`）。所有新写入批与区间抹除仍只落热卷；迁冷把热卷中
`ts <= cutoff` 的**当前有效帧**（跨卷同键取大序号后的生效胜者、且未被抹除）
流式复制到冷卷，并**保留原写入序号**——迁冷不分配、不消耗任何新序号。

```bash
# 把通道 vehicle-07 中 ts <= 截止微秒 的有效帧迁入冷卷（通道可选）
curl -s -X POST http://localhost:8080/v1/volumes/cold/migrate \
  -H 'Content-Type: application/json' \
  -d '{"channel":"vehicle-07","cutoff":1733700000000000}'
# 200 {"ok":true,"kind":"migrate_to_cold","cutoff":...,"channel":"vehicle-07",
#      "moved":128,"payload_bytes":262144,"seq":42,"max_seq":42,
#      "hot":{...},"cold":{...}, "hot_net_payload_bytes":...,"cold_net_payload_bytes":...}

# 缺省通道 = 全仓；cutoff 缺省 = int64 上界（整仓清扫）
curl -s -X POST http://localhost:8080/v1/migrate-to-cold -d '{"cutoff":1733700000000000}'

# 查询参数 / GET 别名（便于无 body 的客户端）
curl -s 'http://localhost:8080/v1/migrate?cutoff=1733700000000000&channel=vehicle-07'

# 只预演不落盘
curl -s -X POST http://localhost:8080/v1/migrations -d '{"cutoff":...,"dry_run":true}'

# 查看两卷统计 / 最近迁冷结果与历史
curl -s http://localhost:8080/v1/volumes | python3 -m json.tool
curl -s http://localhost:8080/v1/migrations | python3 -m json.tool
```

路径/字段别名（任一即可）：

- 路径：`POST /v1/volumes/cold/migrate`（规范）、`/v1/migrate-to-cold`、
  `/v1/migrate_to_cold`、`/v1/migrate-cold`、`/v1/migrate`、`/v1/migrations`、
  `/v1/migration`、`/v1/cold/migrate`、`/v1/volumes/migrate`、
  `/v1/storage/migrate-to-cold`、`/v1/frames/migrate-to-cold` 及
  `/api/v1/...`、`/migrate-to-cold` 等；GET 同名动作路径接受查询参数。
- 截止字段：`cutoff` / `cutoff_us` / `cutoff_ts` / `max_ts` / `until` /
  `up_to` / `before` / `deadline` / `to` / `t1` / `end` / `ts` 等。
- 通道字段沿用 `channel` / `ch` / `channel_id` 等；也可用 `channels: ["a","b"]`
  一次迁多个通道（逗号分隔字符串亦可）。
- 响应计数键同时给出 `moved` / `count` / `frames` / `migrated` /
  `moved_rows` / `migrated_frames`，字节键给出 `payload_bytes` / `moved_bytes`
  / `bytes`。

参数非法（截止不是整数或超出 int64、通道为空/超长/类型错误等）一律 **400**
（`invalid_timestamp` / `invalid_channel` / `invalid_request`），在触碰存储前
拒收，**不改任何状态、不消耗序号**。

迁冷后的语义保证：

- **新批仍写热卷**；同一 `(channel, ts)` 跨卷重复时以**较大序号**版本为有效，
  读流与统计都按此归卷；
- 区间抹除的 `erase` 记录只在热卷，但掩码谓词同时作用于两卷：抹除序号 `e`
  屏蔽两卷中 `w <= e` 的帧；抹除之后（`w > e`）才补入热卷的早时刻帧照常可见，
  随后可再次迁冷；
- 快照与 `GET /v1/frames` 读流跨两卷合并，按 `ts` 升序、每键只输出生效版本，
  分块流式、无重行；三种输出格式（json/ndjson/binary）与原接口完全一致，
  帧内 `seq` 仍是其原始写入批序号；
- 迁冷为分块（≤256 行或 ≈4 MiB/块）流式搬运：载荷先追加并 fsync 到冷卷生成
  文件，冷库事务提交后才删除热库行；读、迁冷、压实的额外内存只与单帧/块大小
  有关，不随卷容量增长；
- 迁冷本身不持有快照门闩，可与慢快照流、并发写入/抹除交错；迁冷后会调度一次
  后台压实回收热卷已迁出的载荷空间。

## 部署与持久卷

`docker-compose.yml` 使用两个独立的命名卷：

- `frame-repo-data` → 容器内 `/data`：**热卷**，`/data/frames.db`、
  `/data/payload*.dat` 等原单卷文件位置完全不变（旧数据直接挂载即兼容）；
- `frame-repo-cold-data` → 容器内 `/data/cold`：**冷卷**，存放
  `/data/cold/frames.db` 与冷载荷生成文件。

重建/重启容器不丢数据；迁冷只是把早期有效帧搬到冷卷，逻辑读仍跨两卷合并。
备份时建议先 `POST /v1/compact` 或停服，再分别备份两个卷（热卷主库
`/data/frames.db` 与冷卷 `/data/cold/frames.db`）。

环境变量：

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `DATA_DIR` | `/data` | 热卷数据目录（`frames.db` 等，保持原约定） |
| `HOT_DATA_DIR` | `$DATA_DIR` | 热卷目录（显式覆盖） |
| `COLD_DATA_DIR` | `<HOT_DATA_DIR>/cold` | 独立冷卷目录；Compose 设为 `/data/cold` 并挂载独立命名卷 |
| `LISTEN_PORTS` | `8080`（镜像内为 `8080,8000`） | 监听端口，逗号分隔 |
| `MAX_BATCH_BYTES` | `536870912` | 单个 HTTP 请求体上限 |
| `LOG_LEVEL` | `INFO` | 日志级别 |

本地直接运行（无 Docker 时，冷卷自动落在 `./.localdata/cold`）：

```bash
DATA_DIR=./.localdata LISTEN_PORTS=8080 python3 -m app.server
# 也可显式指定两个独立目录：
HOT_DATA_DIR=./.localdata/hot COLD_DATA_DIR=./.localdata/cold \
  LISTEN_PORTS=8080 python3 -m app.server
```

Compose 暴露 `8080` 与 `8000` 两个宿主机端口；容器网络内服务名
`frame-repo`（网络 `frame-repo-net`）。

## 目录结构

```
app/
  store.py    # SQLite/WAL 单卷引擎 FrameStore + 热冷双卷门面 DualFrameStore
              # （序号、可见性、跨卷合并读、分块迁冷、双卷 GC+VACUUM 压实、崩溃恢复）
  server.py   # HTTP 路由、别名、迁冷 API、快照管理、分块流式编码、进程生命周期
tests/
  selftest.py       # 端到端回归（语义/并发 oracle/容量/崩溃恢复，单卷布局）
  cold_selftest.py  # 热冷双卷迁冷专项端到端测试
Dockerfile
docker-compose.yml  # frame-repo-data -> /data（热），frame-repo-cold-data -> /data/cold（冷）
```

## 验证过的场景（tests/selftest.py 与 tests/cold_selftest.py）

原回归（`tests/selftest.py`，196 项）全部保持通过：

- 批内重复/载荷边界/非法字段整批 400 且不消耗序号；
- 乱序写入 → 闭区间时间升序；JSON/NDJSON/二进制三种格式往返；
- 跨批同键取大序号；抹除闭区间边界与 `seq` 屏蔽规则；抹除后补传可见；
- 快照定格、关闭后 410、慢流期间压实返回 `gate_busy`、流读完且快照关闭后压实成功；
- 6 写线程 + 2 抹除线程 + 3 读线程并发，独立回放 oracle 比对全部可见键与载荷，
  序号恰好等于被接受变更数，压实前后一致，`PRAGMA integrity_check=ok`；
- 3000×2 KiB + 8 区间抹除 + 300 键重写后的容量断言
  `volume <= 1.1*net + 2MiB`，并含 64 KiB/4 KiB/1 B 等载荷规模的开销测量；
- 3 轮 `kill -9`（写 + 压实并发）后同卷重启：已回执帧全部可读、序号持续递增、
  连续重启稳定；启动清理 `.tmp`/`etilqs_*` 残留。

双卷迁冷专项（`tests/cold_selftest.py`）覆盖：

- 迁冷别名/GET 形式/`dry_run`；非法 cutoff/channel 一律 400 且统计与状态不变；
  迁冷计数与字节数精确，响应保留原 `seq` 且全局序号不增；
- 热/冷净载荷按生效版本所在卷精确归属；`/v1/volumes`、`/v1/migrations` 可用；
  直接核验两库身份：迁移行以原序号落入冷库、热库胜者行删除、无跨卷重复身份；
- 跨卷同键取大序号（热重写胜、再迁冷后旧冷版本被 GC）；抹除同时屏蔽两卷帧；
  抹除后补入热卷的早时刻帧可见并可再迁；快照在迁冷前后定格一致；
- 400×4 KiB 慢 chunked 流持有时并发迁冷与压实：迁冷成功、压实 `gate_busy`、
  流完整有序无重且载荷/序号正确；
- 4 写 + 1 抹除 + 2 读 + 迁冷循环并发 ~15 s：零错误、序号等于接受变更数、
  跨卷 oracle 键集与载荷一致、两库无重复身份、压实后不变、integrity ok；
- 2000×2 KiB 早期帧 + 400×2 KiB 晚期帧 + 8 抹除 + 100 重写后 bulk 迁冷 + 压实：
  热卷 `864256 <= 819200*1.1+2MiB`（ratio 1.055）、冷卷 `2361344 <=
  2299904*1.1+2MiB`（ratio 1.027），且各自 `volume <= net + 1MiB` 紧回收；
- 3 轮 `kill -9`（写 + 迁冷 + 压实并发）挂同一对双卷重启：每轮已回执帧逐帧
  校验、序号单调递增、重启后两库无重复身份、双库 integrity ok；确定性“已回执
  迁冷后立即强杀”场景下 120 帧全部留在冷卷且载荷完整；两卷注入 `.tmp`/
  `etilqs_*` 与 300 KiB 撕裂载荷尾后重启：残留清理、尾截断、数据完整、
  压实后分卷容量仍达标；连续多次重启稳定；
- 专项 C9：先把 80 帧全部迁入冷卷，再下抹除区间（屏蔽冷卷帧）与抹除后热卷
  早时刻补传，强停后两次重启：被抹冷帧不重现、抹除后补传可见、序号持续递增、
  两库无重复身份且 integrity ok；
- 仅设 `DATA_DIR` 的旧布局自动在 `$DATA_DIR/cold` 建冷卷并完成迁冷与计量；
  `docker-compose.yml` 声明热/冷两个独立命名卷与 `COLD_DATA_DIR`。

（`tests/cold_selftest.py` 共 185 项断言，`tests/selftest.py` 196 项，全部通过。）
