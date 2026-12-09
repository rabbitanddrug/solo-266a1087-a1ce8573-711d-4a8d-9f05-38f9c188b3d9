# 采样帧仓 HTTP API（Sampling Frame Repository）

面向路测车乱序回传采样帧的**持久卷**帧仓服务：整批写入多帧（通道 + 微秒时间戳 +
1 B～256 KiB 二进制载荷）、按通道与微秒闭区间抹除禁采时段、基于提交点（快照）按时间
升序流式回放，并在无快照/在途流时在线压实，使卷占用收敛到
`有效净载荷 × 1.1 + 2 MiB` 以内。

- 纯 Python 3 标准库实现（HTTP + SQLite/WAL），无第三方依赖；
- 数据全部落在持久卷 `/data`（Docker Compose 命名卷 `frame-repo-data`）；
- 崩溃安全：写入/压实中途 `SIGKILL`、残留截断或临时文件后，挂原卷重启，
  已回执改动保持有效、序号单调递增，未完成的改动不生效；
- 读与压实均为流式/有界内存，额外内存不随仓总容量增长。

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
python3 tests/selftest.py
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
- 压实锚定序号 `H`：删除同键旧版本、删除被 `seq <= H` 的抹除屏蔽的帧、并把已纳入
  `H` 的抹除记录物化后删除；`seq > H` 的并发新变更原样保留。随后
  `wal_checkpoint(TRUNCATE)` + `VACUUM` 重建库文件回收空间。
- 破坏性压实仅在**无未关快照且无在途流**时取得写门闩；否则本次返回
  `compacted:false, reason:"gate_busy"`，后台会在门闩清空后自动完成。
  在线压实与并发写入、抹除、慢快照流互不失败、不丢已确认数据。
- 门闩清空后的完整压实使卷总字节满足
  `volume_bytes <= net_payload_bytes * 1.1 + 2 MiB`。
  `GET /v1/stats` 同时返回 `max_seq`、`net_payload_bytes`（当前有效净载荷）与
  `volume_bytes`（卷目录全部文件字节数）。

### 崩溃恢复

- 所有提交走 SQLite WAL + `synchronous=FULL`，事务提交即持久；HTTP 回执在提交之后。
- 强停发生在事务提交前 → 事务回滚，该变更不生效；发生在提交后 → 重启后有效。
- 启动时自动恢复热 WAL；清理卷上 `*.tmp`、`*.vacuum`、`etilqs_*` 等残留临时文件；
  序号取自持久计数器与库内容，连续重启不回退。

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
  "net_payload_bytes": 1048576,   // 有效净载荷字节（别名 effective_payload_bytes）
  "volume_bytes": 1310720,        // 卷总字节（别名 disk_bytes/total_bytes）
  "db_bytes": 1310720, "wal_bytes": 0, "shm_bytes": 32768,
  "snapshots_open": 0, "active_streams": 0,
  "compaction": {"cycles": 3, "last": {...}, "last_error": null}
}
```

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

## 部署与持久卷

`docker-compose.yml` 使用命名卷 `frame-repo-data`（挂载到容器内 `/data`），
重建/重启容器不丢数据；如需备份，直接备份该卷或 `/data/frames.db`
（建议先 `POST /v1/compact` 或停服后拷贝）。

环境变量：

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `DATA_DIR` | `/data` | 卷内数据目录（`frames.db` 等） |
| `LISTEN_PORTS` | `8080`（镜像内为 `8080,8000`） | 监听端口，逗号分隔 |
| `MAX_BATCH_BYTES` | `536870912` | 单个 HTTP 请求体上限 |
| `LOG_LEVEL` | `INFO` | 日志级别 |

Compose 暴露 `8080` 与 `8000` 两个宿主机端口；容器网络内服务名
`frame-repo`（网络 `frame-repo-net`）。

## 目录结构

```
app/
  store.py    # SQLite/WAL 存储、序号、可见性查询、门闩、GC+VACUUM 压实
  server.py   # HTTP 路由、别名、快照管理、分块流式编码、进程生命周期
tests/
  selftest.py # 端到端自测（语义/并发 oracle/容量/崩溃恢复）
Dockerfile
docker-compose.yml
```

## 验证过的场景（tests/selftest.py）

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
