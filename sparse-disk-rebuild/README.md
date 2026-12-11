# sparse-disk-rebuild

从分批送达的压缩归档中重建故障磁盘稀疏镜像的 HTTP 服务（TypeScript + Node.js，零运行时依赖）。

## 要解决的问题

- 归档由若干**区段**组成，每个区段声明自己覆盖的磁盘字节范围，按送达顺序覆盖。
- 上传连接尚未结束时，运维人员就能并发发起并完成独立的任意范围查询，读回有效位置的实际字节，并区分**损坏位置**与**从未覆盖的空洞**。
- 区段校验完成前，查询持续返回该区段到来前的状态；校验通过后，新内容一次性覆盖整个声明范围（单次查询只能看到更新前或更新后的完整状态，看不到中间态）。
- 压缩内容提前结束、展开长度不符或完整性校验失败时，只要区段边界仍可确定，**整个声明范围**（包括原先有旧数据或空洞的位置）都标为损坏；范围之外照常可读；后续有效区段只更新自身覆盖的部分。
- 单进程、流式处理：288 MiB 区段全程不进内存，进程从启动到退出峰值 RSS < 192 MiB。

## 快速开始

```bash
npm install
npm run replay
```

`npm run replay` 会编译 TypeScript，在本地生成归档并自动完成三轮对照重放（每轮都是独立的全新服务进程）：

1. **完整区段**（声明展开大小 288 MiB，gzip 完整有效）；
2. **末尾校验失败**（翻转 gzip 尾部字节，CRC32/ISIZE 校验失败）；
3. **压缩内容提前结束**（归档尾部截断，载荷短于帧头声明）。

每轮都包含“一路慢速上传、另一路在上传结束前反复查询”的并发验收，以及发布后的数据回读、损坏/空洞语义、跨界查询、补丁区段局部覆盖和峰值 RSS 检查。本机实测三轮总用时约 8 秒（不含 `npm install`），36 项检查全部通过，峰值 RSS 约 102 MiB。

### 大元数据（200 MiB HEAD）对照

```bash
npm run replay:big        # 或 node dist/replay.js --big
```

两轮对照，各用独立的全新服务进程，全程 80 秒内完成（本机实测约 24 秒）：

- **A. 合法归档**：HEAD 元数据为恰好 200 MiB 的 UTF-8 JSON（含多字节字符），SEGM 为有效 gzip 区段。要求：上传成功，回执中给出完整元数据长度与 SHA-256，`GET /metadata` 能逐字节回读全部 200 MiB（与归档源字节一致），区段结果与数据模式正确；上传未结束时并发查询仍能独立完成。
- **B. 仅元数据末尾损坏**：同一归档只把 HEAD 载荷末尾 16 字节写坏。要求：返回归档错误（HTTP 400），不落任何元数据文件、不发布任何区段，原有字节/空洞保持原样（整盘仍为空洞）；上传未结束时并发查询仍能独立完成。

两轮都要求单进程从启动到退出的峰值 RSS ≤ 192 MiB，且上传期间 `/metadata` 的独立探测不会阻塞上传连接。

可调环境变量：`BIG_META_MIB`（默认 200）、`BIG_SEG_MIB`（默认 32）、`BIG_PACE_MS`（上传节流，默认 4）、`SERVER_OLD_SPACE_MB`（默认 96）。

## 归档格式 SAX1（自定义）

小端序，由一串帧组成。每帧 = 64 字节定长帧头 + 帧头声明长度的载荷。

| 偏移 | 长度 | 内容 |
| --- | --- | --- |
| 0 | 4 | 魔数 `SAX1` |
| 4 | 1 | 帧类型：`1=HEAD` `2=SEGM` `3=EOFA` |
| 5 | 3 | 保留（写 0） |
| 8 | 8 | 磁盘偏移 `offset`（u64 LE） |
| 16 | 8 | 展开长度 `expandedLength`（u64 LE） |
| 24 | 8 | 紧随帧头的载荷字节数 `payloadLength`（u64 LE） |
| 32 | 32 | 保留（写 0） |

- **HEAD**（恰好一个，必须是第一帧）：载荷为 UTF-8 JSON 元数据，至少可含 `diskSize`、`blockSize`、`segments`。
- **SEGM**（0..n 个）：`offset`/`expandedLength` 声明覆盖的磁盘字节范围，二者都必须按 4096 字节对齐；载荷是一段完整 gzip 流，解压后的明文必须**恰好**等于 `expandedLength` 字节。gzip 尾部自带 CRC32 与 ISIZE，由 zlib 在流式解压时强制校验，服务端再叠加“实际展开长度 === 声明长度”的二次核对。
- **EOFA**：结束帧，载荷长度必须为 0。连接在 EOFA 之前干净关闭时，已完整处理的帧仍然有效。

本地生成归档（全程流式，不缓存整段明文）：

```bash
# 完整区段：磁盘偏移 64 MiB，展开 288 MiB，内容为可逐块验证的确定性模式
node dist/generate.js --out good.sax1 --disk-size 512MiB \
  --seg 64MiB:288MiB:pattern

# 末尾校验失败版本（翻转 gzip 尾部字节）
node dist/generate.js --out bad-flip.sax1 --disk-size 512MiB \
  --seg 64MiB:288MiB:pattern --bad flip

# 压缩内容提前结束版本（截断归档末尾 256 字节）
node dist/generate.js --out bad-truncate.sax1 --disk-size 512MiB \
  --seg 64MiB:288MiB:pattern --bad truncate

# 固定字节填充的小补丁区段（fill 取十进制字节值，171 = 0xAB）
node dist/generate.js --out patch.sax1 --disk-size 512MiB \
  --seg 80MiB:8MiB:fill:171

# 200 MiB 元数据（恰好 N 字节的 UTF-8 JSON；含多字节字符）
node dist/generate.js --out big.sax1 --disk-size 512MiB \
  --seg 64MiB:32MiB:pattern --head-size 200MiB

# 只把 HEAD 载荷末尾写坏（帧头与其余帧原样）
node dist/generate.js --out big-bad.sax1 --disk-size 512MiB \
  --seg 64MiB:32MiB:pattern --head-size 200MiB --bad meta-tail
```

## HTTP 接口

| 方法与路径 | 说明 |
| --- | --- |
| `GET /health` | 存活探测，返回 `{"ok":true}` |
| `GET /stats` | 计数器与进程峰值 RSS（`peakRssKiB`，本进程 VmHWM；Linux 上 `resourceUsage().maxRSS` 会继承父进程 RSS 高水位，故不采用） |
| `GET /range?offset=<n>&length=<n>[&metadata=1]` | 任意范围查询，参数必须 4096 对齐；`metadata=1` 只返回清单不返回数据字节 |
| `GET /metadata` | 回读最近一次成功接收的 HEAD 元数据原字节（`content-length` 为元数据长度、`x-metadata-sha256` 为其 SHA-256）；HEAD 尚未完整接收或校验失败时返回 400 |
| `POST /archive` | 以请求体流式上传一个 SAX1 归档，响应为 `{ meta, outcomes, eofReceived }`：`meta.length`/`meta.sha256` 为 HEAD 元数据的字节数与摘要 |

### RDR1 查询响应（二进制，小端序）

```
+----------+--------------------------------+----------------------------------+
| 4 魔数   | 4 manifest 长度（u32 LE）       | UTF-8 JSON manifest              |
| 'RDR1'   |                                | 随后按序拼接各 data 帧的实际字节 |
+----------+--------------------------------+----------------------------------+
```

manifest 形如：

```json
{
  "diskSize": 536870912,
  "offset": 67108864,
  "length": 301989888,
  "dataIncluded": true,
  "frames": [
    { "type": "hole",    "offset": 0,      "length": 4194304 },
    { "type": "data",    "offset": 4194304,"length": 4194304, "segmentId": 1 },
    { "type": "corrupt", "offset": 8388608,"length": 4194304 }
  ]
}
```

- 帧按磁盘偏移连续排列，覆盖整个查询范围；`hole`/`corrupt` 帧不占数据字节。
- `dataIncluded:false`（即 `metadata=1`）时响应在 manifest 后立即结束。
- 同一状态的相邻块会合并为一个帧。

### 手动联调示例

```bash
node dist/server.js --port 8080 --data-dir ./data --disk-size 512MiB
curl -s -X POST --data-binary @good.sax1 http://127.0.0.1:8080/archive
curl -s "http://127.0.0.1:8080/range?offset=67108864&length=4096" -o rdr1.bin
curl -s http://127.0.0.1:8080/stats
```

## 关键设计与保证

### 1. 三态块映射 + 版本快照

磁盘按 4096 字节分块，每块三态：`HOLE(0)` / 有效（值为发布它的区段 id）/ `CORRUPT(-1)`。映射是定长 `Int32Array`（512 MiB 盘仅 131072 项、512 KiB）。

- 区段**完整解压、gzip 校验、长度核对全部通过且明文落盘后**，才复制当前数组、`fill` 整个声明范围、原子切换版本指针。
- 查询开始时抓取版本引用与当时的区段注册表副本；旧版本数组与已发布的不可变区段文件在查询期间始终可读，因此单次查询只会看到一次区段更新前或更新后的完整状态。
- 校验失败走同一条发布路径，只是写入的值是 `CORRUPT`，所以“整段损坏”同样是原子生效，且会覆盖该范围内此前的有效数据或空洞标记。

### 2. 全链路流式与背压

- 上传请求体经带 128 KiB 高水位的缓冲读取器（paused mode，队列到水位即停止 `read()`，余量留在 socket 缓冲）喂给消费者；HEAD 载荷直接写盘并增量校验，SEGM 载荷喂给 `zlib.createGunzip()`，解压输出直接写入区段临时文件。socket、解压、磁盘之间层层反压，任何时刻内存中只有小块数据。
- 查询响应中的数据字节来自区段文件的 `createReadStream({start,end})` 定长切片，不经过整块缓冲；`/metadata` 同样用文件流回读。
- 校验失败也会先把当前帧的压缩载荷排空（或在连接截断时捕获读取错误），保证帧边界不错位，后续帧/响应仍可解析。HEAD 非法时同样把整个请求体读完后才返回归档错误，避免客户端看到连接重置。

### 3. 大 HEAD 元数据（200 MiB 级）

HEAD 载荷**从不整体进入内存**：读入的同时写入 `head.json` 并累计 SHA-256；`HeadMetadataValidator` 逐字节增量校验严格 UTF-8 与 JSON 语法（拒绝过长编码、代理项、控制字符、非法数字/转义等），并顺带提取顶层 `diskSize`，全程只有一个状态机、常数内存。校验失败即删除临时文件、不发布任何区段，并把归档剩余部分丢弃式排空后返回 400。成功回执给出元数据长度与 SHA-256，`GET /metadata` 按原字节完整回读。

### 4. 内存预算

进程内不存在与区段/元数据大小同阶的缓冲：288 MiB 明文只存在于磁盘上的区段文件，200 MiB 元数据只存在于 `head.json`。主要内存为 Node 基线、V8 堆与小块流缓冲。验收器启动服务时附加 `--max-old-space-size=96`（可用环境变量 `SERVER_OLD_SPACE_MB` 覆盖），实测峰值 RSS 约 88–106 MiB，稳定低于 192 MiB。`peakRssKiB` 取自本进程的 `/proc/self/status:VmHWM`——Linux 上 `resourceUsage().maxRSS` 会继承父进程 RSS 高水位，会让测量值随启动者内存占用漂移，故不使用。

### 5. 上传互斥

多个上传连接由一个 Promise 互斥链串行摄入，使跨连接的区段送达顺序与连接内顺序一致，避免并发发布互相穿插。

## 目录结构

```
src/
  format.ts        SAX1 帧头编解码、对齐校验、确定性测试数据模式
  blockmap.ts      三态块映射、不可变版本发布
  sax-reader.ts    请求体流式帧读取器（背压 + 帧边界 + 出错后丢弃式排空）
  head-metadata.ts HEAD 元数据的增量 UTF-8 / JSON 校验器（常数内存）
  storage.ts       HEAD 流式落盘与校验、解压落盘、校验失败标损、原子发布、快照范围查询
  server.ts        HTTP 服务与 RDR1 响应编码（含 /metadata 回读）
  generate.ts      本地归档生成器（含 flip / truncate / meta-tail 损坏模式、--head-size）
  replay.ts        三轮对照重放验收器（并发查询、语义断言、RSS 采集）+ --big 入口
  big-replay.ts    200 MiB 大元数据两轮对照验收器
```

## 说明与限制

- 所有偏移与长度均按 4096 字节对齐，这是块映射的最小粒度。
- 服务启动时会清空 `--data-dir` 后重建（该目录只存放本次运行的区段文件）。
- 区段文件不可变且按区段 id 命名；损坏区段不落任何明文文件。
- 服务监听 `127.0.0.1`，定位为本地运维工具，未包含鉴权与 TLS。
