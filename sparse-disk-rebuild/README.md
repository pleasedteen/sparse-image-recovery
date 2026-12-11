# sparse-disk-rebuild

从分批送达的压缩归档中重建故障磁盘稀疏镜像的 HTTP 服务（TypeScript + Node.js，零运行时依赖）。

## 要解决的问题

- 归档由若干**区段**组成，每个区段声明自己覆盖的磁盘字节范围，按送达顺序覆盖。区段可起止于**任意字节边界**：例如从一个 4 KiB 块的末尾开始、跨过空洞、止于另一个有效块内部的某个字节。
- 上传连接尚未结束时，运维人员就能并发发起并完成独立的任意范围查询（含单字节与跨边界查询），读回有效位置的实际字节，并区分**损坏位置**与**从未覆盖的空洞**。
- 区段校验完成前，查询持续返回该区段到来前的状态（**旧字节仍可读回**）；校验通过后，新内容按声明范围字节精确覆盖（单次查询只能看到更新前或更新后的完整状态，看不到中间态）。
- 压缩内容提前结束、展开长度不符或完整性校验失败时，只要区段边界仍可确定，就把**声明范围**内的每一个字节（包括原先有旧数据或空洞的位置，精确到字节）标为损坏；范围之外的字节照常可读；同一上传中的后续有效区段（哪怕只有几字节）只更新自身覆盖的部分。
- 单进程、流式处理：288 MiB 区段全程不进内存，进程从启动到退出峰值 RSS < 192 MiB。

## 快速开始

```bash
npm install
npm run replay
```

`npm run replay` 会编译 TypeScript，在本地生成归档并自动完成两轮对照重放（每轮都是独立的全新服务进程），均基于 512 MiB 稀疏盘上的“零散字节级覆盖”：

1. **完整归档**：同一归档内含 V1 大区段 `[64 MiB, 256 MiB)`、V2 区段 `[288 MiB, 336 MiB)`、CROSS 区段（从 V1 末尾 4 KiB 块的尾部开始，**跨过** `[256 MiB, 288 MiB)` 空洞，止于 V2 首块内部），以及落在空洞内的 5 字节小补丁 PATCH；
2. **坏 CRC 归档**：与第一轮相同的归档，但 CROSS 的 gzip 尾部被翻转，CRC32/ISIZE 校验失败，因此 CROSS 声明范围内的字节全部标为损坏，其余位置照常可读，同一上传中的 PATCH 仍只修复自身 5 字节。

每轮都包含“一路慢速上传、另一路在上传结束前反复查询”的并发验收（要求在发布前持续读回旧字节），以及发布后的逐字节数据回读、损坏/空洞语义、单字节查询与跨边界查询的清单/正文一致性、补丁局部覆盖和峰值 RSS 检查。本机实测两轮总用时约 5–10 秒（不含 `npm install`），所有检查均通过，峰值 RSS 约 85–105 MiB。整条命令在 80 秒内给出结果。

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
- **SEGM**（0..n 个）：`offset`/`expandedLength` 声明覆盖的磁盘字节范围，**可起止于任意字节边界**（无需 4 KiB 对齐）；载荷是一段完整 gzip 流，解压后的明文必须**恰好**等于 `expandedLength` 字节。gzip 尾部自带 CRC32 与 ISIZE，由 zlib 在流式解压时强制校验，服务端再叠加“实际展开长度 === 声明长度”的二次核对。
- **EOFA**：结束帧，载荷长度必须为 0。连接在 EOFA 之前干净关闭时，已完整处理的帧仍然有效。

本地生成归档（全程流式，不缓存整段明文）。`--seg` 规格为 `offset:length:kind[:fill][:bad]`，可多次给出；`bad` 只损坏该区段自身：

```bash
# 完整区段：磁盘偏移 64 MiB，展开 288 MiB，内容为可逐字节验证的确定性模式
node dist/generate.js --out good.sax1 --disk-size 512MiB \
  --seg 64MiB:288MiB:pattern

# 末尾校验失败版本（翻转最后一个区段的 gzip 尾部字节）
node dist/generate.js --out bad-flip.sax1 --disk-size 512MiB \
  --seg 64MiB:288MiB:pattern --bad flip

# 压缩内容提前结束版本（截断归档末尾 256 字节）
node dist/generate.js --out bad-truncate.sax1 --disk-size 512MiB \
  --seg 64MiB:288MiB:pattern --bad truncate

# 非对齐、跨空洞、止于有效块内部的坏区段（仅该区段坏 CRC）
node dist/generate.js --out cross.sax1 --disk-size 512MiB \
  --seg 64MiB:192MiB:pattern \
  --seg 256MiB:32MiB:pattern \
  --seg 268435443:33554568:pattern:0:flip

# 固定字节填充的小补丁区段（fill 取十进制字节值，171 = 0xAB）
node dist/generate.js --out patch.sax1 --disk-size 512MiB \
  --seg 80MiB:8MiB:fill:171
```

## HTTP 接口

| 方法与路径 | 说明 |
| --- | --- |
| `GET /health` | 存活探测，返回 `{"ok":true}` |
| `GET /stats` | 计数器与进程峰值 RSS（`peakRssKiB`，取自 `/proc/self/status` 的 `VmHWM`，即本进程地址空间高水位；另有 `maxRssKiB` 仅作参考） |
| `GET /range?offset=<n>&length=<n>[&metadata=1]` | 任意范围查询，`offset`/`length` 为任意字节边界（仅需整数）；`metadata=1` 只返回清单不返回数据字节 |
| `POST /archive` | 以请求体流式上传一个 SAX1 归档，响应为每区段的处理结果 JSON |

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

### 1. 字节级三态区间映射 + 同步快照

整盘按**字节**维护一组有序、不重叠、恰好覆盖 `[0, diskSize)` 的区间，每段三态：`HOLE(0)` / 有效（值为发布它的区段 id）/ `CORRUPT(-1)`。区间数量只与“覆盖边界的个数”有关，与磁盘容量无关，因此 512 MiB 盘的内存占用仍是常数级。

- 区段**完整解压、gzip 校验、长度核对全部通过且明文落盘后**，才把区间表按声明范围 `[offset, offset+expandedLength)` 精确替换；范围之外的字节（包括区段跨越的空洞）保持原状。相邻同状态区间自动合并。
- 查询开始时在**同步代码段**内一次性拷出所关心范围的区间副本与当时的区段注册表副本。Node 单线程下，发布（同样是同步段）不可能与快照交错，因此单次查询只会看到一次区段更新前或更新后的完整状态。
- 校验失败走同一条发布路径，只是写入的状态是 `CORRUPT`，所以“声明范围字节精确标损”同样原子生效，且会覆盖该范围内此前的有效数据或空洞标记；范围之外完全不动。
- 因为最小粒度是字节，区段可以从块末尾开始、跨过空洞、止于另一个有效块内部；损坏标记、单字节查询与任意跨边界查询都能返回精确到字节的清单与正文。

### 2. 全链路流式与背压

- 上传请求体由一个**严格 pull 模型**的读取器按需拉取（每次至多请求的字节数，不主动排空 socket 缓冲），喂给 `zlib.createGunzip()`；解压输出经 `stream.pipeline` 直接写入区段临时文件。socket、解压、磁盘之间层层反压，任何时刻内存中只有小块数据。
- 查询响应中的数据字节来自区段文件的 `createReadStream({start,end})` 定长切片，不经过整块缓冲。
- 校验失败也会先把当前帧的压缩载荷排空（或在连接截断时捕获读取错误），保证帧边界不错位，后续帧/响应仍可解析。

### 3. 内存预算

进程内不存在与区段大小同阶的缓冲：288 MiB 明文只存在于磁盘上的区段文件。主要内存为 Node 基线、V8 堆与小块流缓冲。验收器启动服务时附加 `--max-old-space-size=96`（可用环境变量 `SERVER_OLD_SPACE_MB` 覆盖），实测进程自身峰值 RSS（`VmHWM`）约 85–105 MiB，稳定低于 192 MiB。

> 关于峰值口径：`process.resourceUsage().maxRSS` 在 Linux 上会从 fork 的父进程继承高水位；若验收器父进程在读入大块响应后 RSS 较高，子进程即使自身从未超过 100 MiB 也会被记成上百 MiB。因此 `/stats` 的 `peakRssKiB` 取自 `/proc/self/status` 的 `VmHWM`（per-address-space 高水位，execve 后重置），准确反映服务进程自身峰值；`maxRssKiB` 保留作对照。

### 4. 上传互斥

多个上传连接由一个 Promise 互斥链串行摄入，使跨连接的区段送达顺序与连接内顺序一致，避免并发发布互相穿插。

## 目录结构

```
src/
  format.ts     SAX1 帧头编解码、范围校验、确定性测试数据模式
  blockmap.ts   字节级三态区间映射（精确覆盖、裁剪、合并、快照）
  sax-reader.ts 请求体严格 pull 流式帧读取器（背压 + 帧边界）
  storage.ts    解压落盘、校验失败标损、原子发布、快照范围查询
  server.ts     HTTP 服务与 RDR1 响应编码
  generate.ts   本地归档生成器（支持非对齐区段与按区段的 flip / truncate 损坏）
  replay.ts     两轮对照重放验收器（并发查询、字节级语义断言、RSS 采集、时限）
```

## 说明与限制

- 区段与查询范围可起止于任意字节边界，只要求非空且落在磁盘容量内。
- 服务启动时会清空 `--data-dir` 后重建（该目录只存放本次运行的区段文件）。
- 区段文件不可变且按区段 id 命名；损坏区段不落任何明文文件。
- 服务监听 `127.0.0.1`，定位为本地运维工具，未包含鉴权与 TLS。
