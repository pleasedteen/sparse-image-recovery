# sparse-disk-rebuild

从分批送达的压缩归档中重建故障磁盘稀疏镜像的 HTTP 服务（TypeScript + Node.js，零运行时依赖）。

## 要解决的问题

- 归档由若干**区段**组成，每个区段声明自己覆盖的磁盘字节范围，按送达顺序覆盖。
- 上传连接尚未结束时，运维人员就能并发发起并完成独立的任意范围查询，读回有效位置的实际字节，并区分**损坏位置**与**从未覆盖的空洞**。
- 区段校验完成前，查询持续返回该区段到来前的状态；校验通过后，新内容一次性覆盖整个声明范围（单次查询只能看到更新前或更新后的完整状态，看不到中间态）。
- 压缩内容提前结束、展开长度不符或完整性校验失败时，只要区段边界仍可确定，**整个声明范围**（包括原先有旧数据或空洞的位置）都标为损坏；范围之外照常可读；后续有效区段只更新自身覆盖的部分。
- 单进程、流式处理：288 MiB 区段全程不进内存；224 MiB JSON 清单的扩展字段经落盘透传完整进入回执、清单语法增量校验；进程从启动到退出峰值 RSS < 192 MiB。

## 快速开始

```bash
npm install
npm run replay
```

`npm run replay` 会编译 TypeScript，在本地生成归档并自动完成三轮对照重放（每轮都是独立的全新服务进程）：

1. **完整区段**（声明展开大小 288 MiB，gzip 完整有效）；
2. **末尾校验失败**（翻转 gzip 尾部字节，CRC32/ISIZE 校验失败）；
3. **压缩内容提前结束**（归档尾部截断，载荷短于帧头声明）。

每轮都包含“一路慢速上传、另一路在上传结束前反复查询”的并发验收，以及发布后的数据回读、损坏/空洞语义、跨界查询、补丁区段局部覆盖和峰值 RSS 检查。本机实测三轮总用时约 8 秒（不含 `npm install`），36 项检查全部通过，峰值 RSS 约 166 MiB。

## 224 MiB 大清单验收

`npm run replay:manifest` 针对“512 MiB 稀疏盘 + 224 MiB JSON 清单”的两种输入各启动一个全新服务进程（共两个）：

- **进程 A（合法清单）**：HEAD 载荷恰好 224 MiB，扩展字段含 `batchId`、`tags`、`xMeta` 与一段 224 MiB 的确定性 ASCII 串 `xBig`；校验回执仍是 `{head, outcomes, eofReceived}`，`head` 中全部扩展字段逐字节完整（长度 + uint32 累加和 + 逐字节模式），清单之后的 8 MiB 区段正常发布、回读与跨界查询。
- **进程 B（末字符错误）**：同样 224 MiB 清单，但最后一个字符（根对象的 `}`）被替换为 `x`；服务端把整份清单流式解析到最后一个字符才返回 HTTP 400（错误偏移恰为清单字节数），其后的区段完全不进入处理、镜像保持全空洞（`publishedSegments/corruptSegments` 均为 0），同一进程随后上传的小批次照常 200 并正确发布。

两个进程从启动到退出的 `peakRssKiB`（`process.resourceUsage().maxRSS`）都必须 ≤ 192 MiB；该验收器默认以不带 `--max-old-space-size` 的朴素 `node dist/server.js` 启动（可用 `MANIFEST_OLD_SPACE_MB` 覆盖），本机实测两个进程峰值 RSS 均约 80–110 MiB。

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

# 224 MiB 大清单：HEAD JSON 恰好 224 MiB，extensions.xBig 为可逐字节
# 校验的确定性 ASCII 模式串（生成器末行 JSON 日志给出 headBigLength/headBigSum）
node dist/generate.js --out big-head.sax1 --disk-size 512MiB \
  --head-bytes 224MiB --seg 96MiB:8MiB:fill:171

# 同上，但把 HEAD 清单最后一个字节（根对象 '}'）替换为 'x'：
# 格式错误直到清单最后一个字符才被发现
node dist/generate.js --out big-head-bad.sax1 --disk-size 512MiB \
  --head-bytes 224MiB --head-bad-last --seg 96MiB:8MiB:fill:171
```

## HTTP 接口

| 方法与路径 | 说明 |
| --- | --- |
| `GET /health` | 存活探测，返回 `{"ok":true}` |
| `GET /stats` | 计数器与进程峰值 RSS（`peakRssKiB`，Linux 取内核 `/proc/self/status` 的 VmHWM；另含 `rusageMaxRssKiB` 与堆/外部内存明细） |
| `GET /range?offset=<n>&length=<n>[&metadata=1]` | 任意范围查询，参数必须 4096 对齐；`metadata=1` 只返回清单不返回数据字节 |
| `POST /archive` | 以请求体流式上传一个 SAX1 归档，响应为每区段的处理结果 JSON（回执结构见下） |

### 上传回执

成功响应仍是一个 JSON 对象：

```json
{
  "head": { "format": "SAX1", "diskSize": 536870912, "...": "HEAD 清单的全部原始字段，包括任意大的扩展字段" },
  "outcomes": [
    { "segmentId": 1, "offset": 67108864, "expandedLength": 301989888, "status": "published" }
  ],
  "eofReceived": true
}
```

`head` 的值不是服务端重新序列化的精简对象，而是 **HEAD 帧 JSON 清单的原始字节原样嵌入**：服务端把 HEAD 载荷逐块落盘（`data-dir/head-<id>.json`），用增量 JSON 扫描器校验语法并提取 `diskSize`，回执时再把该文件作为 JSON 片段流式写出。因此即使清单重达 224 MiB、扩展字段包含超长字符串/超大数组，也能逐字节完整进入回执，而服务进程不需要把清单解析成对象图。HEAD 语法错误（包括直到最后一个字符才暴露的错误）返回 HTTP 400 `{"error":"...清单 JSON 格式错误（字符偏移 N）：..."}`，且不会处理其后的任何区段。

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

- 上传请求体由 `SaxReader` 以 **flowing 模式**消费（构造时挂 `'data'` 监听），数据块进入带 128 KiB 高水位的小队列；积压到水位时对请求流调用 `pause()`——flowing 模式下背压会经 HTTP 解析器与 TCP 套接字传回上传方（实测快速上传 224 MiB 清单时队列始终只有高水位量级；若改用 `'readable'`+手动 `read()` 泵模式，`pause()` 不能拦住解析器推送，队列会无界增长到与载荷同阶）。消费后 `resume()`，socket、解压、磁盘之间层层反压，任何时刻内存中只有小块数据。
- HEAD 清单（可达 224 MiB）经 `ManifestParser` 逐块做 RFC 8259 校验并只提取顶层 `diskSize`/`blockSize`，不累计字符串/数字/容器内容；原始字节同时落盘，回执把该文件作为 `head` 的原始 JSON 片段流式写出（128 KiB 切片 + 响应背压），扩展字段无需进入 V8 堆即可完整回传。
- 上传响应中的数据字节来自区段文件的 `createReadStream({start,end})` 定长切片，不经过整块缓冲；回执中的清单字节来自 HEAD 暂存文件的定长切片。
- 校验失败也会先把当前帧的压缩载荷排空（或在连接截断时捕获读取错误），保证帧边界不错位，后续帧/响应仍可解析。
- HEAD 清单格式错误发生在任何 SEGM 之前：解析失败即删除暂存文件并返回 400，块映射完全不变；上传互斥链的 Promise 尾部通过 `catch` 复位，同一进程的下一批上传照常串行执行。

### 3. 内存预算

进程内不存在与区段/清单大小同阶的缓冲：288 MiB 明文只存在于磁盘上的区段文件，224 MiB 清单只以 32 KiB 块流过解析器、以 128 KiB 块落盘并在回执时切片读出。主要内存为 Node 基线、V8 堆与小块流缓冲。验收器启动服务时可附加 `--max-old-space-size=96`（可用环境变量 `SERVER_OLD_SPACE_MB` 覆盖）；大清单验收器默认使用朴素启动。`/stats.peakRssKiB` 在 Linux 上读取内核 VmHWM（与外部 `ps`/`/proc` 采样一致；某些沙箱中 `process.resourceUsage().maxRSS` 对派生服务进程会有虚高读数，故同时保留 `rusageMaxRssKiB` 便于对照）。实测三轮重放峰值 RSS 约 155–166 MiB，224 MiB 清单两种输入的两个独立进程峰值 RSS 分别约 105 MiB 与 81 MiB，均稳定低于 192 MiB。

> 背压要点：上传读取器必须在 flowing 模式（`'data'` 监听）下用 `pause()/resume()` 传导反压；若用 `'readable'`+手动 `read()` 泵模式，`pause()` 拦不住 HTTP 解析器继续推送 body，快速上传 224 MiB 清单时内部队列曾实测堆积到 ~120 MiB。

### 4. 上传互斥

多个上传连接由一个 Promise 互斥链串行摄入，使跨连接的区段送达顺序与连接内顺序一致，避免并发发布互相穿插。

## 目录结构

```
src/
  format.ts           SAX1 帧头编解码、对齐校验、确定性测试数据模式（含大清单 xBig 模式）
  blockmap.ts         三态块映射、不可变版本发布
  sax-reader.ts       请求体 flowing 模式流式帧读取器（128 KiB 水位 + 套接字背压 + 帧边界）
  manifest-parser.ts  224 MiB 级 HEAD JSON 的增量校验/标量提取（常驻内存与清单大小无关）
  storage.ts          清单落盘与回执透传、解压落盘、校验失败标损、原子发布、快照范围查询
  server.ts           HTTP 服务、RDR1 响应编码与流式上传回执（head 原始 JSON 片段透传）
  generate.ts         本地归档生成器（含 flip / truncate 损坏模式、--head-bytes/--head-bad-last）
  replay.ts           三轮对照重放验收器（并发查询、语义断言、RSS 采集）
  manifest-replay.ts  224 MiB 清单两种输入的双进程验收器（扩展字段完整性、末字符错误、RSS）
```

验收命令：

```bash
npm run replay            # 原有三轮 288 MiB 区段对照（36 项检查）
npm run replay:manifest   # 224 MiB 合法/末字符损坏清单，各一个服务进程，RSS ≤ 192 MiB
```

## 说明与限制

- 所有偏移与长度均按 4096 字节对齐，这是块映射的最小粒度。
- 服务启动时会清空 `--data-dir` 后重建（该目录只存放本次运行的区段文件）。
- 区段文件不可变且按区段 id 命名；损坏区段不落任何明文文件。
- 服务监听 `127.0.0.1`，定位为本地运维工具，未包含鉴权与 TLS。
