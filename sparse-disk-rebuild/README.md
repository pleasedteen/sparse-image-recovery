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

每轮都包含“一路慢速上传、另一路在上传结束前反复查询”的并发验收，以及发布后的数据回读、损坏/空洞语义、跨界查询、补丁区段局部覆盖和峰值 RSS 检查。本机实测三轮总用时约 8 秒（不含 `npm install`），36 项检查全部通过，峰值 RSS 约 166 MiB。

## 224 MiB HEAD 清单 · 两种输入对照（交付命令）

任务场景：有些归档的 **HEAD 帧携带 224 MiB 的采集明细 JSON**。合法清单必须能**从上传回执中完整读回**；上传尚未结束时，镜像中已发布的后续区段仍须可并发查询；若清单**只有最后一个字节写错**，上传必须返回**格式错误（HTTP 400）**，且**镜像保留原有内容**。两种输入由**同一个服务进程**处理，从启动到退出峰值 RSS ≤ 192 MiB，对照在 **80 秒**内跑完。

一条本地命令：

```bash
cd /workspace/sparse-disk-rebuild
npm install        # 首次安装依赖（本机约 3 秒；已安装可跳过）
npm run verify      # = npm run build && node dist/verify-head.js
# 或直接执行包装脚本：./verify.sh（缺 node_modules 时自动 npm install）
```

`npm run verify`（`src/verify-head.ts`）自包含地完成对照，退出码 0 表示全部检查通过：

1. 生成 `seed.sax1`（磁盘 64 MiB 处 8 MiB `fill=0xAB` 基线区段，代表“原有镜像”）与 `good-head.sax1`（HEAD 载荷**恰好 224 MiB** 的合法确定性“采集明细”JSON，其后在 96 MiB 处带一个 8 MiB `fill=0xCD` 后续区段）；再整文件复制出 `bad-head.sax1`，仅把 HEAD 清单最后一个字节 `0x7d`（`}`）异或为 `0x82`，并用 1 MiB 分块流式比对断言两文件**全文件唯一差异**就在 HEAD 末字节偏移。
2. 全程只启动**一个**服务进程（`dist/server.js --port 0`，独立 `verify-work/server-data`，附加 `--max-old-space-size=96`，可用 `SERVER_OLD_SPACE_MB` 覆盖）。
3. 先上传基线并全量回读 8 MiB `0xAB`；随后以 4 ms / 256 KiB 节流慢速上传合法输入，另一路在上传结束前并发查询数百轮：基线区段始终返回单帧 `data(segmentId=1)`，合法输入自带区段在发布前全部观测为单帧 `hole`。
4. 合法上传使用 `POST /archive?receipt=1` 获取 **RCP1 流式回执**：解析回执头后，把随后的 224 MiB 清单字节流式计算 SHA-256，与归档内 HEAD 区哈希、回执头声明哈希做三方一致核对，并校验长度恰为 `224 MiB`、`diskSize` 一致——即清单从回执中**完整读回**。
5. 全速上传末字节损坏的 `bad-head.sax1`，断言返回 **HTTP 400** 且错误信息指明 HEAD 清单 JSON 格式问题（流式校验器在末字节处拒绝）。
6. 坏上传之后回查镜像：基线区段仍为 `data/segmentId=1` 且字节仍为 `0xAB`；合法输入发布的区段仍为 `data/segmentId=2` 且字节仍为 `0xCD`——坏 HEAD 在任何 SEGM 处理之前被拒，块映射与既有镜像原样保留。
7. 从 `/stats` 与 SIGTERM 退出日志双路采集服务进程 `process.resourceUsage().maxRSS`，断言 ≤ 192 MiB；脚本自带 80 s 总用时闸门，超时即失败。

本机 8 核容器实测：**19 项检查全部通过，脚本总用时约 25–28 s（远低于 80 s），服务进程峰值 RSS 约 141 MiB**；即使不给服务加 `--max-old-space-size` 直接启动并跑同一组输入，峰值 RSS 也约 150 MiB。产物留在 `verify-work/`（已 gitignore），便于人工复查。

### 超大 HEAD 的内存保证

- HEAD 载荷 ≤ 4 MiB 时沿用 `Buffer + JSON.parse` 快路径（行为与旧版一致）；超过阈值时进入全流式路径：32 KiB 分块穿过 `StreamingJsonValidator`（常数内存的 JSON 语法状态机，同时抽取顶层 `diskSize`）、`SHA-256` 与清单落盘文件，任何语法错误（含末字节改写）都转成 `ProtocolError → 400`，且发生在首个 SEGM 处理之前。
- 原始 HEAD 字节落为 `data-dir/head-<id>.manifest` 不可变产物；RCP1 回执通过 `createReadStream` 定长切片把清单流式写回响应，任何时刻内存中只有小块。
- `SaxReader` 改为 flowing 模式的有界队列 + 高/低水位迟滞背压（256 KiB 暂停 / 64 KiB 恢复）：上游全速发送、下游磁盘或解压阻塞时，队列也不会按归档体积增长（修复了旧 `'readable'`+`read()` 模型在写盘反压下队列可堆积数百 MiB 的问题）。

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

# 224 MiB HEAD 采集明细清单（HEAD 载荷恰好 224*1024*1024 字节的合法 JSON）
node dist/generate.js --out good-head.sax1 --disk-size 512MiB \
  --head-detail 224 --seg 96MiB:8MiB:fill:205

# 同一大清单，仅把 HEAD 清单最后一个字节异或翻转（生成后可直接对照）
node dist/generate.js --out bad-head.sax1 --disk-size 512MiB \
  --head-detail 224 --seg 96MiB:8MiB:fill:205 --bad head-last
```

## HTTP 接口

| 方法与路径 | 说明 |
| --- | --- |
| `GET /health` | 存活探测，返回 `{"ok":true}` |
| `GET /stats` | 计数器与进程峰值 RSS（`peakRssKiB`，取自 `process.resourceUsage().maxRSS`） |
| `GET /range?offset=<n>&length=<n>[&metadata=1]` | 任意范围查询，参数必须 4096 对齐；`metadata=1` 只返回清单不返回数据字节 |
| `POST /archive[?receipt=1]` | 以请求体流式上传一个 SAX1 归档；默认响应为每区段的处理结果 JSON；`receipt=1` 返回 RCP1 流式回执（回执头 JSON + 原始 HEAD 清单字节），用于把超大清单从回执完整读回 |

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

### RCP1 上传回执（`POST /archive?receipt=1`）

```
+----------+--------------------------------+----------------------------------+
| 4 魔数   | 4 回执头长度（u32 LE）          | UTF-8 JSON 回执头                |
| 'RCP1'   |                                | 随后拼接 HEAD 帧的原始清单字节    |
+----------+--------------------------------+----------------------------------+
```

回执头形如：

```json
{
  "protocol": "RCP1",
  "ok": true,
  "eofReceived": true,
  "outcomes": [ { "segmentId": 1, "offset": 100663296, "expandedLength": 8388608, "status": "published" } ],
  "manifest": { "length": 234881024, "sha256": "<HEAD 载荷 SHA-256>", "contentType": "application/json; charset=utf-8", "diskSize": 536870912 }
}
```

回执头之后的字节**逐字节等于 HEAD 帧载荷**（即完整清单原文，可能长达 224 MiB），由服务端从不可变清单文件流式切片写出；客户端可用 `manifest.length` 与 `manifest.sha256` 校验完整读回。HEAD 清单 JSON 非法时不产生 RCP1，而是返回 `400 {"error":"HEAD 清单不是合法 JSON：…"}`，且不发布任何帧。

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

- 上传请求体经带 128 KiB 高水位的缓冲读取器喂给 `zlib.createGunzip()`，解压输出直接写入区段临时文件；socket、解压、磁盘之间层层反压，任何时刻内存中只有小块数据。
- 查询响应中的数据字节来自区段文件的 `createReadStream({start,end})` 定长切片，不经过整块缓冲。
- 校验失败也会先把当前帧的压缩载荷排空（或在连接截断时捕获读取错误），保证帧边界不错位，后续帧/响应仍可解析。

### 3. 内存预算

进程内不存在与区段大小同阶的缓冲：288 MiB 明文只存在于磁盘上的区段文件。主要内存为 Node 基线、V8 堆与小块流缓冲。验收器启动服务时附加 `--max-old-space-size=96`（可用环境变量 `SERVER_OLD_SPACE_MB` 覆盖），实测峰值 RSS 约 166 MiB，稳定低于 192 MiB。

### 4. 上传互斥

多个上传连接由一个 Promise 互斥链串行摄入，使跨连接的区段送达顺序与连接内顺序一致，避免并发发布互相穿插。

## 目录结构

```
src/
  format.ts         SAX1 帧头编解码、对齐校验、确定性测试数据模式
  blockmap.ts       三态块映射、不可变版本发布
  sax-reader.ts     请求体流式帧读取器（有界队列 + 高低水位背压 + 帧边界）
  head-manifest.ts  超大 HEAD 清单的常数内存流式 JSON 校验器
  storage.ts        解压落盘、HEAD 流式校验/落盘/回执产物、校验失败标损、原子发布、快照范围查询
  server.ts         HTTP 服务、RDR1 响应编码与 RCP1 流式上传回执
  generate.ts       本地归档生成器（含 flip / truncate / head-last 与 --head-detail 大清单）
  replay.ts         三轮对照重放验收器（并发查询、语义断言、RSS 采集）
  verify-head.ts    224 MiB HEAD 两种输入对照验收器（单进程、80s 闸门、RSS 断言）
verify.sh           `npm run verify` 的薄包装（缺依赖时自动 npm install）
```

## 说明与限制

- 所有偏移与长度均按 4096 字节对齐，这是块映射的最小粒度。
- 服务启动时会清空 `--data-dir` 后重建（该目录只存放本次运行的区段文件）。
- 区段文件不可变且按区段 id 命名；损坏区段不落任何明文文件。
- 服务监听 `127.0.0.1`，定位为本地运维工具，未包含鉴权与 TLS。
