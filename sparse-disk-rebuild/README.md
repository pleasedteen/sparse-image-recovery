# sparse-disk-rebuild

从分批送达的压缩归档中重建故障磁盘稀疏镜像的 HTTP 服务（TypeScript + Node.js，零运行时依赖）。

## 要解决的问题

- 归档由若干**区段**组成，每个区段声明自己覆盖的磁盘字节范围，按送达顺序覆盖。
- 上传连接尚未结束时，运维人员就能并发发起并完成独立的任意范围查询，读回有效位置的实际字节，并区分**损坏位置**与**从未覆盖的空洞**。
- 区段校验完成前，查询持续返回该区段到来前的状态；校验通过后，新内容一次性覆盖整个声明范围（单次查询只能看到更新前或更新后的完整状态，看不到中间态）。
- 压缩内容提前结束、展开长度不符或完整性校验失败时，只要区段边界仍可确定，**整个声明范围**（包括原先有旧数据或空洞的位置）都标为损坏；范围之外照常可读；后续有效区段只更新自身覆盖的部分。
- HEAD 清单可以很大（例如 224 MiB 的区段清单），而本批只随附几个小区段；清单按 UTF-8 + JSON 语法**流式校验**，合法清单正常导入，上传回执中的元数据与原清单**逐项一致**。
- 清单末尾嵌套括号错配（即使后面还跟着有效区段）一律视为**输入错误**：返回 400、镜像保持原样，服务端继续接收下一份归档。
- 单进程、流式处理：288 MiB 区段和 224 MiB 清单都不进内存，进程从启动到退出峰值 RSS < 192 MiB。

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

```bash
npm run replay:head
```

`npm run replay:head` 专测大 HEAD 清单场景（约 25 秒）：

- 上传一份 224 MiB 的合法清单 + 两个小区段：检查区段发布、回执里的 `head` 与原清单逐字节一致（SHA-256 + 长度）、原始字节回读正确；
- 在同一 keep-alive 连接上再上传一份“末尾括号错配”的同尺寸清单：检查返回 4xx、镜像状态不变、没有新发布/新损坏区段；
- 随后同一连接继续上传合法归档并成功处理，验证服务在输入错误后仍可用；
- 全程检查服务进程峰值 RSS < 192 MiB（实测约 116 MiB）。

> 峰值 RSS 取自 `/proc/self/status` 的 `VmHWM`（内核维护的本进程真实高水位），而不是 `process.resourceUsage().maxRSS`——后者在 Linux 上会跨 `execve` 继承父进程的历史峰值，子进程自报的数字可能与本进程无关。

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

# 大 HEAD 清单：约 224 MiB 的合法清单 + 两个小区段
node dist/generate.js --out big-head.sax1 --disk-size 512MiB --head-mib 224 \
  --seg 0:8KiB:pattern --seg 16KiB:4KiB:fill:171

# 同上，但清单末尾嵌套括号错配（字节数不变，后面的区段仍有效）
node dist/generate.js --out big-head-broken.sax1 --disk-size 512MiB --head-mib 224 \
  --bad head-brackets --seg 0:8KiB:pattern --seg 16KiB:4KiB:fill:171
```

## HTTP 接口

| 方法与路径 | 说明 |
| --- | --- |
| `GET /health` | 存活探测，返回 `{"ok":true}` |
| `GET /stats` | 计数器与进程峰值 RSS（`peakRssKiB`，取自 `/proc/self/status` 的 `VmHWM`，非 Linux 环境退回 `process.resourceUsage().maxRSS`） |
| `GET /range?offset=<n>&length=<n>[&metadata=1]` | 任意范围查询，参数必须 4096 对齐；`metadata=1` 只返回清单不返回数据字节 |
| `POST /archive` | 以请求体流式上传一个 SAX1 归档，响应为 `{"head":<原清单>,"outcomes":[...],"eofReceived":bool}`；`head` 是上传清单的**原样字节**嵌入 |

`POST /archive` 的错误语义：

- **输入错误**（帧头非法、HEAD 不是合法 UTF-8/JSON、清单括号错配、`diskSize` 与服务端不一致等）：返回 **400**，**镜像完全不变**（HEAD 尚未影响任何块或区段注册表），请求体剩余字节被丢弃，连接可继续复用。
- **区段校验失败**（gzip 完整性、展开长度不符、载荷截断）：仍返回 200，但该区段结果为 `"status":"corrupt"`，并把整个声明范围标为损坏。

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

- 上传请求体经带 32 KiB 高水位的缓冲读取器喂给 `zlib.createGunzip()`，解压输出直接写入区段临时文件；socket、解压、磁盘之间层层反压，任何时刻内存中只有小块数据（实测缓冲队列稳定在 ~256 KiB）。
- 读取器在交出数据前先把队列灌到高水位并暂停上游，避免一次 `readable` 事件里把整个 socket 抽干；等待者服务后按低水位迟滞恢复。
- 查询响应中的数据字节来自区段文件的 `createReadStream({start,end})` 定长切片，不经过整块缓冲。
- 校验失败也会先把当前帧的压缩载荷排空（或在连接截断时捕获读取错误），保证帧边界不错位，后续帧/响应仍可解析。

### 3. 大 HEAD 清单的流式校验与回显

- HEAD 载荷（可能是 224 MiB 的区段清单）由 `HeadJsonValidator` 逐块做 **fatal UTF-8 解码 + RFC 8259 语法校验**：维护定深容器栈（上限 10 万层），内存只与嵌套深度有关，与清单大小无关。末尾括号错配、截断、尾随垃圾、非法转义/数值都在这里被发现。
- 清单字节同时原样落盘（`head-*.json.tmp`），摄入成功后用于回执；请求结束时删除。
- 回执不把清单展开成对象再序列化，而是写出 `{"head":` 后**把清单文件逐字节拼接**进去，最后补 `,"outcomes":...,"eofReceived":...}`，并预先算好 `content-length`。因此回执里的 `head` 与原清单完全一致。
- 校验失败时删除临时文件并抛输入错误；由于 HEAD 尚未改动块映射或区段注册表，镜像保持原样，后续归档照常摄入。

### 4. 内存预算与峰值口径

进程内不存在与区段或清单同阶的缓冲：288 MiB 明文只存在于磁盘，224 MiB 清单只以固定大小块流过校验器与回执。主要内存为 Node 基线、V8 堆与小块流缓冲。验收器启动服务时附加 `--max-old-space-size=96`（可用环境变量 `SERVER_OLD_SPACE_MB` 覆盖），实测峰值 RSS 约 116 MiB，稳定低于 192 MiB。

峰值取自 `/proc/self/status` 的 `VmHWM`。`process.resourceUsage().maxRSS` 在 Linux 上返回的是 `ru_maxrss`，它**跨 `execve` 继承父进程的高水位**；若父进程（例如构建或验收脚本）曾经占用很大内存，短命子进程会报出一个与本进程无关的峰值，因此这里不使用它。

### 5. 上传互斥

多个上传连接由一个 Promise 互斥链串行摄入，使跨连接的区段送达顺序与连接内顺序一致，避免并发发布互相穿插。输入错误只回滚本次 HEAD，不进入区段发布路径。

## 目录结构

```
src/
  format.ts      SAX1 帧头编解码、对齐校验、确定性测试数据模式
  blockmap.ts    三态块映射、不可变版本发布
  sax-reader.ts  请求体流式帧读取器（背压 + 帧边界）
  head-json.ts   HEAD 清单的流式 UTF-8 + JSON 语法校验器
  storage.ts     解压落盘、HEAD 流式校验/落盘、校验失败标损、原子发布、快照范围查询
  server.ts      HTTP 服务与 RDR1 响应编码、回执逐字节回显
  generate.ts    本地归档生成器（flip / truncate / head-brackets 三种损坏模式、大清单）
  replay.ts      三轮对照重放验收器（并发查询、语义断言、RSS 采集）
  head-stress.ts 大 HEAD 清单验收器（合法大清单回执一致性、括号错配与连接复用）
```

## 说明与限制

- 所有偏移与长度均按 4096 字节对齐，这是块映射的最小粒度。
- 服务启动时会清空 `--data-dir` 后重建（该目录只存放本次运行的区段文件；HEAD 清单临时文件在请求结束时删除）。
- 区段文件不可变且按区段 id 命名；损坏区段不落任何明文文件。
- 单个 HEAD 清单上限 1 GiB（仅作拒绝荒谬输入的保护）。
- 服务监听 `127.0.0.1`，定位为本地运维工具，未包含鉴权与 TLS。
