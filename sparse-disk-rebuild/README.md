# sparse-disk-rebuild

从分批送达的压缩归档中重建故障磁盘稀疏镜像的 HTTP 服务（TypeScript + Node.js，零运行时依赖）。

## 要解决的问题

- 归档由若干**区段**组成，每个区段声明自己覆盖的磁盘字节范围，按送达顺序覆盖。
- HEAD 帧携带**来源清单**（JSON 元数据），实践中可达数百 MiB；合法时上传回执必须**完整返回**其中元数据。
- 上传连接尚未结束时，运维人员就能并发发起并完成独立的任意范围查询，读回有效位置的实际字节，并区分**损坏位置**与**从未覆盖的空洞**。
- 区段校验完成前，查询持续返回该区段到来前的状态；校验通过后，新内容一次性覆盖整个声明范围（单次查询只能看到更新前或更新后的完整状态，看不到中间态）。
- 压缩内容提前结束、展开长度不符或完整性校验失败时，只要区段边界仍可确定，**整个声明范围**（包括原先有旧数据或空洞的位置）都标为损坏；范围之外照常可读；后续有效区段只更新自身覆盖的部分。
- HEAD 清单不合法时（例如直到清单末尾才出现不配对的括号），上传返回 HTTP 400，磁盘保留上传前的字节与空洞。
- 单进程、流式处理：288 MiB 区段与 224 MiB 清单全程不进内存，服务从启动到退出峰值 RSS < 192 MiB。

## 快速开始

```bash
npm install
npm run replay
```

`npm run replay` 会编译 TypeScript，在本地生成归档并自动完成两轮对照重放（每轮都是独立的全新服务进程）：

1. **合法 224 MiB 来源清单 + 288 MiB 完整区段**（清单合法，gzip 完整有效）；
2. **清单末尾括号不配对**（约 224 MiB 清单，直到最后一个字节才缺右花括号）。

每轮都包含“一路慢速上传、另一路在清单尚未收完时反复独立读盘”的并发验收：

- 第一轮验证上传回执**逐字节完整**返回 HEAD 元数据、区段原子发布、数据回读、跨界查询与补丁区段局部覆盖；
- 第二轮先预置一个有效补丁区段，再验证坏清单上传返回 **HTTP 400**，且磁盘上的既有字节与空洞分毫未动。

两轮都检查服务进程自身从启动到退出的峰值 RSS ≤ 192 MiB。本机实测两轮总用时约 7 秒（不含 `npm install`），21 项检查全部通过，峰值 RSS 约 105 MiB。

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

- **HEAD**（恰好一个，必须是第一帧）：载荷为 UTF-8 JSON 元数据（**来源清单**），至少可含 `diskSize`、`blockSize`、`segments`。服务端按字节流式做完整 JSON 语法校验（不整体解析），因此清单可达数百 MiB。清单不合法（含直到末尾才出现的不配对括号）时整个上传返回 HTTP 400，且不改动磁盘。
- **SEGM**（0..n 个）：`offset`/`expandedLength` 声明覆盖的磁盘字节范围，二者都必须按 4096 字节对齐；载荷是一段完整 gzip 流，解压后的明文必须**恰好**等于 `expandedLength` 字节。gzip 尾部自带 CRC32 与 ISIZE，由 zlib 在流式解压时强制校验，服务端再叠加“实际展开长度 === 声明长度”的二次核对。
- **EOFA**：结束帧，载荷长度必须为 0。连接在 EOFA 之前干净关闭时，已完整处理的帧仍然有效。

本地生成归档（全程流式，不缓存整段明文）：

```bash
# 完整区段：磁盘偏移 64 MiB，展开 288 MiB，内容为可逐块验证的确定性模式
node dist/generate.js --out good.sax1 --disk-size 512MiB \
  --seg 64MiB:288MiB:pattern

# 附带约 224 MiB 的 HEAD 来源清单（大段确定性填充）
node dist/generate.js --out big-head.sax1 --disk-size 512MiB \
  --seg 64MiB:288MiB:pattern --head-pad 224MiB

# 清单末尾括号不配对版本（直到最后一个字节才缺右花括号）
node dist/generate.js --out bad-unbalanced.sax1 --disk-size 512MiB \
  --seg 64MiB:288MiB:pattern --head-pad 224MiB --head-unbalanced

# 末尾 gzip 校验失败版本（翻转 gzip 尾部字节）
node dist/generate.js --out bad-flip.sax1 --disk-size 512MiB \
  --seg 64MiB:288MiB:pattern --bad flip

# 固定字节填充的小补丁区段（fill 取十进制字节值，171 = 0xAB）
node dist/generate.js --out patch.sax1 --disk-size 512MiB \
  --seg 80MiB:8MiB:fill:171
```

## HTTP 接口

| 方法与路径 | 说明 |
| --- | --- |
| `GET /health` | 存活探测，返回 `{"ok":true}` |
| `GET /stats` | 计数器与进程峰值 RSS（`peakRssKiB`，读取 `/proc/self/status` 的 `VmHWM`，即**本进程**从头到今的物理内存高水位） |
| `GET /range?offset=<n>&length=<n>[&metadata=1]` | 任意范围查询，参数必须 4096 对齐；`metadata=1` 只返回清单不返回数据字节 |
| `POST /archive` | 以请求体流式上传一个 SAX1 归档；成功返回 200 回执（内含**完整 HEAD 元数据**），清单不合法返回 400 |

### 上传回执

成功（HTTP 200）时回执为 JSON，`head` 字段就是 HEAD 帧的原始元数据字节（原样拼入、不经重新序列化），`outcomes` 为每区段处理结果，`eofReceived` 表示是否收到 EOFA：

```json
{ "head": {"diskSize":536870912,"segments":[...],"provenance":"..."},
  "outcomes": [{"segmentId":1,"offset":67108864,"expandedLength":301989888,"status":"published"}],
  "eofReceived": true }
```

清单可达数百 MiB，服务端把 HEAD 载荷先流式落到 spool 文件，回执时再边读边写回客户端，`content-length` 可精确预知，服务端内存占用与清单大小无关。清单不合法时返回 `400 {"error":"..."}`，且不产生任何区段、不改变块映射。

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

- 上传请求体经 `SaxReader` 以暂停的 `'readable'` 模式按需拉取，队列积压到 128 KiB 高水位即停止 `read()`，由 socket 内建背压限制在途字节；不混用 flowing 模式与 `pause()`，因此即使摄入中途放弃（如 HEAD 校验失败）也不会把剩余请求体缓冲进内存。
- 压缩载荷喂给 `zlib.createGunzip()`，解压输出直接写入区段临时文件；socket、解压、磁盘之间层层反压，任何时刻内存中只有小块数据。
- HEAD 清单边读边写入 spool 文件并同步做增量 JSON 校验（`json-validator.ts`，状态恒定、逐字节扫描，长字符串值走快速通道）；回执时把 spool 文件原样流回，不整体解析清单。
- 查询响应中的数据字节来自区段文件的 `createReadStream({start,end})` 定长切片，不经过整块缓冲。
- 校验失败也会先把当前帧的压缩载荷排空（或在连接截断时捕获读取错误），保证帧边界不错位，后续帧/响应仍可解析。

### 3. 内存预算

进程内不存在与区段或清单同阶的缓冲：288 MiB 明文只存在于磁盘上的区段文件，224 MiB 清单只存在于 spool 文件。主要内存为 Node 基线、V8 堆与小块流缓冲。验收器启动服务时附加 `--max-old-space-size=96`（可用环境变量 `SERVER_OLD_SPACE_MB` 覆盖），实测服务进程自身 `VmHWM` 峰值约 105 MiB，稳定低于 192 MiB。

> `/stats` 的 `peakRssKiB` 读 `/proc/self/status` 的 `VmHWM` 而非 `process.resourceUsage().maxRSS`：Linux 的 `ru_maxrss` 会经 fork+exec 从父进程继承，由验收器拉起时会把父进程峰值误算给服务，无法反映服务真实用量。

### 4. 上传互斥

多个上传连接由一个 Promise 互斥链串行摄入，使跨连接的区段送达顺序与连接内顺序一致，避免并发发布互相穿插。

## 目录结构

```
src/
  format.ts        SAX1 帧头编解码、对齐校验、确定性测试数据模式
  blockmap.ts      三态块映射、不可变版本发布
  json-validator.ts  增量 JSON 语法校验（HEAD 清单流式校验）
  sax-reader.ts    请求体流式帧读取器（按需拉取 + 背压 + 帧边界）
  storage.ts       解压落盘、HEAD 清单落盘与校验、原子发布、快照范围查询
  server.ts        HTTP 服务、上传回执与 RDR1 响应编码
  generate.ts      本地归档生成器（大清单、unbalanced / flip 损坏模式）
  replay.ts        两轮对照重放验收器（并发读盘、回执校验、语义断言、RSS 采集）
```

## 说明与限制

- 所有偏移与长度均按 4096 字节对齐，这是块映射的最小粒度。
- 服务启动时会清空 `--data-dir` 后重建（该目录只存放本次运行的区段文件与 HEAD spool）。
- 区段文件不可变且按区段 id 命名；损坏区段不落任何明文文件；HEAD spool 在回执发出后即删除。
- 服务监听 `127.0.0.1`，定位为本地运维工具，未包含鉴权与 TLS。
