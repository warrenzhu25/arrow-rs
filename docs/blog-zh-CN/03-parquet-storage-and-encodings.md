# 第 3 章：Parquet 存储与编码艺术——Arrow 内存与磁盘列存的高效互转引擎

在数据工程界，Apache Arrow 和 Apache Parquet 是一对最容易被初学者混淆的双胞胎：它们都是 Apache 顶级项目，都是列式格式，名字还总是一起出现。

其实两者的分工界限清清楚楚：
- **Apache Parquet 是“存盘用”的列式文件格式**：它的头号敌人是昂贵的磁盘空间和对象存储（S3 / GCS / 阿里云 OSS）网络 I/O 带宽，因此不惜使用字典、游程、差分、位打包和 Zstd / Snappy（Google 开源的极速无损压缩算法）压缩，把 10 GB 数据压成 1 GB；
- **Apache Arrow 是“算账用”的内存列式格式**：它的头号敌人是解析开销与 CPU 缓存未命中，因此保持等宽对齐展开，追求 O(1) 寻址和零解析 SIMD 计算。

真正决定现代湖仓一体（Apache Iceberg / Delta Lake / Hudi）与云原生数仓查询速度的，不仅是 Arrow 算得有多快，更是 **“从 S3 上的 Parquet 字节流 → 内存里的 Arrow `RecordBatch`” 这座桥梁搭得有多顺滑**。

`apache/arrow-rs` 仓库把工业级 `parquet` crate 作为一等公民深度内置其中。本章我们将彻底拆解 Parquet 的物理文件结构、五大核心列式编码、Dremel 嵌套级别解码、四级谓词下推与延迟物化流水线、面向云对象存储的 Sans-IO 异步读取架构，以及写入端 `ArrowWriter` 的内存控制之道。

---

## 1. 前置背景知识：为什么列式编码能把数据压小 10 倍？

如果你把一份 10 GB 的 JSON 日志直接用 Gzip 压缩，大概能压到 2～3 GB；但如果存成 Parquet，往往能压到 **0.8～1.2 GB**，同时读取指定 3 列的查询速度还能快上百倍。

秘诀在于 **“两阶段压缩”：先按单列的数据分布特征做轻量级专用编码（Encoding），再叠加通用块压缩（Zstd / Snappy / LZ4）**。因为同一列的数据类型一致、取值范围集中、相邻元素高度相似，轻量编码能把数据规整成极易压缩的形态。

先认识四种最基础的列式编码直觉：

1. **字典编码（Dictionary Encoding）**：
   假设 100 万行订单表的 `country` 列只有 20 个不同国家名（平均长度 8 字节）。原始存储需要 8 MB；建一张 20 行的字典表（仅 160 字节），主数据里每行只存 `0..19` 的整数编号——每个编号只需要 **5 个比特**（2⁵ = 32 > 20）！100 万行瞬间缩水到 `1,000,000 × 5 ÷ 8 ≈ 625 KB`，压缩率超过 **12 倍**。
2. **游程编码（RLE，Run-Length Encoding）**：
   如果数据按日期或租户 ID 排序过，同一列里连续出现 50,000 个相同的 `"2026-12-18"`，不需要存 5 万次，直接记录为 `(值 = 编号 0, 重复次数 = 50000)`，短短 **几个字节** 就搞定！
3. **位打包（Bit-Packing）**：
   一组无符号整数的最大值不超过 15（二进制 `1111`），用 32 位 `Int32` 存每个数浪费了整整 28 个前导 0。位打包把每 8 个数紧密塞进 `8 × 4 = 32` 比特（4 字节），空间直接缩水 **8 倍**。
4. **差分编码（Delta Encoding）**：
   时间戳列 `[1700000001, 1700000003, 1700000004, 1700000007]` 每个数都是 64 位大整数，但相邻两项的差值只是 `[+2, +1, +3]`！只存首值和差值，再套上 2 比特位打包，每个 8 字节时间戳被压成了 **2 个比特**（压缩率 **32 倍**）！

---

## 2. 传统方案的痛点：为什么早期 Parquet 读取器慢如蜗牛？

早期大数据生态（如早期 Hive、Spark 和通用对象存储客户端）在读取 Parquet 时踩过三个经典大坑：

1. **行式文件的全表读放大**：在 Parquet 普及前，CSV/JSON/Avro 按行存放。一张 200 列的宽表，哪怕你只查 `SUM(amount)` 这 1 列，也必须把 200 列全部从 S3 下载回来逐行解析再丢弃 199 列，99% 的网络带宽和 CPU 白白浪费。
2. **“磁盘 → 临时对象 → 内存列”的双重解码搬运**：早期 Parquet 读取器把磁盘页先解码成中间的 Java/C++ 行对象（Record），在行对象上做完 `WHERE` 过滤，再重新转成计算引擎的列式数组。这产生了海量临时对象分配和内存拷贝。
3. **对象存储的小请求 RTT（Round-Trip Time，网络往返延迟）灾难**：S3 / GCS / OSS 的单次 HTTP GET 延迟高达 30 到 100 毫秒。如果读取器按页逐个发同步 HTTP 请求，扫一个有 500 个页的文件，光网络往返等待（RTT）就要耗掉 15 到 50 秒，千兆/万兆带宽完全闲置。

`arrow-rs` 的 `parquet` crate 正是针对这三大痛点，从头构建了一套 **列裁剪 + 四级下推 + 延迟物化 + 编码直通 Arrow + Sans-IO 批量异步 Range Read** 的现代架构。

---

## 3. Parquet 文件的物理层次结构（PAX 混合列存）

如果把一张 1 亿行的大表纯粹按列从头到尾存成一整块，虽然压缩率高，但在分布式环境下无法切分并行读取，而且写入端必须把整张表全部缓存在内存里才能落盘，必然 OOM。

因此 Parquet 采用了经典的 **PAX（Partition Attributes Across）混合列存模型**——**先水平切分，再垂直切分**：

```text
+--------------------------------------------------------------------+
| Magic "PAR1" (4 字节文件头魔数)                                     |
+--------------------------------------------------------------------+
| Row Group 0 (水平切分块，例如 64~128 MB / 最多 104 万行)            |
|   |-- Column Chunk 0 (列 A 在本行组的连续列块)                      |
|   |     |-- Dictionary Page (可选：存本列块的去重字典表)            |
|   |     |-- Data Page 0 (Levels + 编码压缩值，默认上限 1 MiB)       |
|   |     +-- Data Page 1 ...                                        |
|   |-- Column Chunk 1 (列 B 在本行组的连续列块)                      |
|   +-- ...                                                          |
+--------------------------------------------------------------------+
| Row Group 1 ...                                                    |
+--------------------------------------------------------------------+
| Page Index (可选，紧邻 Footer 之前)                                 |
|   |-- ColumnIndex (记录每个 Data Page 的 Min/Max/NullCount)         |
|   +-- OffsetIndex (记录每个 Data Page 的文件偏移与首行号)            |
+--------------------------------------------------------------------+
| File Footer (Thrift 编码的 ParquetMetaData：Schema、统计、偏移)      |
+--------------------------------------------------------------------+
| Footer Length (4 B 小端 u32) | Magic "PAR1" (4 字节文件尾魔数)       |
+--------------------------------------------------------------------+
```

### 为什么元数据一定要写在文件尾部（Footer）？

这是一个看似反直觉、实则极其高明的流式写入设计：在开始写 Parquet 文件时，写入器根本不知道总共会写多少行、每个 RowGroup 压缩后占多少字节、每列的 `Min/Max` 是多少。把元数据放在 **文件尾部（Footer）**，写入器就可以从头到尾 **纯顺序追加写出**（完美契合 S3 / HDFS 等不支持随机覆写的对象存储），最后一次性把统计信息和偏移地图写进 Footer。

而在读取端，引擎先从文件末尾读取 Footer（若未设置预取大小提示，需发 2 次 Range Read：先读最后 8 字节拿长度，再读 Footer；开启预取提示如末尾 64 KB 可合并为 1 次；若还需加载 Page Index 则另加 1 次），就能瞬间拿到整张文件的全局地图，随后按需精准拉取目标列块！

---

## 4. 核心列式编码与 Dremel 嵌套级别剖析

打开 `parquet/src/basic.rs`，`parquet` crate 实现了 Parquet 规范中最具实战价值的列式编码家族。理解它们的底层机制与解码代价，是做好生产存储选型的关键：

### 4.1 `RLE_DICTIONARY`（默认主力，兼顾压缩与极速解码）
- **工作原理**：每个 ColumnChunk 开头写一个 `Dictionary Page`（用 `PLAIN` 编码存去重后的唯一值列表），随后所有 `Data Page` 只存窄位宽的整数下标，并用 **RLE + Bit-Packing 混合编码** 压缩下标流。
- **回退机制（Dictionary Fallback）**：在写入过程中，如果某列基数过高，导致字典页体积超过阈值（`DEFAULT_DICTIONARY_PAGE_SIZE_LIMIT = 1 MiB`），写入器会自动停止为后续数据页使用字典，平滑回退为 `PLAIN` 或其他编码。
- **直通 Arrow 红利**：如果查询端通过 `ArrowReaderOptions::with_schema` 指定目标列为 `DictionaryArray`，`parquet` crate 可以 **零展开** 地把磁盘上的字典页和 RLE 索引直接解码为 Arrow 的 `DictionaryArray`；对于 `StringViewArray`，也能直接共享字典缓冲，省去海量重复字符串拷贝！

### 4.2 `DELTA_BINARY_PACKED`（有序整数与时间戳的压缩王者）
- **工作原理**：把整数流切成固定大小的大块（Block，如 128 个值），再拆成微块（Miniblock，如 32 个值）。只记录首值和相邻元素的差值（Delta），再减去该块内的最小差值使所有数非负，最后按每个微块的最大值所需最少比特数紧密位打包。
- **隐性代价（源码明确警示）**：虽然对单调递增的主键、时间戳压缩率极高，但 **在延迟物化跳过无用行时性能低于 `PLAIN`/`RLE_DICTIONARY`**——因为必须从块头开始顺序累加还原每一个差分值，无法 O(1) 跳过中间记录！

### 4.3 `BYTE_STREAM_SPLIT`（专治浮点数的压缩利器）
- **痛点**：传感器指标、经纬度、机器学习特征向量等 `f32`/`f64` 浮点数往往基数极高（字典失效），且尾数位几乎随机（差分失效），直接丢给 Zstd 压缩率往往惨不忍睹。
- **工作原理**：IEEE 754 浮点数的 **符号位和指数位高度相似**（集中在最高 1~2 个字节），只有最低尾数位随机。`BYTE_STREAM_SPLIT` 把 `N` 个 8 字节 `f64` 拆成 8 条独立字节流：所有数的第 0 字节放流 0，第 1 字节放流 1……第 7 字节放流 7。这样高位字节流里全是高度重复的相同字节，再交给 Zstd/Snappy 压缩，**压缩率常常直接翻倍**！

### 4.4 `PLAIN`、字符串差分编码与新一代 `ALP`
- **`PLAIN`**：最朴素的小端序直存（定长数值直接按宽度排列、变长 `BYTE_ARRAY` 为 `4B 长度 + 字节体`、布尔值按位打包），零编码开销，解码速度最快（定长 `PLAIN` 也是唯一支持 O(1) 页内跳过记录的编码）。
- **`DELTA_LENGTH_BYTE_ARRAY` / `DELTA_BYTE_ARRAY`**：面向字符串的专用差分编码——前者对字符串长度列做差分打包，后者额外提取相邻有序字符串的公共前缀（Prefix Compression），对排序后的 URL 或文件路径极具压缩力。
- **`ALP`（Adaptive Lossless floating-Point）**：`arrow-rs 60.2.0` 已引入的新一代无损浮点自适应编码，通过寻找最佳 10 的幂次缩放因子将小数无损转化为整数，再用参考帧偏移（FoR，Frame-of-Reference，所有值减去块内基准值以缩小位宽）与位打包存储，无法无损往返的极少数异常值单独存为异常表，在许多浮点指标数据集上兼具高压缩率与极速解码。

### 4.5 嵌套与空值的秘密：Dremel Definition / Repetition Levels

Arrow 里的空值用独立位图表达，嵌套列表用 `OffsetBuffer` 表达；但 Parquet 磁盘上借鉴 Google Dremel 论文，把任意深度的嵌套结构（如 `List<Struct<Int64>>`）全部展平为叶子列（Leaf Column），靠两个极紧凑的整数流还原结构：
- **Definition Level（定义级别，简称 def level）**：记录当前路径上有多少层可选字段是“非空”的。对于非空（`REQUIRED`）平面列，**根本不存储 def level**；对于可空（`OPTIONAL`）平面列，def level 只有 `0`（NULL）和 `1`（非空）两种取值，在每个 Data Page（默认上限 20,000 行或 1 MiB）内经 RLE 编码后，一整页全非空值仅占 **约 4 字节（3B 游程头 + 1B 值，Data Page V1 另加 4B 长度前缀）**！解码到 Arrow 时，流式解码器直接将其按位打包进 `NullBuffer`。
- **Repetition Level（重复级别，简称 rep level）**：记录当前值是在哪一层 `List` 边界开启的新元素。例如 `[[1, 2], [], NULL, [3]]` 在叶子列上只存 `[1, 2, 3]`，配合对应的 rep/def 级别就能无损区分“空列表 `[]`”与“空值 `NULL`”，解码器逐页扫描直接构造出 Arrow 的 `OffsetBuffer` 和各层 `NullBuffer`，无需构建中间嵌套对象。

---

## 5. 谓词下推与延迟物化流水线：`RowFilter` + `RowSelection`

假设 S3 上躺着一张 50 列的日志宽表，每行 2 KB，总共 1 亿行（约 200 GB 未压缩，30 GB Parquet），查询语句是：

```sql
SELECT col_1, col_2, ..., col_50
FROM logs
WHERE service = 'auth' AND status = 500;
```

假设全表只有 0.1%（10 万行）满足条件。结合上层查询引擎（如 DataFusion）与 `parquet` crate 的协作，整套 **四级过滤流水线** 可以把 I/O 和解码压低两个数量级（注意职责分工：**Level 1～2 由调用方/查询引擎利用 `parquet` 暴露的统计、Bloom Filter（布隆过滤器，极省空间的概率型集合，可秒判某值“一定不存在”）和 ColumnIndex API 计算并传入 `with_row_groups()`/`with_row_selection()`；Level 3～4 由 `parquet` 读取器内部自动执行**）：

```text
Level 1: RowGroup 裁剪 (引擎评估 Footer Min/Max + BloomFilter)
         --> 调用 with_row_groups() 整块丢弃无关行组，零数据 I/O！
   |
   v
Level 2: Page Index 裁剪 (引擎评估 ColumnIndex + OffsetIndex)
         --> 生成初始 RowSelection，读取器跳过无关 DataPage I/O！
   |
   v
Level 3: RowFilter 延迟物化 (parquet 读取器仅解码 `service`/`status`)
         --> 顺序执行 ArrowPredicate，将 RowSelection 收窄到 0.1% 行！
   |
   v
Level 4: 最终投影读取 (按最终 RowSelection 解码查询所需的投影列)
         --> 跳过未命中页的 I/O 与解码，输出 RecordBatch！
```

（注：如果最终 `SELECT` 列表里同样包含过滤列 `service`/`status`，在未启用谓词缓存的情况下，Level 4 仍会投影读取它们；但其余 48 列已省去 99.9% 的解码与大部分未命中页 I/O。）

### 5.1 关键武器一：`RowSelection` 的双后端设计

`RowSelection` 精确描述“当前 RowGroup 里哪些行跳过、哪些行保留”。在 `arrow-rs 60.2.0` 中，它不再局限于单一结构，而是内置了 **双底层表示（`RowSelectionInner`）**：
1. **`Selectors(Vec<RowSelector>)`（RLE 游程模式）**：每个 `RowSelector { row_count: usize, skip: bool }` 表示连续跳过或选中多少行，例如 `[skip(10000), select(50), skip(20000)]`。极其适合 Page Index 页级裁剪和按时间聚簇的大段连续过滤；
2. **`Mask(Box<MaskSelection>)`（紧凑位图模式）**：当上游 `ArrowPredicate` 直接吐出稀疏随机的 `BooleanBuffer` 时，如果强行转成几十万个碎片化的 `RowSelector`，反而浪费大量内存和 CPU。`MaskSelection` 直接原样保留紧凑位图，大幅降低高碎片过滤的开销！

更关键的是，**`RowSelection` 不仅省 CPU 解码，还省网络 I/O**：结合 `OffsetIndex`，只要某一整个 Data Page 被 `RowSelection` 完全跳过，读取器连那一页对应的对象存储 Byte Range 都不会放进 HTTP 请求列表！

### 5.2 关键武器二：`RowFilter` 与同列谓词融合（`fuse_same_projection`）

当查询包含多个过滤条件（如 `WHERE service = 'auth' AND status = 500 AND latency_ms > 200`）时，`RowFilter` 按调用方传入的顺序持有 `Vec<Box<dyn ArrowPredicate>>`（每个 `ArrowPredicate` 只需声明所需投影列 `projection()` 和求值函数 `evaluate(batch) -> BooleanArray`）：
1. 建议调用方把过滤率高、体积小的列（如低基数枚举或整数列）排在前面；读取器先只为第 1 个谓词投影所需列，结合已有 `RowSelection` 解码并求值，把得到的 `BooleanArray` 与当前 `RowSelection` 求交集；
2. 带着大幅收窄后的 `RowSelection` 去执行第 2 个谓词，此时第 2 列需要下载和解码的数据量可能已经骤降 95%！
3. **同列谓词融合（`fuse_same_projection`）**：如果相邻两个谓词作用在同一个简单列上（例如 `latency_ms > 200` 且 `latency_ms < 1000`），`RowFilter` 会自动把它们融合为 `FusedPredicate`，确保 `latency_ms` 列 **只解码一次**，而不是傻傻地解码两遍。

---

## 6. 云原生异步引擎：Sans-IO 架构与 `ParquetRecordBatchStream`

在本地 SSD（固态硬盘）上，同步文件读取（`ParquetRecordBatchReader`）已经足够快；但在云原生对象存储（S3 / GCS / OSS）上，网络延迟高达 30~100 ms，必须依靠异步并发与区间合并才能跑满带宽。

`parquet/src/arrow/async_reader/mod.rs` 为此设计了一套堪称典范的 **Sans-IO（无 I/O 状态机）解耦架构**：

```text
+--------------------------------------------------------------------+
|              外层驱动器：ParquetRecordBatchStream<T>                |
|  持有 AsyncFileReader (如 object_store) 与飞行中的异步 Future        |
+----------------------------+---------------------------------------+
                             |  1. 询问 try_next_reader()
                             v
+--------------------------------------------------------------------+
|           纯内存 Sans-IO 状态机：ParquetPushDecoder                 |
|  不含任何 async / std::io 代码！只负责解析与计算所需字节区间         |
+----------------------------+---------------------------------------+
                             |
      +----------------------+----------------------+
      |                                             |
      v                                             v
NeedsData(Vec<Range<u64>>)                    Data(reader)
吐出本行组裁剪后所需全部字节区间               数据就绪！产出同步
-> 外层 get_byte_ranges 合并邻近区间           ParquetRecordBatchReader
   并发发起少量大 HTTP Range 请求              可卸载到 CPU 线程池解码
```

这种 Sans-IO 设计带来了三个压倒性的工程优势：
1. **将 RTT 压缩到极致**：`ParquetPushDecoder` 能够一次性算出当前 RowGroup 经过 `ProjectionMask`（列裁剪）和 `RowSelection`（页裁剪）后所需的全部精确字节区间 `Vec<Range<u64>>`，再交给 `AsyncFileReader::get_byte_ranges`。配合 `object_store` 的区间合并策略（例如间隔小于 1 MiB 的相邻列块/数据页合并成单次 HTTP GET），能把原本 50 次零碎请求合并成 **2~3 次并发大块拉取**！
2. **支持 I/O 与 CPU 流水线重叠**：`ParquetRecordBatchStream` 默认在当前轮询任务上串行执行“拉取 → 解码 → 拉取”；但得益于 Sans-IO 架构暴露的 `next_row_group()` 与 `ParquetPushDecoder` 接口，上层引擎可以轻松把产出后的同步 `ParquetRecordBatchReader` 卸载到独立计算线程池（如 Tokio `spawn_blocking` 或 Rayon——Rust 数据并行线程池库），同时异步 I/O 线程继续预取下一个 RowGroup，实现 I/O 与 CPU 的完全重叠！
3. **极高的架构复用与可测性**：无 I/O 状态机 `ParquetPushDecoder` 既驱动异步 S3 流 `ParquetRecordBatchStream`，也可直接对接用户自定义的环形缓冲或缓存层，不绑定任何特定异步运行时。

---

## 7. 写入端深度解析：`ArrowWriter` 的内存峰值与 RowGroup 控制

读 Parquet 考验的是裁剪与 I/O 调度，而 **写 Parquet（`ArrowWriter`）最大的生产隐患是 OOM（内存溢出）**。

原因源于 Parquet 的物理结构：每个 RowGroup 内的数据是按 **列块（ColumnChunk）** 连续排布的，因此写入器 **无法来一行写一行，必须在内存里攒齐整个 RowGroup 所有列的编码与压缩页**，直到 RowGroup 结束时才能一次性按列顺序刷入底层文件或对象存储！

我们算一笔具体的写入内存账：
- 假设一张表有 **200 列**，使用默认配置 `DEFAULT_MAX_ROW_GROUP_ROW_COUNT = 1,048,576`（约 104 万行）；
- 即使每列压缩后只占 2 MB，200 列同时在内存里积压就会飙升到 **400 MB**；如果再算上每列最高 1 MiB 的字典编码哈希表（`DEFAULT_DICTIONARY_PAGE_SIZE_LIMIT = 1 MiB`）和未刷出的页缓冲，单路写入器轻松吃掉 **800 MB~1.5 GB** 内存！如果进程同时并发写 8 个分区文件，瞬间 OOM。

因此生产环境使用 `ArrowWriter` 必须掌握三条黄金法则：

1. **务必显式开启压缩！**：翻开 `parquet/src/file/properties.rs`，你会发现一个极易踩坑的默认值——**`DEFAULT_COMPRESSION = Compression::UNCOMPRESSED`**！如果不显式配置 `WriterProperties::builder().set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))`（或 `SNAPPY`/`LZ4_RAW`），写出来的 Parquet 文件不会做任何通用压缩，体积比预期大 3~5 倍！
2. **按内存水位或字节上限主动切分 RowGroup**：不要只依赖行数上限 `max_row_group_row_count`（默认 104 万行）。在 `arrow-rs 60.2.0` 中，既可以通过 `WriterPropertiesBuilder::set_max_row_group_bytes` 设置按字节切分，也可以在每次 `writer.write(&batch)` 之后检查 **`writer.in_progress_size()`** 与 **`writer.memory_size()`**，超过目标阈值（例如 64 到 128 MB）时主动调用 **`writer.flush()`**！此外，云端直写对象存储可使用异步封装 `AsyncArrowWriter`，同时 `ArrowWriter` 默认会在 Footer 中写入 `ARROW:schema` 自定义元数据，确保 Arrow 丰富类型（如时区、`StringView`、`Dictionary`）往返无损。
3. **开启 Page Index 以加速下游查询**：`arrow-rs` 默认 `DEFAULT_STATISTICS_ENABLED = EnabledStatistics::Page` 已经会写出 Page Index（`ColumnIndex` + `OffsetIndex`），且默认将字符串统计和列索引均截断到 64 字节（`DEFAULT_STATISTICS_TRUNCATE_LENGTH = Some(64)`、`DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH = Some(64)`），防止超长文本撑爆 Footer。而在读取端，需要通过 `ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Optional)` 加载 Page Index，并由查询引擎基于它构造 `RowSelection` 才能激活页级跳过！

---

## 8. 性能收益与适用边界总结

| 场景 | 表现与关键机制 | 最佳实践 / 适用边界 |
| :--- | :--- | :--- |
| **宽表高过滤率（保留率 <5%）云端分析** | 列裁剪 + 四级下推 + 延迟物化 + 区间合并，实际下载字节常不到原文件 1% 到 5% | 务必开启 Page Index 与 Zstd/Snappy 压缩，配合异步流式读取 |
| **全表扫描（高保留率 >80%）** | 若过滤放行绝大多数行，逐层 `RowFilter` 延迟物化反而多一轮开销 | 高保留率查询宜直接投影整页顺序解码，跳过 `RowFilter` |
| **高频小批量实时追加写入** | Parquet 写完 Footer 不可修改；每秒写一个小文件会产生海量小文件与元数据爆炸 | 先用 Arrow 内存缓冲或 WAL（Write-Ahead Log，预写式日志）攒批，达到 64 到 128 MB 后再刷成大 Parquet |
| **高基数 UUID（通用唯一随机标识符）/ 随机文本列** | 字典编码在 1 MiB 处触发回退，白白浪费哈希表构建 CPU | 在 `WriterProperties` 中对该列显式关闭字典：`set_column_dictionary_enabled(col, false)` |

---

## 延伸阅读：对应源码入口

- 核心编码与压缩属性默认值：`parquet/src/basic.rs`、`parquet/src/file/properties.rs`
- 延迟物化与行选择引擎：`parquet/src/arrow/arrow_reader/selection/mod.rs`、`parquet/src/arrow/arrow_reader/filter.rs`
- 同步/异步读取器与 Sans-IO 状态机：`parquet/src/arrow/arrow_reader/mod.rs`、`parquet/src/arrow/async_reader/mod.rs`
- 写入器与内存统计：`parquet/src/arrow/arrow_writer/mod.rs`、`parquet/src/arrow/async_writer/mod.rs`
