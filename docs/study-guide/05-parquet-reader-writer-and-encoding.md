# 第 5 章：Parquet 读写引擎、列式编码与延迟物化

如果说 Apache Arrow 是分析引擎的**内存标准**，那么 **Apache Parquet** 就是云原生湖仓一体（Iceberg / Delta Lake / Hudi / DataFusion / OpenObserve）的**磁盘存储标准**。

`arrow-rs` 仓库内置的 `parquet` crate 是目前 Rust 生态最成熟、性能最顶尖的 Parquet 引擎。它不仅实现了完整的底层文件编解码，还针对对象存储（S3 / GCS / OSS）的高延迟特性，打造了**谓词下推（Predicate Pushdown）**、**延迟物化（Late Materialization）**以及 **Sans-IO 异步流式读取架构**。本章我们自底向上把它的核心机制彻底讲透。

---

## 一、Parquet 文件的三层物理结构

Parquet 采用“**先水平切分、再垂直切分**”的混合列存结构（PAX 模型），把一张大表按如下层次组织在单个文件中：

```text
+-------------------------------------------------------------------+
| Magic "PAR1" (4 字节)                                              |
+-------------------------------------------------------------------+
| Row Group 0 (例如 64MB~128MB，包含若干万行)                         |
|   ├── Column Chunk 0 (列 A 的全部数据)                              |
|   │     ├── Dictionary Page (可选，存去重后的字典值)                 |
|   │     ├── Data Page 0 (Definition/Repetition Levels + 编码值)     |
|   │     └── Data Page 1 ...                                        |
|   ├── Column Chunk 1 (列 B 的全部数据)                              |
|   └── ...                                                         |
+-------------------------------------------------------------------+
| Row Group 1 ...                                                   |
+-------------------------------------------------------------------+
| Page Index (可选：ColumnIndex 存每页 Min/Max，OffsetIndex 存页偏移) |
+-------------------------------------------------------------------+
| File Footer (Thrift 编码的 ParquetMetaData：Schema、统计信息、偏移)  |
+-------------------------------------------------------------------+
| Footer Length (4 字节) | Magic "PAR1" (4 字节)                     |
+-------------------------------------------------------------------+
```

读取一个 Parquet 文件时，引擎永远从**文件末尾**开始（先读最后 8 字节拿到 Footer 长度，再一次性把 Footer 读进内存）。利用 Footer 里的统计信息（Min/Max、NullCount、BloomFilter）以及 Page Index，引擎可以在**完全不下载数据页**的情况下，先裁掉 90% 以上不满足查询条件的 RowGroup 和 DataPage。

---

## 二、核心列式编码剖析：`RLE_DICTIONARY`、`DELTA_BINARY_PACKED` 与 `BYTE_STREAM_SPLIT`

Parquet 之所以比行存 CSV/JSON 小 5~10 倍，秘诀在于**先按列特征做专用编码（Encoding），再叠加通用压缩（Zstd / Snappy / LZ4）**。因为同一列的数据类型一致、分布高度相似，专用编码能把数据规整成极易压缩的形态。

打开 `parquet/src/basic.rs:366-445`，我们可以看到 `parquet` crate 支持的全部编码类型及其工程权衡：

```rust
// parquet/src/basic.rs:377-445（节选核心编码枚举）
enum Encoding {
  /// 原始小端序直存（无编码开销）
  PLAIN = 0;
  /// 行程长度与位打包混合编码（常用于空值/嵌套层级 Definition/Repetition Levels）
  RLE = 3;
  /// 差分位打包编码：适合单调递增或相邻差值小的整数列（如自增 ID、时间戳）
  DELTA_BINARY_PACKED = 5;
  /// 字典编码：字典页用 PLAIN 存去重值，数据页用 RLE/Bit-Packing 存紧凑整数下标
  RLE_DICTIONARY = 8;
  /// 字节流拆分编码：专治浮点数/定长列，把每个数的第 k 个字节聚在一起以提升 Zstd 压缩率
  BYTE_STREAM_SPLIT = 9;
  /// 新一代无损浮点自适应编码（Adaptive Lossless floating-Point）
  ALP = 10;
}
```

三种最核心编码的工作原理与适用场景：

| 编码方式 | 原理简述 | 最适用数据类型 | 工程注意事项 |
| :--- | :--- | :--- | :--- |
| **`RLE_DICTIONARY`** | 将列内唯一值写入 Dictionary Page，Data Page 只存极窄位宽的字典索引（并叠加 RLE 游程压缩） | 低/中基数字符串、枚举、状态码、重复度高的数值 | `parquet` crate 默认首选；当字典超限时自动回退到 `PLAIN`；可直接映射为 Arrow `DictionaryArray` 实现零解码物化 |
| **`DELTA_BINARY_PACKED`** | 不存原值，只存首值 + 相邻两项的差值（Delta），再按每块最小所需 bit 数紧密打包 | 排序后的时间戳、递增主键、单调序列 | 压缩率极高，但源码注释明确提醒（`basic.rs:370-374`）：**在谓词下推跳过记录时必须顺序累加还原差分，解码/跳行性能低于 `PLAIN`/`RLE_DICTIONARY`** |
| **`BYTE_STREAM_SPLIT`** | 对 `N` 个 8 字节 `f64`，创建 8 条独立字节流：所有数的第 0 字节放流 0，第 1 字节放流 1……（符号位和指数位高度集中） | 传感器浮点指标、经纬度、高基数无规律 `f32`/`f64` | 自身不减少字节数，但把相似字节聚在一起后，配合 Zstd/Snappy 往往能让浮点列压缩率翻倍 |

---

## 三、谓词下推与延迟物化：`RowSelection` 与 `RowFilter`

假设一张表有 50 列，其中 48 列是长文本和指标列，查询语句是：

```sql
SELECT col_1, col_2, ..., col_50 FROM logs WHERE service = 'auth' AND status = 500;
```

如果先把 50 列全部从 S3 下载并解码成 Arrow `RecordBatch`，再过滤掉 99.9% 的行，绝大部分 I/O 和 CPU 都白费了。

`parquet` crate 通过 **`RowSelection`** 和 **`RowFilter`** 实现了完整的四级过滤流水线：

```text
Level 1: RowGroup 裁剪 (Footer Min/Max 统计 + BloomFilter)  ---> 整块跳过无关 RowGroup
   │
   ▼
Level 2: Page Index 裁剪 (ColumnIndex + OffsetIndex)        ---> 生成初始 RowSelection，跳过无关 DataPage I/O
   │
   ▼
Level 3: RowFilter 延迟物化 (仅解码过滤列 `service`/`status`) ---> 逐个计算 ArrowPredicate，不断收窄 RowSelection
   │
   ▼
Level 4: 最终投影读取 (按最终 RowSelection 解码剩余 48 列)     ---> 跳过未命中页的 I/O 与解码，输出 RecordBatch
```

### 3.1 `RowSelection`：游程与位图双后端行选择计划

`RowSelection` 用来精确描述“在当前 RowGroup 中，哪些行要跳过、哪些行要读取”。在 `arrow-rs 60.2.0` 中，它巧妙地支持**两种底层存储形态**（源码见 `parquet/src/arrow/arrow_reader/selection/mod.rs:108-117` 与 `selector.rs:19-25`）：

```rust
// parquet/src/arrow/arrow_reader/selection/mod.rs:108-117
#[derive(Default, Clone)]
pub struct RowSelection {
    inner: RowSelectionInner,
}

#[derive(Debug, Clone)]
pub(crate) enum RowSelectionInner {
    /// RLE 游程模式：例如 [skip(10000), select(50), skip(20000)]，适合连续区间过滤与 Page Index 裁剪
    Selectors(Vec<RowSelector>),
    /// 紧凑位图模式：当上游谓词直接产出稀疏 BooleanBuffer 时原样保留，避免无谓的游程转换开销
    Mask(Box<MaskSelection>),
}
```

```rust
// parquet/src/arrow/arrow_reader/selection/selector.rs:19-25
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct RowSelector {
    /// 连续的行数
    pub row_count: usize,
    /// true 表示跳过这批行，false 表示选中读取
    pub skip: bool,
}
```

当 `RowSelection` 跳过一整页数据时，读取器不仅省去了该页的 CPU 解码，**连这一页的磁盘/对象存储字节范围（Byte Range）都不会发起 I/O 请求**！

### 3.2 `RowFilter` 与同列谓词融合（`fuse_same_projection`）

`RowFilter` 持有按顺序排列的 `Vec<Box<dyn ArrowPredicate>>`（源码见 `parquet/src/arrow/arrow_reader/filter.rs:171-209`）。执行时：

1. 只为第 1 个谓词投影所需的列，应用当前 `RowSelection` 解码，求值后得到 `BooleanArray`，与当前 `RowSelection` 求交集，得到更窄的 `RowSelection`。
2. 把更窄的 `RowSelection` 交给第 2 个谓词，依次类推。
3. **同列融合优化**：如果相邻两个谓词作用在同一个简单列上（例如 `age > 20` 和 `age < 30`），`RowFilter::fuse_same_projection` 会自动把它们合并为一个 `FusedPredicate`，避免把 `age` 列重复解码两次！

---

## 四、异步对象存储引擎：`ParquetRecordBatchStream` 与 Sans-IO 解码器

在云原生架构下，Parquet 文件大多存放在 S3 / GCS / OSS 等对象存储上，单次 HTTP GET 的网络延迟高达几十到上百毫秒。如果每读一个 ColumnChunk 或 DataPage 就发一次请求，吞吐会瞬间跌到谷底。

`parquet/src/arrow/async_reader/mod.rs` 为此设计了两层极其优雅的解耦架构：

1. **`AsyncFileReader` trait**（`mod.rs:149-160`）：抽象底层异步存储接口，核心方法是 **`get_byte_ranges(&mut self, ranges: Vec<Range<u64>>)`**。接入 `object_store` 时，可以把相邻的小区间自动合并成少量大 HTTP Range 请求并并发拉取。
2. **Sans-IO 状态机 `ParquetPushDecoder`**（`mod.rs:773-835`）：`ParquetRecordBatchStream<T>` 自身只负责驱动异步 I/O，真正的 Parquet 解析逻辑全部沉淀在**完全不含任何 I/O 代码**的 `ParquetPushDecoder` 状态机里！

看 `parquet/src/arrow/async_reader/mod.rs:773-780` 与 `817-835`：

```rust
// parquet/src/arrow/async_reader/mod.rs:773-780
pub struct ParquetRecordBatchStream<T> {
    /// 投影后的输出 Arrow Schema
    schema: SchemaRef,
    /// 当前异步 I/O 请求状态（持有 AsyncFileReader 或正在飞行中的 Future）
    request_state: RequestState<T>,
    /// 纯内存、无 I/O 的推送式解码状态机（Sans-IO 设计）
    decoder: ParquetPushDecoder,
}
```

```rust
// parquet/src/arrow/async_reader/mod.rs:817-835（核心状态机循环）
pub async fn next_row_group(&mut self) -> Result<Option<ParquetRecordBatchReader>> {
    loop {
        let request_state = std::mem::replace(&mut self.request_state, RequestState::Done);
        match request_state {
            RequestState::None { input } => {
                // 询问 Sans-IO 解码器：当前手里的数据够不够解出下一个 RowGroup？
                match self.decoder.try_next_reader()? {
                    // 数据不够：解码器精确吐出本次所需的所有字节区间 ranges，一次性批量发起异步 I/O！
                    DecodeResult::NeedsData(ranges) => {
                        self.request_state = RequestState::begin_request(input, ranges);
                    }
                    // 数据就绪：直接产出同步的 ParquetRecordBatchReader，甚至可以丢给线程池并行解码
                    DecodeResult::Data(reader) => {
                        self.request_state = RequestState::None { input };
                        return Ok(Some(reader));
                    }
                    DecodeResult::Finished => return Ok(None),
                }
            }
            ...
        }
    }
}
```

这种 **Sans-IO 状态机**设计带来的工程红利巨大：
- 同步读取器、异步 Tokio 流、甚至用户自定义的零拷贝环形缓冲区，全部复用同一套解码核心；
- 解码器能够一次性算出整个 RowGroup（经过 `RowSelection` 和 `ProjectionMask` 裁剪后）所需的精确字节范围列表 `ranges`，把对象存储的 RTT 延迟降到最低；
- 拿到 `ParquetRecordBatchReader` 后，CPU 密集型的解压与解码可以无缝卸载到独立线程池，与网络异步 I/O 完全流水线重叠（Overlap）。

---

## 五、写入端要点：`ArrowWriter` 的内存与 RowGroup 控制

写入路径 `ArrowWriter`（`parquet/src/arrow/arrow_writer/mod.rs`）面临的则是另一类工程挑战：**因为 Parquet 要求按列块连续写出，写入器必须在内存里缓存完一整个 RowGroup 的编码数据，才能刷盘**。

因此生产环境使用 `ArrowWriter` 时有三条关键实践：

1. **监控缓冲水位并主动刷盘**：源码文档（`arrow_writer/mod.rs:89-115`）明确建议定期检查 `writer.in_progress_size()` 或 `writer.memory_size()`，超过阈值时主动调用 `writer.flush()` 切分 RowGroup，防止宽表写入触发 OOM。
2. **平衡 RowGroup 大小**：RowGroup 过小会导致元数据膨胀、字典压缩率下降；过大则内存峰值高且粗粒度裁剪效果变差，通常建议单个 RowGroup 在 64MB~128MB（或 10 万~100 万行）之间。
3. **逻辑等价类型自动兼容**：`ArrowWriter` 允许向同一列交替写入逻辑等价的 Arrow 数组（例如 `StringArray`、`LargeStringArray`、`StringViewArray` 甚至字典编码数组），极大简化了上游流式写入管线的类型对齐。

---

## 六、本章小结

1. **三层结构 + 尾部元数据**：Parquet 通过 Footer 与 Page Index 实现不读数据即裁剪。
2. **编码选型决定读写速度**：`RLE_DICTIONARY` 兼顾压缩率与解码速度；`DELTA_BINARY_PACKED` 压缩率高但跳行慢；`BYTE_STREAM_SPLIT` 是浮点列压缩利器。
3. **延迟物化是查询加速核心**：`RowSelection`（RLE + 位图双后端）配合 `RowFilter`（支持同列谓词融合），把 I/O 和 CPU 解码压缩到最小必要行集。
4. **Sans-IO 异步架构**：`ParquetRecordBatchStream` 通过 `ParquetPushDecoder` 精准计算批量字节区间，完美适配云原生对象存储。

下一章是本系列的收官之作：我们将跳出具体功能模块，从 Rust 系统工程师的视角审视 `arrow-rs` 最硬核的工程智慧——**如何在遍布 `unsafe` 的零拷贝和 FFI 世界里，建立坚不可摧的内存安全防线**。
