> **零门槛先修**：如果直接读源码较吃力，建议先读 [原理与架构设计博客系列（通俗入门版）](../blog-zh-CN/README.md) · [原理博客单页版](../blog-zh-CN/arrow-rs-blog-full.md) · [原理博客 EPUB](../blog-zh-CN/arrow-rs-blog-zh-CN.epub)

> **在线阅读**：[单页完整版 Markdown（浏览器直接预览）](arrow-rs-study-guide-full.md) · [Kindle EPUB 下载（2:1 等宽字体）](arrow-rs-study-guide-zh-CN.epub)

# Apache Arrow-rs 源码深潜指南：列式内存标准、向量化内核与 Parquet 引擎

> 基于 `apache/arrow-rs` 主干源码（版本 `60.2.0`，commit `9cecf89`，Rust Edition 2024 / MSRV 1.88）编写。
> 本系列采用「原理博客 + 核心源码导读 + 术语表」结构，所有架构论断、文件路径与代码片段均逐行核对自真实源码。

---

## 一、为什么 Apache Arrow 是现代分析引擎的共同底座？

在过去十年里，大数据与分析型数据库生态出现了一个罕见的共识：几乎所有新一代计算引擎都在内存层统一到了 **Apache Arrow**。

如果你翻开下面这些知名项目的 `Cargo.toml`，会发现它们的核心依赖树都指向同一个仓库——`apache/arrow-rs`：

- **Apache DataFusion**：Rust 生态最核心的可扩展 SQL / DataFrame 查询引擎，物理算子之间传递的数据单元直接就是 `RecordBatch`。
- **Apache DataFusion Comet & Apache Auron（原 Blaze）**：Apache Spark 的原生向量化加速引擎，通过 Arrow C Data Interface 跨越 JVM 与 Rust 的 JNI 边界，实现零拷贝数据交换。
- **OpenObserve / GreptimeDB / InfluxDB 3.0**：新一代云原生可观测性与时序数据库，用 Arrow 做实时写入与查询缓冲，用 `parquet` crate 做冷数据持久化与下推裁剪。

在 Arrow 出现之前，每个系统都有自己的私有内存格式：Spark 有 `UnsafeRow`，Hive 有 `LazySimpleSerDe`，Python pandas 有 NumPy/Object 数组，数据库有各自的页式行存格式。只要跨系统或跨语言交换数据，就必须经历漫长的「序列化 -> 网络/IPC 传输 -> 反序列化」过程，CPU 时间往往有 60% 到 80% 消耗在格式转换上。

Apache Arrow 用一套**与语言无关、SIMD 友好、支持零拷贝切片的列式内存规范**终结了这种内耗：

1. **列式连续布局**：同一列的数据紧挨着存放在一块对齐的连续内存中，CPU 缓存命中率极高，且天然适配 AVX2 / AVX-512 / NEON 等向量化指令。
2. **O(1) 零拷贝共享**：通过引用计数与偏移量视图，切片、跨线程传递、IPC 通信以及跨语言 FFI（如 Rust <-> Java / Python / C++）都不需要拷贝底层字节。
3. **存储与计算无缝衔接**：`arrow-rs` 仓库不仅实现了 Arrow 内存标准与计算内核，还内置了工业级 `parquet` crate，能够直接将磁盘上的 Parquet 列块按需解码为内存中的 Arrow `RecordBatch`，并支持谓词下推与延迟物化。

---

## 二、阅读路线图

本指南共 6 篇深度正文 + 1 份术语表，建议按顺序阅读；如果你更关心特定子系统，也可以按需跳转：

| 章节 | 文件 | 核心主题 | 适合解决的问题 |
| :--- | :--- | :--- | :--- |
| 第 1 章 | [01-columnar-memory-and-arrow-buffer.md](./01-columnar-memory-and-arrow-buffer.md) | 列式内存、`Buffer` 与 `ArrayData` | 为什么 Arrow 内存要对齐？`Buffer` 如何做到零拷贝切片？空值位图怎么存？ |
| 第 2 章 | [02-array-hierarchy-stringview-and-dictionary.md](./02-array-hierarchy-stringview-and-dictionary.md) | 数组类型体系、`StringView` 与字典编码 | `PrimitiveArray`、`StringView`（German Strings）、`DictionaryArray`、`RecordBatch` 内部长什么样？ |
| 第 3 章 | [03-compute-kernels-simd-and-selection.md](./03-compute-kernels-simd-and-selection.md) | 向量化计算内核、SIMD 与选择算子 | `filter`/`take`/`interleave`/`lexsort` 如何避免分支预测失败并触发 LLVM 自动向量化？ |
| 第 4 章 | [04-arrow-ipc-flight-and-c-data-interface.md](./04-arrow-ipc-flight-and-c-data-interface.md) | Arrow IPC、Flight 与 C Data Interface | Comet/Auron 怎么通过 `FFI_ArrowArray` 零拷贝跨 JNI？IPC 流式格式与 Flight RPC 如何工作？ |
| 第 5 章 | [05-parquet-reader-writer-and-encoding.md](./05-parquet-reader-writer-and-encoding.md) | Parquet 读写引擎、编码与延迟物化 | RowGroup/Page 如何组织？`RLE_DICTIONARY`/`DELTA_BINARY_PACKED` 怎么解码？`RowSelection` 如何跳过无用行？ |
| 第 6 章 | [06-memory-safety-ffi-and-engineering-lessons.md](./06-memory-safety-ffi-and-engineering-lessons.md) | 内存安全边界、FFI 生命周期与工程启示 | `arrow-rs` 如何在大量 `unsafe` 零拷贝操作下守住 Rust 的内存安全不变量？ |
| 附录 | [glossary.md](./glossary.md) | 核心术语表 | 快速查阅 Arrow、Parquet、SIMD 与 Rust 系统编程高频术语。 |

---

## 三、Workspace Crate 全景图

`arrow-rs` 采用高度模块化的 Cargo Workspace 设计（见根目录 `Cargo.toml:7-36`）。拆分细粒度 crate 的最大好处是**按需编译**与**解耦依赖**——比如只做类型定义的库只需依赖 `arrow-schema`，无需把整个计算内核或 Parquet 引擎拉进来。

核心 crate 分层如下：

```text
+-----------------------------------------------------------------------+
|                         顶层门面与生态扩展                                |
|   arrow (聚合重导出)  |  arrow-flight (RPC)  |  arrow-pyarrow (Python)  |
+-----------------------------------------------------------------------+
|                         文件格式与序列化层                               |
|   parquet (+ variant/geospatial) | arrow-ipc | arrow-csv | arrow-json |
+-----------------------------------------------------------------------+
|                           向量化计算内核层                               |
|   arrow-arith | arrow-select | arrow-ord | arrow-cast | arrow-string  |
|   arrow-row (行编码排序键)    | arrow-cmp                             |
+-----------------------------------------------------------------------+
|                          数组抽象与批次层                                |
|   arrow-array (Primitive/ByteView/Dictionary/Struct/List/RecordBatch) |
+-----------------------------------------------------------------------+
|                        基础内存、类型与元数据层                           |
|   arrow-data (ArrayData + FFI) | arrow-buffer (Buffer) | arrow-schema |
+-----------------------------------------------------------------------+
```

| Crate 名称 | 核心职责 | 关键类型 / 模块 |
| :--- | :--- | :--- |
| `arrow-buffer` | 底层对齐内存分配、引用计数缓冲、位图与原生类型 trait | `Buffer`、`MutableBuffer`、`NullBuffer`、`BooleanBuffer`、`ScalarBuffer` |
| `arrow-schema` | 逻辑类型系统与表结构定义（不依赖实际数据） | `DataType`、`Field`、`Schema`、`TimeUnit` |
| `arrow-data` | 无类型的底层列数据容器、完整性校验与 C FFI 结构 | `ArrayData`、`FFI_ArrowArray`、`FFI_ArrowSchema` |
| `arrow-array` | 强类型列数组实现、构建器与二维表批次 | `Array`、`PrimitiveArray`、`GenericByteViewArray`、`RecordBatch` |
| `arrow-arith` | 向量化算术、位运算、聚合与空值传播原语 | `unary`、`binary`、`add`、`sum` |
| `arrow-select` | 行过滤、随机索引采样、合并与交错重排 | `filter`、`take`、`interleave`、`concat` |
| `arrow-ord` | 排序、多列字典序排序与排名 | `sort`、`lexsort`、`lexsort_to_indices` |
| `arrow-row` | 将多列值编码为可按字节直接比较的紧凑行格式 | `RowConverter`、`Rows` |
| `arrow-ipc` | Arrow IPC 流式格式与文件格式（FlatBuffers + 零拷贝页） | `StreamReader`、`FileReader`、`StreamWriter`、`FileWriter` |
| `arrow-flight` | 基于 gRPC / Tonic 的高性能列式数据传输协议 | `FlightService`、`FlightClient`、`FlightData` |
| `parquet` | Apache Parquet 同步/异步读写、编码解码与谓词下推 | `ParquetRecordBatchReader`、`ParquetRecordBatchStream`、`RowSelection`、`ArrowWriter` |
| `arrow` | 面向终端用户的聚合 crate，通过 feature 开关重导出各子 crate | 统一 `use arrow::...` 入口 |

---

## 四、阅读建议

1. **先抓数据流，再看 Rust 语法**：每一章都会先用通俗的中文讲清楚“为什么这样设计”以及“数据在内存里怎么排布”，再给出真实源码。
2. **留意 `SAFETY` 注释**：`arrow-rs` 是学习 Rust 高性能系统编程的绝佳范本，代码中每一处 `unsafe` 几乎都写明了前置不变量（invariant），第 6 章会专门拆解这套安全防御体系。
3. **对照源码阅读**：文中所有代码片段都标注了仓库相对路径和精确行号（例如 `arrow-buffer/src/buffer/immutable.rs:70-84`），建议在编辑器中打开对应文件结合上下文阅读。
