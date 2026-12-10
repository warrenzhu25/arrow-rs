# Apache Arrow-rs 原理与源码导读（完整单页版）

> 本文件由分章文档自动汇总，方便在 GitHub 浏览器中一页到底连续阅读。需要离线或 Kindle 阅读可下载 [arrow-rs-study-guide-zh-CN.epub](arrow-rs-study-guide-zh-CN.epub)。

## 目录

- [Apache Arrow-rs 源码深潜指南：列式内存标准、向量化内核与 Parquet 引擎](#part-0)
- [第 1 章：列式内存布局、`Buffer` 与 `ArrayData` 内核](#part-1)
- [第 2 章：数组类型体系、`StringView` 与字典编码](#part-2)
- [第 3 章：向量化计算内核、SIMD 与选择算子](#part-3)
- [第 4 章：零拷贝 IPC、Arrow Flight 与 C Data Interface](#part-4)
- [第 5 章：Parquet 读写引擎、列式编码与延迟物化](#part-5)
- [第 6 章：内存安全边界、FFI 生命周期与系统工程启示](#part-6)
- [Apache Arrow-rs 与 Parquet 核心术语表（Glossary）](#part-7)

---

<a id="part-0"></a>

## Apache Arrow-rs 源码深潜指南：列式内存标准、向量化内核与 Parquet 引擎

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


---

<a id="part-1"></a>

## 第 1 章：列式内存布局、`Buffer` 与 `ArrayData` 内核

在深入任何计算算子或 Parquet 解码器之前，我们必须先看清 Apache Arrow 最底层的基石：**一块字节在内存里到底是怎么分配、对齐、共享、标记空值并组织成数组的**。

这一章我们只做一件事：顺着内存的抽象层级，从最底层的 `ALIGNMENT` 和 `Bytes` 一路往上走到 `Buffer`、`MutableBuffer`、`NullBuffer`，最后到达承上启下的通用数组容器 `ArrayData`。

---

## 一、背景：行存与列存的本质差异

假设我们有一张存储订单的表，包含 4 列：`order_id (Int64)`、`user_id (Int64)`、`amount (Float64)`、`region (Utf8)`，现在要执行一条典型的分析查询：

```sql
SELECT SUM(amount) FROM orders WHERE region = 'US';
```

### 1.1 行式内存（Row-Oriented）的痛点

在传统的行式内存布局（例如 Rust 里的 `Vec<Order>` 或数据库的堆表页面）中，同一条记录的所有字段紧挨着存放：

```text
内存地址递增 --->
[ order_id_0 | user_id_0 | amount_0 | region_0 ][ order_id_1 | user_id_1 | amount_1 | region_1 ] ...
```

当 CPU 只需要累加 `amount` 时，现代 CPU 每次从主存加载数据到 L1/L2 缓存的最小单位是一个 **Cache Line（通常为 64 字节）**。在行存布局下，一个 Cache Line 里塞满了根本用不到的 `order_id`、`user_id` 和 `region` 指针，有效数据占比可能不到 25%。更糟的是，因为相邻两行的 `amount` 在内存里并不连续，CPU 无法用一条 **SIMD（单指令多数据）** 指令同时把 4 个或 8 个 `f64` 装进向量寄存器里做并行加法。

### 1.2 列式内存（Columnar）的优势

在 Apache Arrow 的列式内存布局中，同一列的值被打包在独立的连续缓冲区里：

```text
amount 列 Buffer: [ amount_0 | amount_1 | amount_2 | amount_3 | amount_4 | ... ]
region 列 Buffer: [ "US" | "EU" | "US" | "AP" | ... ]
```

这种布局带来三个立竿见影的工程收益：

1. **缓存行利用率接近 100%**：扫描 `amount` 列时，读进 L1 Cache 的每一个字节都是有用的数值，硬件预取器（Hardware Prefetcher）可以轻松预测顺序访问模式。
2. **天然适配 SIMD 向量化**：连续的 `f64` 数组可以直接装入 256-bit（AVX2，一次 4 个 `f64`）或 512-bit（AVX-512，一次 8 个 `f64`）寄存器，编译器（LLVM）甚至可以自动把简单的循环向量化。
3. **零拷贝 IPC 与跨语言共享**：因为每一列都是自包含的平坦字节数组，没有分散在堆上的对象指针，所以把一块内存原封不动地通过 mmap、共享内存、gRPC 或 JNI 交给另一个进程/语言，接收方不需要反序列化，直接按偏移量读取即可。

| 维度 | 行式内存（如 `Vec<Struct>`） | 列式内存（Apache Arrow） |
| :--- | :--- | :--- |
| 单行点查 / 写入 | 优秀（一次访存读完整行） | 较差（需访问多列缓冲） |
| 扫描聚合（OLAP） | 差（大量无关字段污染 Cache） | 极佳（仅加载目标列） |
| SIMD 自动向量化 | 困难（步长不连续，需 gather） | 天然支持（连续对齐内存） |
| 空值表示开销 | 每字段 `Option<T>` 导致对齐膨胀 | 独立 1 bit/元素 位图（紧凑且可位运算） |
| 跨语言零拷贝 | 几乎不可能（依赖语言对象布局） | 原生支持（标准平坦字节布局） |

---

## 二、缓存行对齐：`ALIGNMENT` 与 64 字节填充

很多人听说过“Arrow 内存是 64 字节对齐的”，这在规范层面没错，但在 `arrow-rs` 的真实实现中，细节比传闻更讲究。

打开 `arrow-buffer/src/alloc/alignment.rs`，你会发现 `arrow-rs` 并没有把所有 CPU 架构都硬编码成 64 字节，而是借鉴了 Intel TBB 与 `cuneiform` 的缓存感知策略：

- 在 `aarch64`、`riscv64`、`wasm32`、`x86` 上，`ALIGNMENT = 64`（`1 << 6`）。
- 在 **`x86_64`** 上，`ALIGNMENT = 128`（`1 << 7`）！原因是 Intel 架构的 L2D 硬件流预取器（L2D Streamer）以 128 字节（两个 64 字节 Cache Line 成对）为单位预取，128 字节对齐可以同时满足 64 字节 Arrow 规范要求和更高带宽的 L2 预取，并且避免多核场景下的伪共享（False Sharing）。

源码见 `arrow-buffer/src/alloc/alignment.rs:14-26` 与 `92-95`：

```rust
// arrow-buffer/src/alloc/alignment.rs:14-25
#[cfg(target_arch = "x86")]
pub const ALIGNMENT: usize = 1 << 6; // 64 字节

// Intel x86_64 L2D streamer 按 128 字节块预取，128 同样是 64 的整数倍
#[cfg(target_arch = "x86_64")]
pub const ALIGNMENT: usize = 1 << 7; // 128 字节
```

```rust
// arrow-buffer/src/alloc/alignment.rs:93-94
#[cfg(target_arch = "aarch64")]
pub const ALIGNMENT: usize = 1 << 6; // 64 字节
```

而在分配容量时，`MutableBuffer::try_with_capacity` 会把请求的字节数向上取整到 **64 字节的整数倍**，再以 `ALIGNMENT` 作为起始地址对齐去调用系统分配器 `std::alloc::alloc`。这样做有两个好处：一是符合 Arrow 规范对缓冲区尾部填充（padding）的建议，二是在执行 SIMD 加载或 64-bit 位图块读取时，尾部有安全余量。

源码见 `arrow-buffer/src/buffer/mutable.rs:147-171`：

```rust
// arrow-buffer/src/buffer/mutable.rs:147-171
pub fn try_with_capacity(capacity: usize) -> Result<Self, MutableBufferError> {
    // 容量向上对齐到 64 字节倍数，防止溢出
    let capacity = capacity
        .checked_next_multiple_of(64)
        .ok_or(MutableBufferError::LayoutError)?;
    // 起始地址按目标架构的 ALIGNMENT（x86_64 为 128B，ARM64 为 64B）对齐
    let layout = Layout::from_size_align(capacity, ALIGNMENT)
        .map_err(|_| MutableBufferError::LayoutError)?;
    let data = match layout.size() {
        // 0 字节分配不调用系统 alloc，返回对齐的悬空指针（dangling_ptr）
        0 => dangling_ptr(),
        _ => {
            // Safety: Verified size != 0
            let raw_ptr = unsafe { std::alloc::alloc(layout) };
            match NonNull::new(raw_ptr) {
                Some(ptr) => ptr,
                None => return Err(MutableBufferError::AllocationError(layout)),
            }
        }
    };
    Ok(Self {
        data,
        len: 0,
        layout,
        #[cfg(feature = "pool")]
        reservation: TrackedReservation::default(),
    })
}
```

---

## 三、所有权与零拷贝基石：`Bytes`、`Deallocation` 与 `Buffer`

Arrow 的内存管理面临一个棘手的需求：**同一套 `Buffer` 类型，既要能管理 Rust 自己分配的堆内存，又要能零拷贝接管外部内存**——比如 `mmap` 映射的文件、网络收到的 `bytes::Bytes`，或是通过 C Data Interface 从 Java/C++ 传进来的内存块，并在最后一个引用消失时调用正确的释放函数。

`arrow-buffer` 通过三层封装优雅地解决了这个问题：

```text
Buffer (可廉价 Clone / O(1) 切片的视图句柄)
  ├── data: Arc<Bytes>          ---> 引用计数，多个切片共享同一底层内存
  ├── ptr: *const u8            ---> 指向当前切片的起始字节（不是 offset！）
  └── length: usize             ---> 当前切片可见的字节长度
         │
         ▼
Bytes (底层不可变连续内存块，负责最终释放)
  ├── ptr: NonNull<u8>          ---> 整块分配的原始起始地址
  ├── len: usize                ---> 整块分配的长度
  └── deallocation: Deallocation
         ├── Standard(Layout)                   ---> 调用 std::alloc::dealloc
         └── Custom(Arc<dyn Allocation>, usize) ---> drop 外部 owner 触发自定义释放
```

### 3.1 `Deallocation` 与 `Bytes`

打开 `arrow-buffer/src/alloc/mod.rs:18-31` 和 `arrow-buffer/src/bytes.rs:32-45`：

```rust
// arrow-buffer/src/alloc/mod.rs:18-31
/// 外部内存所有者标记 trait：只要满足跨线程安全（Send + Sync）与异常安全（RefUnwindSafe），
/// 任何 Rust 类型都自动实现 Allocation（blanket impl）。
pub trait Allocation: RefUnwindSafe + Send + Sync {}

impl<T: RefUnwindSafe + Send + Sync> Allocation for T {}

pub(crate) enum Deallocation {
    /// 由 Rust 标准分配器分配的内存，释放时使用 std::alloc::dealloc
    Standard(Layout),
    /// 由外部（如 FFI、mmap、Vec、bytes::Bytes）管理的内存
    /// 当 Arc<dyn Allocation> 引用计数归零时，自动调用其 Drop 完成释放
    Custom(Arc<dyn Allocation>, usize),
}
```

```rust
// arrow-buffer/src/bytes.rs:32-45
pub(crate) struct Bytes {
    /// 原始内存块的起始非空指针
    ptr: NonNull<u8>,
    /// 内存块可见字节数
    len: usize,
    /// 决定 Drop 时如何释放这块内存
    deallocation: Deallocation,
    /// 可选的内存池统计句柄（开启 `pool` feature 时启用）
    #[cfg(feature = "pool")]
    pub(super) reservation: TrackedReservation,
}
```

这种设计非常巧妙：`Deallocation` 大小严格控制在 3 个 `usize`（64 位机上 24 字节，文件末尾有单元测试断言 `test_size_of_deallocation`）。当 `Buffer::from_vec` 把一个 Rust `Vec<T>` 转为 `Buffer` 时，甚至不需要拷贝数据，直接接管 `Vec` 的堆分配即可。

### 3.2 `Buffer` 为什么存原始指针 `ptr` 而不是字节偏移 `offset`？

看 `arrow-buffer/src/buffer/immutable.rs:70-84`，这里藏着一条极具含金量的编译器优化注释：

```rust
// arrow-buffer/src/buffer/immutable.rs:70-84
#[derive(Clone, Debug)]
pub struct Buffer {
    /// 底层共享的字节块（通过 Arc 实现多线程零拷贝共享）
    data: Arc<Bytes>,

    /// 指向 `data` 内部的起始指针。
    /// 注释直指核心：存裸指针而不是 offset，是为了避免每次访问都做指针加法，
    /// 否则会导致 LLVM 无法正确识别连续内存并放弃自动向量化（auto-vectorization）！
    ptr: *const u8,

    /// 当前视图的字节长度，始终满足 <= data.len()
    length: usize,
}
```

当我们需要对 `Buffer` 做切片时，`try_slice_with_length` 只是检查边界、把 `ptr` 往前推进 `offset` 字节，然后 `Arc::clone(&self.data)`，完全没有内存拷贝，时间复杂度为严格的 **O(1)**（源码见 `arrow-buffer/src/buffer/immutable.rs:295-311`）：

```rust
// arrow-buffer/src/buffer/immutable.rs:295-311
pub fn try_slice_with_length(
    &self,
    offset: usize,
    length: usize,
) -> Result<Self, SliceOutOfBoundsError> {
    if offset.saturating_add(length) > self.length {
        return Err(SliceOutOfBoundsError::new(offset, length, self.length));
    }
    // Safety: 上面已经保证 offset + length <= self.length
    let ptr = unsafe { self.ptr.add(offset) };
    Ok(Self {
        data: self.data.clone(), // 仅原子递增引用计数，零字节拷贝
        ptr,
        length,
    })
}
```

另外，如果某个 `Buffer` 当前是**独占所有权**（`Arc::strong_count == 1`），`arrow-buffer` 还支持通过 `into_mutable()` 零拷贝转换回 `MutableBuffer` 进行原地修改，或者通过 `shrink_to_fit()` 尝试原地 `realloc` 收缩多余容量。

---

## 四、空值位图：`NullBuffer` 的紧凑表达与位运算加速

在数据库和分析引擎里，几乎每一列都可能包含 `NULL`。如果像普通 Rust 代码那样用 `Vec<Option<i64>>` 存储数据，每个 8 字节的 `i64` 会因为枚举判别式（tag）和内存对齐直接膨胀成 16 字节——**内存占用翻倍，缓存带宽腰斩**。

Arrow 规范的做法是把“值”和“是否为空”彻底拆开：

- **值缓冲区（Values Buffer）**：紧凑存放所有元素的字节；如果某个槽位是 `NULL`，对应位置的值可以是任意未定义字节（通常是 0），计算内核会直接忽略它。
- **有效性位图（Validity Bitmap / `NullBuffer`）**：每个元素只占 **1 个 bit**。**`1` 表示有效（非空），`0` 表示空值（NULL）**，按小端位序（LSB-first）打包进字节流中。如果整列没有空值，`NullBuffer` 直接为 `None`，连位图内存都省掉了！

打开 `arrow-buffer/src/buffer/null.rs:21-33` 和 `71-79`：

```rust
// arrow-buffer/src/buffer/null.rs:21-32
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct NullBuffer {
    /// 底层按位打包的布尔缓冲区，自带位级 offset 与 len
    buffer: BooleanBuffer,
    /// 预先缓存的空值计数（0 的个数），让 null_count() 成为 O(1) 操作
    null_count: usize,
}

impl NullBuffer {
    /// 构造 NullBuffer 时利用 popcnt 统计 1 的个数，算出空值总数
    pub fn new(buffer: BooleanBuffer) -> Self {
        let null_count = buffer.len() - buffer.count_set_bits();
        Self { buffer, null_count }
    }
```

把空值抽离成独立位图还有一个巨大的性能红利——**空值传播（Null Propagation）与算术计算完全解耦**。比如计算两列相加 `a + b`：在 SQL 语义里，只要 `a[i]` 或 `b[i]` 为 NULL，结果就是 NULL。有了 `NullBuffer`，内核不需要在循环里逐个判断 `if a.is_null(i) || b.is_null(i)`，而是直接对两个位图做一次按位与（Bitwise AND），一次 CPU 指令就能处理 64 个（或配合 SIMD 处理 256/512 个）元素的空值状态！

```rust
// arrow-buffer/src/buffer/null.rs:71-79
pub fn union(lhs: Option<&NullBuffer>, rhs: Option<&NullBuffer>) -> Option<NullBuffer> {
    match (lhs, rhs) {
        // 两边都有空值位图时，直接按位与（&）：只要有一边为 0（NULL），结果就是 0（NULL）
        (Some(lhs), Some(rhs)) if lhs.null_count() > 0 || rhs.null_count() > 0 => {
            Some(Self::new(lhs.inner() & rhs.inner()))
        }
        // 只有一边存在空值，直接 O(1) 克隆其 NullBuffer
        (Some(n), None) | (None, Some(n)) if n.null_count() > 0 => Some(n.clone()),
        // 两边都没有空值，返回 None，零分配
        (_, _) => None,
    }
}
```

---

## 五、承上启下的通用容器：`ArrayData`

在 `arrow-buffer`（纯字节与位图）和 `arrow-array`（强类型数组如 `Int64Array`、`StringArray`、`ListArray`）之间，隔着一层位于 `arrow-data` crate 的 **`ArrayData`**。

为什么需要这一层？因为 Arrow 的所有数组类型（无论是定长数值、变长字符串、嵌套结构体还是字典）在物理层面上都可以统一抽象为同一个递归数据结构：

- 一个逻辑类型 `data_type: DataType`
- 逻辑长度 `len: usize` 与逻辑偏移 `offset: usize`
- 若干个底层数据缓冲区 `buffers: Vec<Buffer>`（不同类型约定不同数量的 buffer）
- 若干个子数组 `child_data: Vec<ArrayData>`（嵌套类型如 `List`、`Struct`、`Dictionary` 使用）
- 一个可选的空值位图 `nulls: Option<NullBuffer>`

源码见 `arrow-data/src/data.rs:229-280`：

```rust
// arrow-data/src/data.rs:229-280（节选核心字段）
#[derive(Debug, Clone)]
pub struct ArrayData {
    /// 逻辑数据类型（如 Int64, Utf8, List(Field), Struct(...)）
    data_type: DataType,

    /// 当前数组逻辑元素个数
    len: usize,

    /// 逻辑元素偏移量（单位是“元素个数”，不是字节数！）
    /// 注意：offset 作用于 buffers 和 child_data，但【不】作用于 nulls
    offset: usize,

    /// 物理缓冲区列表，顺序由 Arrow 列式规范严格定义
    buffers: Vec<Buffer>,

    /// 子数组数据（嵌套类型如 ListArray、StructArray、DictionaryArray 使用）
    child_data: Vec<ArrayData>,

    /// 空值位图；None 表示全非空。
    /// NullBuffer 内部自带位级 offset，始终精确对应当前 len 个元素
    nulls: Option<NullBuffer>,
}
```

### 5.1 常见类型在 `ArrayData` 中的缓冲区排布

不同类型对 `buffers` 和 `child_data` 的使用方式完全遵循 Arrow 物理内存规范：

| Arrow 类型 | `buffers[0]` | `buffers[1]` | `buffers[2..]` | `child_data` |
| :--- | :--- | :--- | :--- | :--- |
| `Primitive`（如 `Int64`） | 定长值数组（`len * sizeof(T)` 字节） | 无 | 无 | 无 |
| `Boolean` | 按位打包的布尔位图 | 无 | 无 | 无 |
| `Utf8` / `Binary` | 偏移量数组（`i32`，长度 `len + 1`） | 连续拼接的字符串字节流 | 无 | 无 |
| `Utf8View` / `BinaryView` | 16 字节视图数组（`u128` 序列） | 外部字符串数据块 0 | 外部数据块 1..N | 无 |
| `List` | 偏移量数组（`i32`，长度 `len + 1`） | 无 | 无 | `[元素子数组]` |
| `Struct` | 无 | 无 | 无 | `[字段0, 字段1, ...]` |
| `Dictionary<K, V>` | 字典键数组（`K` 类型索引） | 无 | 无 | `[字典值数组 V]` |

### 5.2 一个容易踩坑的细节：`offset` 与 `nulls`

请特别留意 `ArrayData` 注释里的关键约束：

> `offset` 作用于 `buffers` 和 `child_data`，但**不作用于 `nulls`**。

为什么？因为 `nulls` 是 `Option<NullBuffer>`，而 `NullBuffer` 内部的 `BooleanBuffer` 自己就已经维护了精确的**位级偏移（bit offset）**和长度。当你对一个数组执行 `slice(5, 10)` 时，`ArrayData` 会把 `offset` 增加 5、把 `len` 设为 10，同时对 `nulls` 调用 `NullBuffer::slice(5, 10)`。这样一来，无论嵌套多少层切片，`nulls` 永远直接对应当前数组的 `[0..len)`，避免重复叠加偏移。

---

## 六、本章小结

1. **列式连续 + 缓存对齐**：`arrow-buffer` 按架构选择 64B 或 128B（`x86_64`）起始地址对齐，并将容量按 64B 向上取整，为硬件预取与 SIMD 铺平道路。
2. **零拷贝的秘密**：`Buffer` = `Arc<Bytes>` + 裸指针 `ptr` + `length`；存裸指针而非偏移量是为了帮 LLVM 顺利触发自动向量化，`Deallocation::Custom` 则让它可以无痛接管 FFI、mmap 和 `Vec` 内存。
3. **空值位图分离**：`NullBuffer` 用 1 bit/元素表示有效性（`1` 有效、`0` 空值），让空值传播退化为高速按位与运算。
4. **统一底层表示**：`ArrayData` 用 `buffers + child_data + nulls` 统一了所有 Arrow 类型的物理结构，是序列化（IPC）、跨语言交换（FFI）和校验的共同枢纽。

下一章我们将进入 `arrow-array`，看看 `arrow-rs` 如何在这些底层缓冲之上构建出强类型、高性能的数组家族，并重点解剖新一代字符串布局 **`StringView`（German Strings）** 和 **`DictionaryArray`**。


---

<a id="part-2"></a>

## 第 2 章：数组类型体系、`StringView` 与字典编码

第 1 章我们看到了最底层的 `Buffer` 和通用无类型容器 `ArrayData`。但在真正的查询引擎代码里，没人会直接拿着裸字节切片去写算子——我们需要既保留零拷贝与 SIMD 友好性，又具备 Rust 编译期强类型检查的数组抽象。

这就是 `arrow-array` crate 的使命。本章我们将系统梳理 Arrow 的数组家族：从顶层 `Array` trait 出发，依次拆解定长数值数组 `PrimitiveArray`、传统变长字符串 `GenericByteArray`、革命性的新一代字符串布局 `GenericByteViewArray`（即 DuckDB / Velox / DataFusion 广泛采用的 German Strings）、低基数压缩利器 `DictionaryArray`，以及嵌套类型 `StructArray`、`ListArray` 和二维表批次 `RecordBatch`。

---

## 一、强类型解耦设计：为什么现代 `arrow-rs` 不再在数组里存 `ArrayData`？

在早期的 `arrow-rs` 版本里，每个具体数组内部都包着一个 `ArrayData`，每次访问数值都要从 `Vec<Buffer>` 里按索引取 buffer 并做类型强转。现代 `arrow-rs` 完成了一次彻底的重构：**每个具体数组直接持有强类型、已校验的缓冲封装（`ScalarBuffer<T>`、`OffsetBuffer<O>`、`NullBuffer`）**，仅在需要跨 IPC 或 FFI 边界时，才通过 `to_data()` / `From<ArrayData>` 转换为 `ArrayData`。

所有具体数组都实现同一个顶层 trait —— `Array`。注意一个非常重要的细节：`Array` 被声明为 **`unsafe trait`**！原因是 `arrow-rs` 内部大量计算内核会根据 `Array::data_type()` 进行向下转型（downcast），并信任 `len()` 与底层缓冲长度一致，从而省去热路径上的重复边界检查。

源码见 `arrow-array/src/array/mod.rs:87-111`：

```rust
// arrow-array/src/array/mod.rs:87-111
/// 注意：Array 是 unsafe trait！
/// 实现者必须严格遵守 Arrow 内存规范，否则内部算子可能触发 panic 或未定义行为（UB）。
pub unsafe trait Array: std::fmt::Debug + Send + Sync {
    /// 转为 &dyn Any，配合 downcast_ref::<Int64Array>() 或 AsArray trait 做运行期类型分发
    fn as_any(&self) -> &dyn Any;
    // 其他核心方法还包括：to_arc()、to_data()、data_type()、len()、nulls()、slice() 等
}
```

在查询引擎（如 DataFusion）中，不同列的类型在编译期是未知的，因此列通常以动态分发句柄 `pub type ArrayRef = Arc<dyn Array>;` 的形式存放。

---

## 二、定长数值数组：`PrimitiveArray<T>`

`PrimitiveArray<T>` 是分析引擎中使用频率最高的数组类型，涵盖了整数（`i8`..`i64`、`u8`..`u64`）、浮点（`f16`/`f32`/`f64`）、日期时间戳（`Date32`/`TimestampNanosecond`）、以及定点数（`Decimal128`/`Decimal256`）。

它的内存结构极其简洁，只有三个字段（源码见 `arrow-array/src/array/primitive_array.rs:594-599`）：

```rust
// arrow-array/src/array/primitive_array.rs:594-599
pub struct PrimitiveArray<T: ArrowPrimitiveType> {
    /// 逻辑类型（例如 Timestamp(Nanosecond, Some("UTC")) 会把时区信息保存在这里）
    data_type: DataType,
    /// 强类型定长标量缓冲：底层是满足 T::Native 对齐要求的 Buffer，
    /// 可零成本 Deref 为 &[T::Native] 切片
    values: ScalarBuffer<T::Native>,
    /// 可选空值位图，None 表示无空值
    nulls: Option<NullBuffer>,
}
```

为什么既要有泛型 `T: ArrowPrimitiveType`，又要单独存一个 `data_type: DataType` 字段？因为某些逻辑类型共享同一种物理存储类型：比如 `TimestampNanosecondType` 底层存的都是 `i64`，但不同列可以带有不同的时区元数据（`"UTC"`、`"Asia/Shanghai"` 或 `None`）；`Decimal128Type` 底层都是 `i128`，但精度（precision）和小数位（scale）各不相同。通过 `data_type` 字段，`PrimitiveArray<T>` 用同一套零拷贝代码支持了所有逻辑变体。

---

## 三、传统变长字符串：`GenericByteArray<T>` 及其痛点

传统的变长字符串数组 `StringArray`（`i32` 偏移，最大 2GB）和 `LargeStringArray`（`i64` 偏移）都是 `GenericByteArray<T>` 的类型别名。

它的物理布局由两部分组成：

```text
逻辑数据: ["hello", NULL, "world"]

value_offsets (i32, 长度 = len + 1 = 4): [ 0, 5, 5, 10 ]
value_data    (连续 UTF-8 字节流):        [ 'h','e','l','l','o','w','o','r','l','d' ]
nulls         (有效性位图):               [ 1, 0, 1 ]
```

第 `i` 个字符串的字节范围就是 `value_data[offsets[i] .. offsets[i + 1]]`。源码见 `arrow-array/src/array/byte_array.rs:74-79`：

```rust
// arrow-array/src/array/byte_array.rs:74-79
pub struct GenericByteArray<T: ByteArrayType> {
    data_type: DataType,
    /// 单调递增的偏移量缓冲，长度恒为 len + 1；构造时已校验单调性与非负性
    value_offsets: OffsetBuffer<T::Offset>,
    /// 所有字符串首尾相接拼接成的平坦字节流
    value_data: Buffer,
    nulls: Option<NullBuffer>,
}
```

这种经典布局在顺序扫描时表现不错，但在现代分析引擎的几个高频场景下存在明显瓶颈：

1. **过滤（Filter）与排序（Sort）必须大量拷贝字符串字节**：因为 `value_offsets` 要求严格单调连续，对 `StringArray` 做过滤或重排后，必须把保留下来的字符串逐个拷贝到一块全新的 `value_data` 缓冲区中。
2. **短字符串比较缓存不友好**：每次比较两个字符串，都必须先读 `offsets[i]` 和 `offsets[i+1]`，再跳到远处的 `value_data` 内存地址去做随机访存，哪怕只是比较 `"US"` 和 `"EU"` 这样两个 2 字节的字符串。
3. **32 位偏移量 2GB 上限**：`StringArray` 的 `i32` 偏移量一旦单批次字符串总长超过 2GB 就会溢出。

---

## 四、新一代字符串布局：`GenericByteViewArray`（German Strings）

为了彻底解决上述痛点，Arrow 规范引入了源自德国 Umbra 数据库论文的 **German Strings** 布局（在 Velox、DuckDB、Polars、DataFusion 中均已全面普及），在 `arrow-rs` 中对应 `GenericByteViewArray<T>`（类型别名 `StringViewArray` / `BinaryViewArray`）。

它的核心思想极其优雅：**把每个字符串固定表示为一个 16 字节（`u128`）的定长视图（View）**，并根据字符串长度是否超过 **12 字节**（`MAX_INLINE_VIEW_LEN = 12`）分为两种编码：

```text
情形 A：短字符串（len <= 12 字节）—— 完全内联，零指针跳转！
+----------------+---------------------------------------------------+
| length (4 B)   |            inline bytes (12 B, 尾部补 0)           |
+----------------+---------------------------------------------------+
  byte 0..4        byte 4..16

情形 B：长字符串（len > 12 字节）—— 前缀内联 + 外部缓冲索引！
+----------------+----------------+-----------------+----------------+
| length (4 B)   |  prefix (4 B)  | buffer_idx (4B) |  offset (4 B)  |
+----------------+----------------+-----------------+----------------+
  byte 0..4        byte 4..8        byte 8..12        byte 12..16
                                         │                 │
                                         ▼                 ▼
                              指向 buffers[buffer_idx][offset .. offset+length]
```

这种设计带来了三大性能飞跃：

1. **短字符串零间接访存**：现实世界里绝大多数国家代码、状态码、短 ID、枚举名都在 12 字节以内，读取和比较完全在 `views` 连续数组内完成，彻底消灭二次访存。
2. **长字符串 4 字节前缀快速剪枝**：比较两个长字符串是否相等或谁大谁小时，先直接对比 16 字节视图里的 `length` 和前 4 字节 `prefix`！绝大多数不等的字符串在寄存器里一条指令就分出胜负，根本不用去主存加载完整的外部字符串。
3. **过滤与重排实现字符串体零拷贝**：因为 `views` 可以无序、不连续、甚至多个 view 指向同一段共享缓冲，做 `filter` 或 `take` 时，只需要重排定长的 16 字节 `views` 数组，底层的 `Arc<[Buffer]>` 直接增加引用计数共享，**一个字节的字符串内容都不用拷贝**！

看真实源码：`ByteView` 定义在 `arrow-data/src/byte_view.rs:14, 55-66`，数组定义与解码逻辑在 `arrow-array/src/array/byte_view_array.rs:152-158, 363-375`：

```rust
// arrow-data/src/byte_view.rs:14, 55-66
pub const MAX_INLINE_VIEW_LEN: u32 = 12;

#[derive(Debug, Copy, Clone, Default)]
#[repr(C)]
pub struct ByteView {
    /// 字符串总字节长度
    pub length: u32,
    /// 字符串前 4 个字节（小端序），用于快速前缀比较剪枝
    pub prefix: u32,
    /// 指向 data_buffers 的下标（支持多块缓冲，突破单块 2GB 限制）
    pub buffer_index: u32,
    /// 在目标 buffer 内的字节偏移量
    pub offset: u32,
}
```

```rust
// arrow-array/src/array/byte_view_array.rs:152-158
pub struct GenericByteViewArray<T: ByteViewType + ?Sized> {
    data_type: DataType,
    /// 每个元素固定 16 字节（u128），天然支持定长切片与 SIMD/memcpy 批量重排
    views: ScalarBuffer<u128>,
    /// 存放所有长度 > 12 字节字符串的外部数据块集合，Arc 切片实现廉价共享
    buffers: Arc<[Buffer]>,
    phantom: PhantomData<T>,
    nulls: Option<NullBuffer>,
}
```

```rust
// arrow-array/src/array/byte_view_array.rs:363-375
pub fn bytes_iter(&self) -> impl Iterator<Item = &[u8]> {
    self.views.iter().map(move |v| {
        let len = *v as u32; // 低 32 位就是长度
        if len <= MAX_INLINE_VIEW_LEN {
            // 短字符串：直接取 u128 自身地址偏移 +4 字节处的内联数据
            unsafe { Self::inline_value(v, len as usize) }
        } else {
            // 长字符串：按 buffer_index 和 offset 定位外部缓冲
            let view = ByteView::from(*v);
            let data = &self.buffers[view.buffer_index as usize];
            let offset = view.offset as usize;
            unsafe { data.get_unchecked(offset..offset + len as usize) }
        }
    })
}
```

> **工程权衡提示**：`StringViewArray` 并非没有代价。如果一个原始大数组里存了 100MB 字符串，过滤后只剩下 10 行，虽然过滤本身是零拷贝的，但这 10 行视图依然通过 `Arc<[Buffer]>` 拽着整整 100MB 外部缓冲无法释放。为此 `arrow-rs` 专门提供了 `gc()`（垃圾回收压缩）方法，在检测到缓冲浪费率过高时将活跃字符串紧凑拷贝到新缓冲。

| 特性 | `StringArray` (`GenericByteArray`) | `StringViewArray` (`GenericByteViewArray`) |
| :--- | :--- | :--- |
| 每行元数据开销 | 4 字节（`i32` 偏移） | 16 字节（`u128` 视图） |
| 短字符串（<= 12B）存储 | 存于独立 `value_data`（需二次访存） | 直接内联在 16B 视图中（零跳转） |
| 长字符串比较 | 必须跳转外部缓冲 | 先比 `length` + 4B `prefix` 快速剪枝 |
| `filter` / `take` 拷贝量 | 必须拷贝所有存活字符串字节 | 仅重排 16B 视图，字符串体零拷贝 |
| 单批次容量上限 | 2 GB（`i32` 上限） | 支持多块 `buffers`，几乎无上限 |

---

## 五、低基数压缩利器：`DictionaryArray<K>`

在日志、埋点、电商订单等真实业务表里，很多列（如 `country`、`http_method`、`service_name`、`status`）虽然有几百万行，但去重后的不同取值只有几十到几千个。

`DictionaryArray<K>` 通过“整数编码 + 字典表”把重复值压缩到极致：

```text
逻辑列: ["US", "US", NULL, "EU", "US", "AP"]

keys   (PrimitiveArray<Int8Type>):  [ 0, 0, NULL, 1, 0, 2 ]   <-- 每行仅 1 字节！
values (ArrayRef -> StringArray):   [ "US", "EU", "AP" ]      <-- 去重后的字典表
```

源码见 `arrow-array/src/array/dictionary_array.rs:230-244`：

```rust
// arrow-array/src/array/dictionary_array.rs:230-244
pub struct DictionaryArray<K: ArrowDictionaryKeyType> {
    data_type: DataType,
    /// 键数组：本质是一个整数 PrimitiveArray（如 i8/i16/i32/u8/u16 等），
    /// 它的空值位图直接表达整个 DictionaryArray 的逻辑空值
    keys: PrimitiveArray<K>,
    /// 字典值数组：可以是任意 Arrow 类型（最常见的是 StringArray 或 BinaryArray）
    values: ArrayRef,
    /// 标记字典值是否已按升序排列，便于某些比较算子做优化
    is_ordered: bool,
}
```

字典编码不仅省内存，还能带来巨大的**计算加速**：例如对一个 100 万行的 `DictionaryArray` 做 `WHERE country = 'US'`，不需要比较 100 万次字符串，只需要在只有 200 行的 `values` 字典里找到 `"US"` 的编号（比如 `0`），然后用 SIMD 扫描 100 万个 `i8` 整数键是否等于 `0` 即可！

---

## 六、嵌套类型与二维表批次：`StructArray`、`ListArray` 与 `RecordBatch`

### 6.1 `StructArray`：列式嵌套结构体

在行存世界里，结构体数组是 `[{a: 1, b: "x"}, {a: 2, b: "y"}]`；在 Arrow 里，`StructArray` 把结构体的每个字段拆成独立的子数组（SoA，Structure of Arrays），自己只额外维护一个结构体级别的 `nulls` 位图：

```rust
// arrow-array/src/array/struct_array.rs:63-69
#[derive(Clone)]
pub struct StructArray {
    len: usize,
    data_type: DataType,
    /// 结构体本身的空值位图（当第 i 行整个 struct 为 NULL 时，该位为 0）
    nulls: Option<NullBuffer>,
    /// 每个字段对应的子数组，所有子数组长度必须严格等于 self.len
    fields: Vec<ArrayRef>,
}
```

### 6.2 `GenericListArray<OffsetSize>`：变长列表

`ListArray`（`i32` 偏移）和 `LargeListArray`（`i64` 偏移）的设计与 `GenericByteArray` 如出一辙，只不过把扁平的 `value_data: Buffer` 换成了任意类型的子数组 `values: ArrayRef`——这意味着列表可以无限递归嵌套（比如 `List<Struct<List<Int64>>>`）：

```rust
// arrow-array/src/array/list_array.rs:158-163
pub struct GenericListArray<OffsetSize: OffsetSizeTrait> {
    data_type: DataType,
    nulls: Option<NullBuffer>,
    /// 展平后的所有子元素，存储在同一个连续子数组中
    values: ArrayRef,
    /// 第 i 个列表对应 values.slice(offsets[i], offsets[i+1] - offsets[i])
    value_offsets: OffsetBuffer<OffsetSize>,
}
```

### 6.3 `RecordBatch`：查询引擎流转的基本数据单元

把多列等长的 `ArrayRef` 和描述它们的 `SchemaRef` 打包在一起，就得到了整个 Arrow 生态最核心的数据交换单元 —— `RecordBatch`。在 DataFusion、Comet、Parquet 读取器中，算子之间每一次拉取/推送的都是一个 `RecordBatch`（通常包含 4096 到 8192 行，既能摊薄函数调用开销，又能让工作集舒适地留在 CPU L2/L3 缓存中）。

源码见 `arrow-array/src/record_batch.rs:204-213`：

```rust
// arrow-array/src/record_batch.rs:204-213
#[derive(Clone, Debug, PartialEq)]
pub struct RecordBatch {
    /// 表结构定义（列名、数据类型、是否可空、自定义元数据）
    schema: SchemaRef,
    /// 各列数组，顺序与 schema.fields 一一对应，且长度均等于 row_count
    columns: Vec<Arc<dyn Array>>,
    /// 单独记录行数，用于正确表达“0 列但有 N 行”的边界情况（例如 SELECT COUNT(*)）
    row_count: usize,
}
```

---

## 七、本章小结

1. **强类型直持缓冲**：现代 `arrow-rs` 数组直接持有 `ScalarBuffer` / `OffsetBuffer` / `NullBuffer`，避免每次访问经过 `ArrayData` 间接层。
2. **`StringViewArray` 是现代引擎的标配**：16 字节定长视图 + 12 字节短串内联 + 4 字节长串前缀 + 零拷贝重排，全面解决了传统 `StringArray` 的访存和拷贝瓶颈。
3. **字典与嵌套统一抽象**：`DictionaryArray`、`StructArray`、`ListArray` 都通过组合 `ArrayRef` 和 `OffsetBuffer`/`PrimitiveArray` 构建，最终汇入 `RecordBatch` 作为所有查询算子的标准数据批次。

下一章我们将深入计算层，看看 `arrow-arith`、`arrow-select` 和 `arrow-ord` 如何在这些列式数组上榨干现代 CPU 的 SIMD 与分支预测性能。


---

<a id="part-3"></a>

## 第 3 章：向量化计算内核、SIMD 与选择算子

拥有了紧凑对齐的列式数组之后，分析引擎的真正威力来自于在其上运行的**向量化计算内核（Vectorized Compute Kernels）**。在 `arrow-rs` 里，这些算子被拆分在 `arrow-arith`（算术与聚合）、`arrow-select`（过滤、采样与重排）、`arrow-ord`（排序与比较）、`arrow-cast`（类型转换）和 `arrow-row`（行编码排序键）几个独立的 crate 中。

在现代 CPU 上，写一个“正确”的算子很容易，但写一个“快 10 倍”的算子，核心只围绕三件事：**消灭热循环里的条件分支、把连续数据喂给 LLVM 自动向量化（SIMD）、以及根据数据分布自适应切换算法**。本章我们直接走进 `arrow-arith`、`arrow-select` 和 `arrow-ord` 的核心源码，逐一拆解这些工程绝技。

---

## 一、无分支算术与空值分离：`arrow-arith` 如何触发 LLVM 自动向量化？

新手在写两列相加 `a + b` 时，最直观的写法是逐行判断空值：

```rust
// 反面教材：循环内混入空值分支，彻底破坏 SIMD 自动向量化
for i in 0..len {
    if a.is_valid(i) && b.is_valid(i) {
        out.push(Some(a.value(i) + b.value(i)));
    } else {
        out.push(None);
    }
}
```

这段代码在 CPU 上会有两个致命问题：

1. **分支预测失败（Branch Misprediction）**：当空值随机分布时，每次预测失败会清空 CPU 流水线，白白浪费 15~20 个时钟周期。
2. **LLVM 放弃 SIMD 向量化**：因为循环体里有条件分支和动态写入，编译器无法将其编译为 AVX2 / NEON 向量指令，只能退化成标量逐元素执行。

`arrow-arith` 的解法干脆利落：**把“空值计算”和“数值计算”彻底拆成两个独立阶段**。

- **阶段 1（空值传播）**：调用 `NullBuffer::union` 对两个位图做一次按位与（Bitwise AND），瞬间得到结果的空值位图。
- **阶段 2（无分支纯数值计算）**：直接对底层连续切片 `a.values()` 和 `b.values()` 做无条件遍历——**哪怕某个位置是 NULL，也照算不误**！因为算术指令的吞吐远高于分支判断，结果里对应 NULL 槽位的脏值会被 `NullBuffer` 屏蔽，对外完全不可见。

打开 `arrow-arith/src/arity.rs:91-122`，这就是 `binary` 内核的真实代码：

```rust
// arrow-arith/src/arity.rs:91-122
pub fn binary<A, B, F, O>(
    a: &PrimitiveArray<A>,
    b: &PrimitiveArray<B>,
    op: F,
) -> Result<PrimitiveArray<O>, ArrowError>
where
    A: ArrowPrimitiveType,
    B: ArrowPrimitiveType,
    O: ArrowPrimitiveType,
    F: Fn(A::Native, B::Native) -> O::Native,
{
    if a.len() != b.len() {
        return Err(ArrowError::ComputeError(
            "Cannot perform binary operation on arrays of different length".to_string(),
        ));
    }

    if a.is_empty() {
        return Ok(PrimitiveArray::from(ArrayData::new_empty(&O::DATA_TYPE)));
    }

    // 阶段 1：用位图按位与（&）一次性完成所有行的空值传播
    let nulls = NullBuffer::union(a.logical_nulls().as_ref(), b.logical_nulls().as_ref());

    // 阶段 2：在连续切片上无分支执行 op(*l, *r)
    // 因为没有 if 判断、且底层切片连续，LLVM 可以直接将其自动向量化为 SIMD 指令
    let values = a
        .values()
        .into_iter()
        .zip(b.values())
        .map(|(l, r)| op(*l, *r));

    // TrustedLen 迭代器触发 Vec::collect 一次性精确分配，随后零拷贝转为 ScalarBuffer
    let buffer: Vec<_> = values.collect();
    Ok(PrimitiveArray::new(buffer.into(), nulls))
}
```

此外，如果你要执行除法或取模这类可能失败的操作（比如 NULL 槽位里恰好存着 0，无条件除会触发除零异常），`arrow-arith` 提供了 `try_binary` 系列接口，仅对有效槽位执行可失败闭包。而对于链式表达式（如 `(a + b) * c`），`binary_mut` 会在检测到左操作数 `Buffer` 引用计数为 1（独占所有权）时直接**原地覆写内存**，省去中间结果的堆分配。

---

## 二、自适应过滤引擎：`arrow-select::filter`

`WHERE` 子句在向量化引擎里对应 `filter(values, predicate)`：给定一个数组和一个布尔掩码 `BooleanArray`，只保留掩码为 `true` 的行。

如果只是傻傻地逐行 `if predicate.value(i) { out.push(values[i]) }`，性能会惨不忍睹。`arrow-select/src/filter.rs` 做出了三层极其精妙的优化：

1. **空值归一化（`prep_null_mask_filter`）**：SQL 里 `WHERE NULL` 等同于 `false`。`filter` 先把 `predicate` 的布尔位图与它的空值位图做一次按位与，得到无空值的纯掩码。
2. **基于选择率（Selectivity）的自适应迭代策略**：统计掩码中 `true` 的比例，动态决定执行路径：
   - 全为 `false`（选择率 0%）-> `IterationStrategy::None`，直接返回空数组。
   - 全为 `true`（选择率 100%）-> `IterationStrategy::All`，直接 O(1) 零拷贝克隆原数组！
   - 高选择率（超过阈值 `FILTER_SLICES_SELECTIVITY_THRESHOLD`）-> `SlicesIterator`，把连续为 `true` 的区段合并成 `(start, end)` 区间，用大块 `memcpy`（`extend_from_slice`）成片拷贝！
   - 低选择率 -> `IndexIterator`，利用 CPU 的 `tzcnt`（尾随零计数）指令直接跳到下一个 `1` bit 的下标，跳过大段全 0 字节，避免逐位检查。
3. **多列批处理预计算（`FilterBuilder::optimize`）**：过滤一张有 20 列的 `RecordBatch` 时，如果不缓存索引，每列都要重新扫描一遍位图。`FilterBuilder::optimize()` 会把位图预先物化为 `Vec<(usize, usize)>` 或 `Vec<usize>`，让 20 列共享同一份过滤计划。

源码见 `arrow-select/src/filter.rs:156-160` 和 `365-402`：

```rust
// arrow-select/src/filter.rs:156-160
/// 将 BooleanArray 中的 NULL 统一转为 false，本质是一次位图按位与
pub fn prep_null_mask_filter(filter: &BooleanArray) -> BooleanArray {
    let nulls = filter.nulls().unwrap();
    let mask = filter.values() & nulls.inner();
    BooleanArray::new(mask, None)
}
```

```rust
// arrow-select/src/filter.rs:365-401
enum IterationStrategy {
    SlicesIterator,          // 惰性区间迭代器（高选择率，大块 memcpy）
    IndexIterator,           // 惰性下标迭代器（低选择率，tzcnt 位跳跃）
    Indices(Vec<usize>),     // 预计算下标列表（多列复用）
    Slices(Vec<(usize, usize)>), // 预计算区间列表（多列复用）
    All,                     // 全选：O(1) 零拷贝快速路径
    None,                    // 全不选：返回空数组
}

impl IterationStrategy {
    fn default_strategy(filter_length: usize, filter_count: usize) -> Self {
        if filter_length == 0 || filter_count == 0 {
            return IterationStrategy::None;
        }
        if filter_count == filter_length {
            return IterationStrategy::All;
        }
        // 根据选择率启发式选择“按连续区间拷贝”还是“按稀疏下标收集”
        let selectivity_frac = filter_count as f64 / filter_length as f64;
        if selectivity_frac > FILTER_SLICES_SELECTIVITY_THRESHOLD {
            return IterationStrategy::SlicesIterator;
        }
        IterationStrategy::IndexIterator
    }
}
```

---

## 三、随机索引采样与交错重排：`take` 与 `interleave`

### 3.1 `take`：单数组按索引重排（Sort / Hash Join 的核心原语）

排序（`ORDER BY`）和哈希连接（`HASH JOIN`）往往不会直接搬运整张宽表，而是先算出目标行号数组 `indices: UInt32Array`，最后对每一列调用 `take(column, &indices)` 生成结果。

阅读 `arrow-select/src/take.rs` 时，有两处细节非常值得拍案叫绝：

**第一处：可向量化的无分支越界检查（`check_bounds`）**。
如果用 `indices.iter().all(|&i| i >= 0 && i < len)`，短路逻辑 `&&` 和早退循环会阻止 LLVM 向量化。`arrow-rs` 故意使用**按位与 `&`** 配合 `fold` 扫完整个数组——因为正常情况下 99.99% 的输入都在界内，用无分支 SIMD 扫一遍比带分支早退快得多；只有发现越界时才进入慢路径定位具体错误行（源码见 `arrow-select/src/take.rs:181-206`）：

```rust
// arrow-select/src/take.rs:197-206
// 巧妙的工程技巧：用按位与 `&` 代替短路 `&&`，让 LLVM 自动向量化越界检查！
let in_bounds = indices.values().iter().fold(true, |in_bounds, &i| {
    in_bounds & (i >= T::Native::ZERO) & (i < len)
});
if in_bounds {
    Ok(())
} else if indices.null_count() > 0 {
    // 慢路径：仅当发现疑似越界且存在 NULL 索引时，才逐个排查非空槽位
    indices.iter().flatten().try_for_each(|index| { ... })
```

**第二处：编译期常量泛型消除热路径边界检查（`take_native`）**。
通过 `const VALIDATE_INDICES: bool`，当调用方已经做过统一边界校验（或调用 `take_arrays_unchecked`）时，编译器会为 `VALIDATE_INDICES = false` 生成完全无边界检查的 `get_unchecked` 机器码（源码见 `arrow-select/src/take.rs:594-631`）：

```rust
// arrow-select/src/take.rs:593-630（节选无空值分支）
#[inline(never)] // 防止过度内联导致指令缓存膨胀，保持热循环紧凑
fn take_native<T: ArrowNativeType, I: ArrowPrimitiveType, const VALIDATE_INDICES: bool>(
    values: &[T],
    indices: &PrimitiveArray<I>,
) -> ScalarBuffer<T> {
    match indices.nulls().filter(|n| n.null_count() > 0) {
        Some(n) => { /* 处理含 NULL 索引的分支 */ }
        None => {
            if VALIDATE_INDICES {
                indices.values().iter().map(|index| values[index.as_usize()]).collect()
            } else {
                indices
                    .values()
                    .iter()
                    .map(|index| unsafe { *values.get_unchecked(index.as_usize()) })
                    .collect()
            }
        }
    }
}
```

### 3.2 `interleave`：多批次交错抽取（多路归并的利器）

`take` 只能从一个数组里按行号取数；但在分布式排序的 **K 路归并（SortPreservingMerge）** 或 **多批次 Hash Join 输出** 中，我们需要同时从 N 个 `RecordBatch` 中交错挑选行，例如“从第 0 个批次取第 5 行，再从第 2 个批次取第 1 行……”。

`arrow-select::interleave(values: &[&dyn Array], indices: &[(usize, usize)])` 就是为此而生。它在循环开始前一次性把所有输入数组向下转型并提取出 `(validity_bytes, bit_offset)` 切片表，避免在热循环中反复解引用 trait object（源码见 `arrow-select/src/interleave.rs:148-161`）：

```rust
// arrow-select/src/interleave.rs:152-161
fn interleave_nulls(values: &[&dyn Array], indices: &[(usize, usize)]) -> NullBuffer {
    // 预先提取每个输入数组的位图切片和位偏移，热循环中只需 O(1) 数组查表 + 单次位读取
    let validity: Vec<Option<(&[u8], usize)>> = values
        .iter()
        .map(|a| a.nulls().map(|n| (n.validity(), n.offset())))
        .collect();
    let nulls = BooleanBuffer::collect_bool(indices.len(), |i| {
        let (a, b) = indices[i];
        match validity[a] {
            Some((bytes, offset)) => bit_util::get_bit(bytes, offset + b),
            None => true,
        }
    });
    NullBuffer::new(nulls)
}
```

---

## 四、多列排序与 Top-K 优化：`arrow-ord::sort` 与 `arrow-row`

排序是分析查询里最耗 CPU 的算子之一。`arrow-ord/src/sort.rs` 围绕“减少比较开销”和“避免无效全排”做了四层精心设计：

1. **空值前置分区（`partition_validity`）**：单列排序时，先利用 `BooleanBuffer::set_indices_u32()` 把所有有效行下标和空值行下标一分为二（源码见 `arrow-ord/src/sort.rs:180-220`）。这样后续排序阶段**只对非空下标排序，比较器里完全不需要检查 `is_null`**，最后直接根据 `nulls_first` 选项把空值下标拼在头部或尾部！
2. **小 Top-K 堆排序特化**：在 `lexsort_to_indices` 中，如果带了 `LIMIT` 且 `limit <= row_count / 10`，算法不走全量排序，而是切换到小顶堆/大顶堆路径 `lexsort_topk_fixed`，把复杂度从 O(N log N) 降为 O(N log K)。
3. **小列数常量泛型展开**：现实中 90% 的 `ORDER BY` 只有 2~5 个排序键。`lexsort_to_indices` 用 `match columns.len()` 为 2、3、4、5 列分别特化了 `sort_fixed_column::<2..5>`，让编译器把多列循环完全展开（loop unrolling），大幅减少动态循环和分支开销。
4. **极致多列排序推荐 `arrow-row`**：在多列无 `LIMIT` 的大规模排序中，逐行多列比较会产生严重的跨列缓存抖动（Cache Thrashing）。`arrow-ord` 源码注释明确提示（`arrow-ord/src/sort.rs:960-961`）：此时应使用 `arrow-row` crate 的 `RowConverter`，先把多个排序列编码成**按字节字典序等价的紧凑二进制行**，之后只需一次连续的 `memcmp` 就能完成多列比较，通常可带来数倍加速！

源码见 `arrow-ord/src/sort.rs:962-1028`：

```rust
// arrow-ord/src/sort.rs:962-1028（节选核心调度逻辑）
pub fn lexsort_to_indices(
    columns: &[SortColumn],
    limit: Option<usize>,
) -> Result<UInt32Array, ArrowError> {
    // 1. 单列快速路径：直接复用 partition_validity + 单列排序
    if columns.len() == 1 && can_sort_to_indices(columns[0].values.data_type()) {
        let column = &columns[0];
        return sort_to_indices(&column.values, column.options, limit);
    }
    ...
    // 2. 当 limit 远小于总行数（<= 10%）时，走 Top-K 堆排路径，避免分配与全排
    let value_indices = match limit {
        Some(limit) if limit <= row_count / 10 => match columns.len() {
            2 => lexsort_topk_fixed::<2>(columns, row_count, len)?,
            3 => lexsort_topk_fixed::<3>(columns, row_count, len)?,
            4 => lexsort_topk_fixed::<4>(columns, row_count, len)?,
            5 => lexsort_topk_fixed::<5>(columns, row_count, len)?,
            _ => {
                let lexicographical_comparator = LexicographicalComparator::try_new(columns)?;
                lexsort_topk(row_count, len, |a, b| lexicographical_comparator.compare(a, b))
            }
        },
        _ => {
            let mut value_indices = (0..row_count).collect::<Vec<usize>>();
            // 3. 对 2~5 列进行常量泛型特化，帮助 LLVM 展开循环并内联比较器
            match columns.len() {
                2 => sort_fixed_column::<2>(columns, &mut value_indices, len)?,
                3 => sort_fixed_column::<3>(columns, &mut value_indices, len)?,
                4 => sort_fixed_column::<4>(columns, &mut value_indices, len)?,
                5 => sort_fixed_column::<5>(columns, &mut value_indices, len)?,
                _ => {
                    let lexicographical_comparator = LexicographicalComparator::try_new(columns)?;
                    sort_unstable_by(&mut value_indices, len, |a, b| {
                        lexicographical_comparator.compare(*a, *b)
                    });
                }
            }
            value_indices.truncate(len);
            value_indices
        }
    };
    ...
}
```

---

## 五、本章核心算子优化策略速查表

| 算子 / 模块 | 核心瓶颈 | `arrow-rs` 采用的优化手段 |
| :--- | :--- | :--- |
| `arrow-arith::binary` | 循环内判空破坏 SIMD | 空值位图按位与独立计算 + 数值切片无分支执行，触发 LLVM 自动向量化 |
| `arrow-select::filter` | 逐行拷贝与分支预测失败 | 按选择率动态切换 `All`/`None`/`SlicesIterator`(memcpy)/`IndexIterator`(tzcnt) |
| `arrow-select::take` | 越界检查与随机访存 | 按位与 `&` 向量化越界检查 + `const VALIDATE_INDICES` 编译期消除检查 |
| `arrow-select::interleave` | 多数组 trait 查表开销 | 预提取 downcast 数组和位图切片表，热循环零动态分发 |
| `arrow-ord::lexsort` | 多列比较缓存抖动与全排 | `partition_validity` 空值分离、小 Top-K 堆排、2~5 列常量泛型展开、`arrow-row` 字节编码 |

下一章我们把目光转向边界之外：当 Arrow 数据需要跨越进程（IPC）、跨越网络（Flight RPC）甚至跨越语言边界（C Data Interface / Spark Comet & Auron 的 JNI 桥）时，`arrow-rs` 是如何守住“零拷贝”这条生命线的？


---

<a id="part-4"></a>

## 第 4 章：零拷贝 IPC、Arrow Flight 与 C Data Interface

前面三章我们一直在单个 Rust 进程内部打转。但 Apache Arrow 真正改变大数据生态的核心能力，在于它不仅定义了“内存里怎么存”，还定义了三种不同粒度的**跨边界零拷贝数据交换协议**：

1. **Arrow IPC（进程间 / 磁盘流式与文件格式）**：同一台机器的进程间管道、共享内存或 Feather 文件，用 FlatBuffers 元数据 + 对齐的原始字节体实现零反序列化读取。
2. **Arrow C Data Interface（同进程跨语言 ABI 桥）**：通过两个极其简单的 C 结构体 `FFI_ArrowArray` 和 `FFI_ArrowSchema`，让 Rust、Java（JVM）、Python（PyArrow）、C++（Velox/DuckDB）在同一进程内以**零字节拷贝**直接传递列数据——这正是 **Apache Spark Comet** 与 **Apache Auron** 跨越 JNI 边界的秘密武器！
3. **Arrow Flight（跨机器高吞吐 RPC 协议）**：基于 gRPC / HTTP/2，把 IPC 消息头和数据体直接塞进 `FlightData` 流中，取代传统逐行序列化的 JDBC/ODBC。

本章我们逐一拆解这三大协议的原理与 `arrow-rs` 核心实现。

---

## 一、Arrow IPC：流式格式、文件格式与零拷贝切片

传统的序列化协议（如 JSON、Protobuf、Java Serialization）在发送端要把对象树逐字段编码成字节流，在接收端再逐字段解码并重新 `malloc` 出对象树。而 Arrow IPC 的思想完全相反：**内存里的 `Buffer` 长什么样，线上/文件里就原样写什么样，接收端只需按偏移量切出 `Buffer` 视图即可**！

### 1.1 封装消息（Encapsulated Message）的物理结构

无论是流式格式（`StreamWriter` / `StreamReader`，适合网络管道和标准输出）还是随机访问文件格式（`FileWriter` / `FileReader`，即 Feather V2，在头尾加上 `ARROW1` 魔数和 Footer 索引表），最小传输单元都是一条 **Encapsulated Message**：

```text
+--------------------+------------------------+------------------+----------------------------+
| Continuation (4B)  | Metadata Size (4B)     | FlatBuffers 元数据| 8B/64B 对齐填充 + Raw Body  |
| 0xFFFFFFFF         | 小端 i32               | Schema / Batch   | 所有 Buffer 原样紧密排列     |
+--------------------+------------------------+------------------+----------------------------+
```

- **Metadata（FlatBuffers）**：描述这个批次包含哪些 `FieldNode`（每列的 `length` 和 `null_count`）以及每个物理缓冲在 Body 中的 `(offset, length)`。FlatBuffers 本身就支持零拷贝随机读取，无需解析整个元数据树。
- **Raw Body**：直接把 `RecordBatch` 里各列的底层 `Buffer` 字节按 8 字节或 64 字节对齐顺序写出（可选开启 LZ4 / Zstd 压缩）。

源码见 `arrow-ipc/src/writer.rs:95-124`：

```rust
// arrow-ipc/src/writer.rs:95-124
/// 收集 FlatBuffers 元数据节点与缓冲偏移表
#[derive(Default)]
struct IpcMetadataBuilder {
    nodes: Vec<crate::FieldNode>,
    buffers: Vec<crate::Buffer>,
    variadic_buffer_counts: Vec<i64>, // 专用于 Utf8View/BinaryView 变长外部缓冲计数
}

/// IPC 消息体写入目标：支持直接写 Vec<u8>，或收集为分段引用以支持延迟零拷贝发送
enum IpcBodySink<'a> {
    Write(&'a mut Vec<u8>),
    Collect(&'a mut Vec<EncodedBuffer>),
}
```

### 1.2 读取端如何实现零拷贝？

在 `arrow-ipc/src/reader.rs` 中，当读取器把整块 Body 读入一个 `Buffer`（或者通过 `mmap` 映射为 `Buffer`）后，解析整个 `RecordBatch` 的过程只是递归遍历 Schema 字段，按顺序调用 `next_buffer()`：

- 如果未启用压缩，`read_buffer` 直接对整块 `self.data` 调用 **`Buffer::slice_with_length(offset, length)`**！
- 如第 1 章所述，这是一个严格的 **O(1) 零拷贝切片操作**——仅递增 `Arc<Bytes>` 引用计数并移动裸指针，整张表的列数组瞬间就构造完毕。

源码见 `arrow-ipc/src/reader.rs:84-101, 635-645`：

```rust
// arrow-ipc/src/reader.rs:94-101（以 Utf8View/BinaryView 为例）
BinaryView | Utf8View => {
    let count = self.next_variadic_buffer_count(variadic_counts, data_type)?;
    // 依次切出 views 缓冲 + 所有外部数据缓冲（无压缩时全部 O(1) 零拷贝切片）
    let buffers = (0..count)
        .map(|_| self.next_buffer())
        .collect::<Result<Vec<_>, _>>()?;
    let field_node = self.next_node(field)?;
    self.create_primitive_array(field_node, data_type, &buffers)
}
```

---

## 二、Arrow C Data Interface：Spark Comet 与 Auron 跨 JNI 零拷贝的桥梁

如果两个引擎运行在**同一个操作系统进程内**——例如：
- **Apache Spark（JVM）** 调用 **Comet / Auron（Rust DataFusion）** 执行原生算子；
- **Python（PyArrow / Polars）** 调用 **Rust 扩展库**；
- **DuckDB（C++）** 与 **Rust** 交换查询结果；

此时哪怕走内存中的 Arrow IPC 都要拷贝或封装一次 FlatBuffers，依然不够极致。Arrow 社区为此设计了 **C Data Interface**——一套不依赖任何运行时库、不需要任何头文件编译期耦合、仅由**两个 C ABI 结构体**构成的零拷贝协议：

1. **`FFI_ArrowSchema`**（定义在 `arrow-schema/src/ffi.rs:61-85`）：用简洁的 C 字符串格式码（如 `"l"` 代表 `Int64`，`"u"` 代表 `Utf8`，`"vu"` 代表 `Utf8View`）递归描述列类型。
2. **`FFI_ArrowArray`**（定义在 `arrow-data/src/ffi.rs:24-54`）：携带 `length`、`null_count`、`offset`、裸指针数组 `buffers: *mut *const c_void`、子数组指针 `children`，以及最关键的**生命周期释放回调 `release`** 和不透明私有状态 **`private_data`**。

### 2.1 核心结构体源码剖析

打开 `arrow-data/src/ffi.rs:24-63`：

```rust
// arrow-data/src/ffi.rs:24-63
#[repr(C)] // 严格保证内存布局与 C 语言 ArrowArray 结构体逐字节一致
#[derive(Debug)]
pub struct FFI_ArrowArray {
    length: i64,
    null_count: i64,
    offset: i64,
    n_buffers: i64,
    n_children: i64,
    /// 指向物理缓冲首地址的 C 指针数组（第 0 个槽位通常为有效性位图）
    buffers: *mut *const c_void,
    children: *mut *mut FFI_ArrowArray,
    dictionary: *mut FFI_ArrowArray,
    /// 生产者提供的释放回调函数；消费方用完后必须调用它来归还内存
    release: Option<unsafe extern "C" fn(arg1: *mut FFI_ArrowArray)>,
    /// 生产者的私有上下文指针（例如 Rust 侧的 Box<ArrayPrivateData>）
    private_data: *mut c_void,
}

impl Drop for FFI_ArrowArray {
    fn drop(&mut self) {
        // 当 Rust 持有的 FFI_ArrowArray 被销毁时，自动回调生产者的 release 函数
        match self.release {
            None => (),
            Some(release) => unsafe { release(self) },
        }
    }
}
```

### 2.2 导出与导入的完整生命周期闭环（Comet / Auron 实战路径）

以 **Spark Comet / Auron** 为例，当 JVM 侧的 Spark 把一个列式批次交给 Rust 原生引擎处理（或者 Rust 把计算完的 `RecordBatch` 交回 JVM）时，底层发生的步骤非常清晰：

```text
   JVM (Spark / Arrow Java)                       Rust (Comet / Auron / arrow-rs)
   ========================                       ===============================
1. 在堆外内存分配空 ArrowArray & ArrowSchema 结构体
2. 把结构体内存地址（两个 jlong）通过 JNI 传给 Rust --->  3. Rust 调用 FFI_ArrowArray::new(&data)
                                                          把所有 Buffer 的 Arc 克隆进 Box<ArrayPrivateData>
                                                          挂在 private_data 上，安装 release_array 回调
                                                      4. 将结构体写入 JVM 传入的地址（仅拷贝几十字节元数据）
5. Java 侧直接读取 buffers 裸指针，零拷贝访问数据  <---
6. Spark 消费完毕，Java 调用 release 回调          --->  7. 触发 Rust extern "C" fn release_array
                                                          Box::from_raw 恢复 ArrayPrivateData 并 Drop
                                                          底层 Buffer 的 Arc 引用计数减 1，安全释放！
```

看 `arrow-data/src/ffi.rs:69-85` 与 `110-116`，Rust 导出端正是通过 `ArrayPrivateData` 把所有 `Buffer` 的 `Arc` 引用计数死死“钉”在堆上，直到外部语言调用 `release_array` 才会松手：

```rust
// arrow-data/src/ffi.rs:69-85, 110-116
struct ArrayPrivateData {
    #[expect(dead_code)]
    buffers: Vec<Option<Buffer>>,        // 钉住底层 Buffer 的 Arc 引用，防止提前释放
    buffers_ptr: Box<[*const c_void]>,   // 钉住指针数组本身
    children: Box<[*mut FFI_ArrowArray]>,
    dictionary: *mut FFI_ArrowArray,
}

unsafe extern "C" fn release_array(array: *mut FFI_ArrowArray) {
    if array.is_null() {
        return;
    }
    let array = unsafe { &mut *array };

    // 夺回 private_data 所有权，离开作用域时自动 Drop，释放所有 Buffer 引用
    let private = unsafe { Box::from_raw(array.private_data.cast::<ArrayPrivateData>()) };
    for child in &private.children {
        let _ = unsafe { Box::from_raw(*child) };
    }
    if !private.dictionary.is_null() {
        let _ = unsafe { Box::from_raw(private.dictionary) };
    }

    // 按 C Data Interface 规范：释放后必须将 release 置为 NULL，防止重复释放
    array.release = None;
}
```

反过来，当 Rust **导入**外部语言（如 Java / Python / C++）导出的 `FFI_ArrowArray` 时（见 `arrow-array/src/ffi.rs`），`arrow-rs` 会把外部 `FFI_ArrowArray` 包装进一个 `Arc<FFI_ArrowArray>` 作为 `Allocation` 所有者，通过 `Buffer::from_custom_allocation(ptr, len, owner)` 零拷贝封装为原生 Rust `Buffer`！当所有衍生切片和数组在 Rust 中全部销毁后，`Arc<FFI_ArrowArray>` 引用计数归零，自动触发 `FFI_ArrowArray::drop`，进而回调外部语言的 `release` 函数（例如释放 JVM 堆外 Netty `ArrowBuf` 或 Python 对象）。

---

## 三、Arrow Flight：基于 gRPC 的高吞吐列式 RPC

当数据需要**跨网络节点**传输（例如分布式查询引擎的 Shuffle、客户端从 GreptimeDB / InfluxDB / Dremio 拉取千万行结果集）时，传统的 JDBC / ODBC 协议存在两大硬伤：

1. **逐行序列化开销巨大**：必须把列式结果拆成行、转成协议包，客户端再重新组装。
2. **单连接串行瓶颈**：无法并行从多个存储节点同时拉取分片。

**Arrow Flight**（`arrow-flight` crate）建立在 gRPC（`tonic` + `prost`）之上，直接把 Arrow IPC 消息作为数据负载，并设计了“控制面与数据面分离”的并行拉取流程：

```text
客户端 (FlightClient)                     协调节点 / 元数据服务                  数据节点 1..N
       │                                          │                                │
       │--- 1. GetFlightInfo(FlightDescriptor) -->|                                │
       |<-- 2. FlightInfo { Endpoints + Tickets }-|                                │
       │                                          │                                │
       │=================== 3. 并行 DoGet(Ticket) 直连多个数据节点 =================>|
       |<================== 4. 流式返回 Stream<FlightData> (零拷贝 IPC 帧) =========|
```

打开 `arrow-flight/src/arrow.flight.protocol.rs:401-422`，可以看到 `FlightData` 消息的设计极具巧思：

```rust
// arrow-flight/src/arrow.flight.protocol.rs:401-422
pub struct FlightData {
    /// 仅在 DoPut 流启动时用于标识目标数据集
    #[prost(message, optional, tag = "1")]
    pub flight_descriptor: ::core::option::Option<FlightDescriptor>,
    /// 对应 Arrow IPC 规范中的 FlatBuffers Message 头
    #[prost(bytes = "bytes", tag = "2")]
    pub data_header: ::prost::bytes::Bytes,
    /// 应用自定义元数据
    #[prost(bytes = "bytes", tag = "3")]
    pub app_metadata: ::prost::bytes::Bytes,
    /// 实际的 Arrow 原始缓冲字节体！
    /// 注意 tag = 1000 故意放在最后，配合 prost::bytes::Bytes 零拷贝切片，
    /// 避免在 gRPC 编解码层发生多余的内存拷贝
    #[prost(bytes = "bytes", tag = "1000")]
    pub data_body: ::prost::bytes::Bytes,
}
```

因为 `prost` 的 `bytes = "bytes"` 字段直接使用 `bytes::Bytes`，而第 1 章我们提到过 `arrow_buffer::Buffer` 可以与 `bytes::Bytes` **双向零拷贝互转**，所以从网络套接字读进 `FlightData.data_body` 的原始字节，几乎可以一路零拷贝直接变成查询引擎里的 `RecordBatch`！在 `arrow-flight` 中，高层的 `FlightDataEncoderBuilder` 和 `FlightRecordBatchStream` 已经把这套异步流式编解码封装完毕，开箱即用。

---

## 四、三种数据交换协议对比

| 协议 / 机制 | 适用边界 | 底层载体 | 零拷贝程度 | 典型应用场景 |
| :--- | :--- | :--- | :--- | :--- |
| **Arrow IPC** | 进程间 / 本地磁盘文件 | FlatBuffers + 对齐 Raw Body | 读取端 `mmap` / 切片零拷贝 | Feather 文件、多进程管道、本地 Spill 落盘 |
| **C Data Interface** | 同进程跨语言（Rust/Java/Python/C++） | `FFI_ArrowArray` + `FFI_ArrowSchema` | 100% 绝对零拷贝（仅传结构体指针） | Spark Comet/Auron 跨 JNI、PyArrow 互操作 |
| **Arrow Flight** | 跨网络节点分布式传输 | gRPC (HTTP/2) + `FlightData` (IPC) | 网络栈收到 `Bytes` 后零反序列化 | 分布式引擎 Shuffle、Flight SQL 客户端拉数 |

下一章我们将进入磁盘持久化世界，深度解剖 `arrow-rs` 仓库中另一颗明珠——**`parquet` crate**，看它如何通过列式编码、谓词下推与 `RowSelection` 延迟物化，把对象存储上的 Parquet 文件以惊人的吞吐直接喂给 Arrow 内存引擎。


---

<a id="part-5"></a>

## 第 5 章：Parquet 读写引擎、列式编码与延迟物化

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


---

<a id="part-6"></a>

## 第 6 章：内存安全边界、FFI 生命周期与系统工程启示

写一个纯安全（100% Safe Rust）的列式引擎并不难，但性能往往会打折扣；写一个到处都是裸指针的 C++ 引擎也能跑得很快，但稍有不慎就会引发越界读、悬空指针（Use-After-Free）和跨语言内存泄漏。

`arrow-rs` 最值得系统工程师反复研读的，正是它在**极致零拷贝性能**与**Rust 内存安全不变量（Soundness Invariants）**之间划出的那条清晰边界：把 `unsafe` 牢牢关在极少数底层原语里，并用类型系统、分层校验和编译期测试开关为上层算子筑起防线。

本章我们拆解 `arrow-rs` 最核心的五大安全设计模式，并提炼出可直接复用到自己项目中的工程经验。

---

## 一、用 Sealed Trait 守住字节强转的底线：`ArrowNativeType` 与 `typed_data`

在零拷贝列式引擎里，把一块 `&[u8]` 字节缓冲直接视图化为 `&[i64]` 或 `&[f64]` 是最基础的操作。但在 Rust 中，把任意字节重新解释为某个类型 `T` 有两条绝对不能触碰的红线：

1. **对齐要求（Alignment）**：`&[i64]` 的起始地址必须是 8 字节对齐的，否则立即构成未定义行为（UB）。
2. **位模式合法性（Bit Validity）**：`T` 必须允许**任意字节组合**都是合法值。比如 Rust 的 `bool` 只允许 `0` 或 `1`，把字节 `2` 强转成 `bool` 会直接触发 UB；包含指针、引用或 `NonZeroU32` 的类型同理。

`arrow-buffer` 通过两道防线彻底封死了这类风险：

- **第一道防线：密封 Trait（Sealed Trait）**。`ArrowNativeType` 继承了一个模块私有 trait `private::Sealed`（源码见 `arrow-buffer/src/native.rs:8-42`），外部 crate 无法为自定义类型实现 `ArrowNativeType`，从而把 `bool` 和一切含非法位模式的类型挡在门外。
- **第二道防线：运行期对齐与整除断言**。`Buffer::typed_data` 在返回 `&[T]` 前调用 `align_to::<T>()` 并断言首尾余量均为空（源码见 `arrow-buffer/src/buffer/immutable.rs:328-335`）。

```rust
// arrow-buffer/src/native.rs:8-42（节选）
mod private {
    pub trait Sealed {} // 私有超 trait，阻止外部用户误将非法类型标记为 ArrowNativeType
}

/// 凡实现此 trait 的类型，任意字节序列按其对齐和宽度重新解释都保证安全（不含 bool！）
pub trait ArrowNativeType:
    std::fmt::Debug + Send + Sync + Copy + PartialOrd + Default + private::Sealed + 'static
{
    fn get_byte_width() -> usize {
        std::mem::size_of::<Self>()
    }
    ...
}
```

```rust
// arrow-buffer/src/buffer/immutable.rs:328-335
pub fn typed_data<T: ArrowNativeType>(&self) -> &[T] {
    // SAFETY:
    // 1. ArrowNativeType 是密封 trait，保证任意位模式对 T 均合法
    // 2. align_to + assert 保证首地址满足 T 的对齐要求且字节长度是 size_of::<T>() 的整数倍
    let (prefix, offsets, suffix) = unsafe { self.as_slice().align_to::<T>() };
    assert!(prefix.is_empty() && suffix.is_empty());
    offsets
}
```

---

## 二、接管外部内存而不泄漏：`Buffer::from_custom_allocation`

跨语言 FFI（如第 4 章的 Spark Comet / PyArrow）和 `mmap` 内存映射的最大难题是：**底层内存不是由 Rust 的 `std::alloc` 分配的，而且可能会被切分成几十个子切片分发到不同线程去并发计算，怎么确保在最后一个切片销毁的那一刻才释放外部内存？**

`Buffer::from_custom_allocation` 把这个复杂问题压缩成了一个极其简洁的契约（源码见 `arrow-buffer/src/buffer/immutable.rs:157-163`）：

```rust
// arrow-buffer/src/buffer/immutable.rs:157-163
/// 从外部已分配的内存区域零拷贝构造 Buffer。
/// 所有权交由 `owner: Arc<dyn Allocation>` 通过引用计数追踪，
/// 当所有衍生切片全部 Drop 后，自动触发 owner 的 Drop 完成外部内存释放。
///
/// # Safety
/// 调用方必须保证 `ptr` 在 `owner` 存活期间对连续 `len` 字节可读且内容不可变。
pub unsafe fn from_custom_allocation(
    ptr: NonNull<u8>,
    len: usize,
    owner: Arc<dyn Allocation>,
) -> Self {
    unsafe { Buffer::build_with_arguments(ptr, len, Deallocation::Custom(owner, len)) }
}
```

这套模式的威力在于**关注点彻底分离**：
- 外部内存管理方只需要提供一个实现了 `Drop + Send + Sync + RefUnwindSafe` 的小结构体（例如封装 `FFI_ArrowArray` 或 `memmap2::Mmap`）放进 `Arc`；
- 一旦进入 `Buffer`，后续所有的 `slice()`、跨线程 `Send`、构成 `RecordBatch`、传入计算内核，全部都是 **100% 安全的 Rust 代码**，完全不用再操心底层内存来自 C++、JVM 还是操作系统页表。

---

## 三、分层校验防线：`validate`、`validate_data` 与 `validate_full`

外部传入的数据（网络收到的 Arrow IPC、磁盘读出的 Parquet、或是外部语言通过 C Data Interface 传来的 `FFI_ArrowArray`）绝对不能轻信。如果一个恶意或损坏的 `StringArray` 偏移量越界，或者 `Utf8` 字节流包含非法 UTF-8 序列，而上层算子为了性能走了 `get_unchecked` 或 `str::from_utf8_unchecked`，就会直接导致内存越界读或 UB！

为此，`arrow-data/src/data.rs` 设计了**三级递进校验体系**，让不同场景按需权衡安全与开销：

| 校验级别 | 方法名 | 复杂度 | 校验内容 | 典型调用时机 |
| :--- | :--- | :--- | :--- | :--- |
| Level 1（轻量结构校验） | `ArrayData::validate()` (`data.rs:983`) | O(1) | 检查 `len + offset` 溢出、buffer 数量、最小字节长度、起始地址对齐、空值位图合法性 | 内部构造或可信来源的快速防御 |
| Level 2（单层内容校验） | `ArrayData::validate_data()` (`data.rs:1513`) | O(N) | 在 Level 1 基础上，校验 `null_count` 与位图一致、偏移量单调递增且不越界、UTF-8 合法性、字典键不越界、`ByteView` 视图合法性 | 单层数组构造验证 |
| Level 3（递归全量校验） | `ArrayData::validate_full()` (`data.rs:1525`) | O(总元素数) | 对当前数组及所有嵌套 `child_data` 递归执行 `validate_data()` | IPC 反序列化、FFI 外部导入等**不可信边界** |

源码见 `arrow-data/src/data.rs:1513-1540`：

```rust
// arrow-data/src/data.rs:1513-1540
pub fn validate_data(&self) -> Result<(), ArrowError> {
    self.validate()?;        // Level 1: O(1) 结构、长度、对齐检查
    self.validate_nulls()?;  // 核对 null_count 与位图实际 0 位个数一致
    self.validate_values()?; // 扫描偏移量单调性、UTF-8 编码、视图与字典键边界
    Ok(())
}

pub fn validate_full(&self) -> Result<(), ArrowError> {
    self.validate_data()?;
    // 递归校验所有嵌套子数组（List / Struct / Dictionary / Union）
    self.child_data
        .iter()
        .enumerate()
        .try_for_each(|(i, child_data)| {
            child_data.validate_full().map_err(|e| {
                ArrowError::InvalidArgumentError(format!(
                    "{} child #{} invalid: {}",
                    self.data_type, i, e
                ))
            })
        })?;
    Ok(())
}
```

---

## 四、把 `*_unchecked` 关进测试笼子：`force_validate` 与 `unsafe_op_in_unsafe_fn`

高性能引擎不可避免地会提供 `new_unchecked`、`build_unchecked` 这类跳过校验的内部快捷入口（比如 `arrow-arith` 自己刚刚算出来的数组，没必要再扫一遍校验）。但长期维护中，最怕的就是某次重构不小心打破了 `*_unchecked` 的隐含假设，在生产环境埋下隐蔽的 UB 炸弹。

`arrow-rs` 用了两个极其高明、几乎零成本的工程护栏：

### 4.1 `force_validate` 编译特性开关

翻看 `NullBuffer::new_unchecked`（`arrow-buffer/src/buffer/null.rs:58-64`）、`GenericByteArray::new_unchecked`（`arrow-array/src/array/byte_array.rs:149-156`）和 `ArrayDataBuilder::build_unchecked`（`arrow-data/src/data.rs:2447`），你会看到完全一致的防御模式：

```rust
// arrow-array/src/array/byte_array.rs:149-156
pub unsafe fn new_unchecked(
    offsets: OffsetBuffer<T::Offset>,
    values: Buffer,
    nulls: Option<NullBuffer>,
) -> Self {
    // 生产构建默认关闭，零开销；
    // CI 测试或 Fuzz 模糊测试开启 `--features force_validate` 时，强制走全量安全校验！
    if cfg!(feature = "force_validate") {
        return Self::new(offsets, values, nulls);
    }
    Self {
        data_type: T::DATA_TYPE,
        value_offsets: offsets,
        value_data: values,
        nulls,
    }
}
```

这意味着在 CI 流水线和 Miri / Fuzzer 测试中，只要打开 `--features force_validate`，整个仓库里每一处偷偷绕过校验的 `*_unchecked` 调用都会瞬间现出原形、执行完整断言，而生产发布版本依然保持零额外开销！

### 4.2 Workspace 级 `unsafe_op_in_unsafe_fn = "warn"`

在根目录 `Cargo.toml:125`，`arrow-rs` 为所有 28 个 workspace crate 统一开启了 `unsafe_op_in_unsafe_fn = "warn"`（配合 CI 的 `-D warnings` 变成硬错误）。这强制要求哪怕是在 `unsafe fn` 函数体内部，也必须把真正执行不安全操作的那一两行单独包进 `unsafe { ... }` 块并写明 `// SAFETY:` 注释，防止整个函数体变成失控的“不安全法外之地”。

---

## 五、给系统工程师的五条可复用启示

读完整个 `arrow-rs` 仓库，无论你未来是写数据库、存储引擎、AI 推理框架还是高性能网络中间件，下面五条架构法则都值得直接带走：

1. **用类型封装固化不变量（Parse, Don't Validate）**：`arrow-rs` 用 `ScalarBuffer<T>` 固化对齐与宽度、用 `OffsetBuffer<O>` 固化单调偏移、用 `NullBuffer` 固化位图与 `null_count`。一旦在边界构造成功，下游几十个算子都可以放心地零成本复用这些不变量。
2. **让数据布局讨好编译器，而不是盲目手写汇编**：`arrow-rs` 极少手写平台相关的 SIMD intrinsic 汇编，而是通过“存裸指针而非偏移量”、“空值位图分离无分支循环”、“按位与 `&` 代替短路 `&&`”、“小列数常量泛型展开”等手法，稳稳触发 LLVM 自动向量化，同时自动兼容 x86_64 AVX2/AVX-512 与 ARM64 NEON。
3. **跨边界只传所有权句柄，绝不手写裸生命周期**：通过 `Arc<dyn Allocation>` 抽象自定义释放器，再配合 C ABI 的 `(private_data, release)` 回调对，让跨语言零拷贝拥有与原生对象同等安全的内存回收语义。
4. **把 I/O 剥离出核心协议解析（Sans-IO 架构）**：像 `parquet` 的 `ParquetPushDecoder` 一样，把编解码做成纯内存状态机，由外层决定是同步读文件还是异步批量拉取 S3 对象存储，代码可测性与吞吐量会同时飙升。
5. **为每一条 `unsafe` 捷径配一个测试期安全开关**：像 `force_validate` 这样用 `cfg!(feature = ...)` 在测试/Fuzz 阶段强制还原校验，是在大型 Rust 系统中放心使用 `unsafe` 的最佳实践。


---

<a id="part-7"></a>

## Apache Arrow-rs 与 Parquet 核心术语表（Glossary）

本术语表用通俗简洁的中文解释本指南中高频出现的列式存储、Arrow/Parquet 规范、SIMD 优化以及 Rust 系统编程术语，方便阅读时随时速查。

---

## 一、列式内存与 Arrow 核心概念

| 术语 | 中文释义 | 通俗解释 |
| :--- | :--- | :--- |
| **Columnar Layout** | 列式内存布局 | 把同一列的数据连续存放在一起（而非按行存放），大幅提升扫描聚合时的 CPU 缓存命中率与 SIMD 效率。 |
| **Zero-Copy（零拷贝）** | 零拷贝 | 切片、跨线程共享、进程间通信（IPC）或跨语言传递（FFI）时，不复制底层数据字节，只传递指针、偏移量与引用计数。 |
| **Cache Line / Alignment** | 缓存行 / 内存对齐 | CPU 与主存交互的最小缓存单元（常见 64 字节）。`arrow-buffer` 在 `x86_64` 按 128 字节、`aarch64` 按 64 字节对齐起始地址，容量按 64 字节向上取整。 |
| **Validity Bitmap（`NullBuffer`）** | 有效性位图 / 空值位图 | 用 1 bit/元素表示每一行是否为空：`1` 表示有效（非空），`0` 表示 NULL。与值缓冲区分离存放，可用按位与指令极速传播空值。 |
| **`Buffer` / `MutableBuffer`** | 不可变 / 可变字节缓冲 | `arrow-buffer` 最底层的对齐连续内存块。`Buffer` 内部用 `Arc<Bytes>` 共享所有权，支持 O(1) 零拷贝切片。 |
| **`ScalarBuffer<T>`** | 标量类型缓冲 | 在 `Buffer` 上封装的强类型定长数组视图，构造时已验证对齐和宽度，可零成本转为 `&[T]`。 |
| **`OffsetBuffer<O>`** | 偏移量缓冲 | 变长字符串（`StringArray`）与列表（`ListArray`）使用的单调递增偏移数组，长度恒为 `len + 1`。 |
| **`ArrayData`** | 通用无类型数组容器 | 位于 `arrow-data` 的底层统一结构，由 `data_type`、`len`、`offset`、`buffers`、`child_data` 和 `nulls` 组成，是 IPC 与 FFI 的枢纽。 |
| **`RecordBatch`** | 记录批次 | 等长多列 `ArrayRef` 与 `SchemaRef` 的组合，是 DataFusion 等向量化查询引擎在算子之间传递数据的基本单位（通常 4096~8192 行）。 |
| **`StringView`（German Strings）** | 字符串视图数组 | `GenericByteViewArray` 的核心布局：每行固定 16 字节视图，<=12 字节短串直接内联，>12 字节长串内联 4 字节前缀并指向外部缓冲，过滤排序时字符串体零拷贝。 |
| **`DictionaryArray`** | 字典编码数组 | 由整数索引数组 `keys` 和去重值数组 `values` 组成，适合低基数列的高效压缩与等值过滤加速。 |

---

## 二、向量化计算与硬件优化术语

| 术语 | 中文释义 | 通俗解释 |
| :--- | :--- | :--- |
| **SIMD** | 单指令多数据 | Single Instruction, Multiple Data（如 x86 AVX2/AVX-512、ARM NEON），一条 CPU 指令同时对 4 个、8 个或 16 个连续元素执行运算。 |
| **Auto-Vectorization** | 编译器自动向量化 | LLVM 编译器自动将无分支、连续访存的普通 Rust 循环编译为 SIMD 机器指令，无需手写平台相关汇编。 |
| **Branch Misprediction** | 分支预测失败 | CPU 猜错 `if` 条件走向导致流水线清空重算的性能惩罚。`arrow-arith` 通过将空值判断剥离出算术循环来彻底避免它。 |
| **Selectivity** | 选择率 | 过滤条件命中行数占总行数的比例。`arrow-select::filter` 根据选择率自动切换大块 `memcpy`（高选择率）或 `tzcnt` 稀疏位跳跃（低选择率）。 |
| **`take` / `interleave`** | 按索引采样 / 多数组交错抽取 | `take` 按行号数组从单个数组中重排取数；`interleave` 按 `(数组编号, 行号)` 从多个数组中交错拼出新数组（常用于多路归并）。 |
| **`arrow-row`（Row Format）** | 可按字节比较的行编码格式 | 将多列排序键编码为紧凑二进制行，使多列排序退化为连续 `memcmp` 字节比较，避免宽表多列比较的缓存抖动。 |

---

## 三、跨边界交换协议（IPC / FFI / Flight）

| 术语 | 中文释义 | 通俗解释 |
| :--- | :--- | :--- |
| **Arrow IPC** | 进程间列式格式 | 用 FlatBuffers 描述元数据 + 原始对齐字节体，支持流式（Stream）和随机访问文件（Feather V2），读取端可直接切片零拷贝。 |
| **Arrow C Data Interface** | Arrow C 数据接口 | 仅由 `FFI_ArrowArray` 和 `FFI_ArrowSchema` 两个 C ABI 结构体组成的同进程跨语言零拷贝协议，是 Spark Comet / Auron 跨 JNI 与 PyArrow 互操作的核心。 |
| **`release` Callback** | 释放回调函数 | C Data Interface 中由数据生产者挂载在 `FFI_ArrowArray` 上的函数指针，消费方用完数据后调用它以安全回收跨语言内存。 |
| **Arrow Flight** | Arrow 高吞吐列式 RPC | 基于 gRPC / HTTP/2 的分布式数据传输协议，直接流式传输 IPC 帧（`FlightData`），支持多端点并行拉取。 |

---

## 四、Apache Parquet 存储与引擎术语

| 术语 | 中文释义 | 通俗解释 |
| :--- | :--- | :--- |
| **Row Group / Column Chunk / Data Page** | 行组 / 列块 / 数据页 | Parquet 文件的三层物理层级：文件横向切分为 Row Group，每个 Row Group 纵向按列存为 Column Chunk，每个列块再细分为压缩编码的基本单元 Data Page。 |
| **Page Index** | 页级索引 | 存放在文件尾部的 `ColumnIndex`（记录每个 Data Page 的 Min/Max）与 `OffsetIndex`（记录页偏移和行范围），用于精确跳过无关数据页。 |
| **`RLE_DICTIONARY`** | 游程字典编码 | Parquet 默认主力编码：去重值存入 Dictionary Page，数据页只存经过 RLE 与位打包压缩的紧凑字典索引。 |
| **`DELTA_BINARY_PACKED`** | 差分位打包编码 | 存储相邻整数的差值并按最小位宽打包，适合有序时间戳和递增 ID，压缩率高但随机跳行开销较大。 |
| **`BYTE_STREAM_SPLIT`** | 字节流拆分编码 | 把定长浮点/数值的同一字节位聚集成独立流再做通用压缩，大幅提升 `f32`/`f64` 列的压缩比。 |
| **Predicate Pushdown** | 谓词下推 | 将 SQL `WHERE` 条件尽量下沉到存储读取层，利用 Footer 统计、Page Index 和 `RowFilter` 尽早丢弃无关数据。 |
| **Late Materialization** | 延迟物化 | 先只解码过滤条件涉及的少数列，算出命中的 `RowSelection` 后，再仅对命中行解码其余几十个投影列，大幅减少 I/O 与解码 CPU。 |
| **`RowSelection` / `RowSelector`** | 行选择计划 | 描述跳过/选中哪些行的结构，支持 RLE 游程（`Vec<RowSelector>`）和紧凑位图（`MaskSelection`）双后端。 |
| **Sans-IO** | 无 I/O 状态机架构 | 将协议解析/解码逻辑（如 `ParquetPushDecoder`）与实际网络/磁盘 I/O 彻底分离，解码器只吐出所需字节区间，外层负责批量异步拉取。 |

---

## 五、Rust 系统编程高频术语

| 术语 | 中文释义 | 通俗解释 |
| :--- | :--- | :--- |
| **Sealed Trait** | 密封 Trait | 通过继承私有模块内的超 trait，禁止外部 crate 为自定义类型实现该 trait，常用于保护 `unsafe` 契约（如 `ArrowNativeType`）。 |
| **`Arc<dyn Allocation>`** | 外部内存所有者句柄 | `arrow-buffer` 用来追踪非 Rust 分配内存（FFI / mmap / `bytes::Bytes`）生命周期的引用计数 trait 对象。 |
| **Soundness / Invariant** | 内存完备性 / 不变量 | 无论安全代码如何调用 API 都不会触发未定义行为（UB）的保证；`unsafe` 代码必须依靠严格维护的前置不变量来确保完备性。 |
| **`force_validate`** | 强制校验特性开关 | `arrow-rs` 提供的 Cargo feature，在 CI 和模糊测试开启时让所有 `*_unchecked` 方法自动执行完整校验，生产环境关闭以保持零开销。 |
| **Const Generics** | 常量泛型 | 将编译期常量（如 `const VALIDATE_INDICES: bool` 或排序列数 `N`）作为泛型参数，让编译器针对不同值生成特化无分支机器码。 |

