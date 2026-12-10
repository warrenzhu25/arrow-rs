# Apache Arrow-rs 与 Parquet 核心术语表（Glossary）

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
