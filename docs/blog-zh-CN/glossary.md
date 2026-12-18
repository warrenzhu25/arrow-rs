# 附录：Apache Arrow-rs 核心术语表（Glossary）

本术语表按技术域系统整理了全书高频出现的列式内存、SIMD 向量化、Parquet 存储编码、IPC/FFI/Flight 传输协议以及 Rust 系统编程与生产调优术语。每一条均提供 **英文原名 + 中文释义 + 零门槛通俗解释 + 具体实例 + 对应章节指引**，方便随时查阅。

---

## 一、列式内存布局与 Arrow 核心数据结构

| 术语（英文 / 中文） | 通俗解释 | 具体实例 / 数值直觉 | 对应章节 |
| :--- | :--- | :--- | :--- |
| **Columnar Layout（列式内存布局）** | 将二维表同一列的所有值紧挨着连续存放在一起，而非按行把不同字段交错存放，以最大化 CPU 缓存行利用率与 SIMD 吞吐。 | 扫描 32 列宽表里的 1 个 `Float64` 列，列存每拉取 64B 缓存行利用率 100%（8 个有效值），而行存可能只有 12.5%。 | 第 0、1 章 |
| **Cache Line（CPU 缓存行）** | CPU 高速缓存（L1/L2/L3）与主内存 DRAM 之间搬运数据的最小连续块单位，现代服务器 CPU 通常为 64 字节。 | 读取 1 个 8 字节 `i64` 时，内存总线实际搬运了包含它的整整 64 字节。 | 第 0、1 章 |
| **Memory Alignment（内存对齐 / `ALIGNMENT`）** | 规范强制 IPC 缓冲 8B 对齐、推荐 64B 对齐与填充，以避免跨缓存行拆分访问（Cache Line Split）与构建期多核伪共享。 | `arrow-buffer` 为 `MutableBuffer` 分配内存时在 `aarch64` 按 64B、`x86_64` 按 128B 对齐（契合 Intel L2D 预取器），容量向 64B 向上取整。 | 第 1、6 章 |
| **SerDe Tax（序列化税）** | 跨语言、跨进程交换数据时，发送端将内存对象编码为字节流、接收端再逐字段解码并重新堆分配对象所消耗的巨额 CPU 与内存开销。 | 传统 Spark ↔ Python 流水线中，70%~80% 的 CPU 时间消耗在 Pickle/JSON/JDBC 编解码而非业务计算。 | 第 0、4 章 |
| **Zero-Copy（零拷贝）** | 切片、跨线程共享、进程间通信（IPC）或跨语言传递（FFI）时，不复制底层数据字节，只传递起始指针、长度与引用计数。 | 对 1 GB 的 `RecordBatch` 调用 `slice(1000, 4096)`，拷贝 0 字节数据，耗时仅约 100 纳秒。 | 第 1、4 章 |
| **`Buffer` / `MutableBuffer`** | `arrow-buffer` 最底层的对齐连续字节块。`MutableBuffer` 用于构建期追加；冻结后的不可变 `Buffer` 仅含 `Arc<Bytes>`、裸指针 `ptr` 与 `length`，支持 O(1) 切片。 | `Buffer` 刻意存裸指针 `ptr` 而非 `offset`，避免热循环中反复做指针加法导致 LLVM 放弃自动向量化。 | 第 1、5 章 |
| **Validity Bitmap / `NullBuffer`（有效性位图 / 空值位图）** | 用 1 bit/元素独立记录每一行是否为空（小端位序，`1` = 有效非空，`0` = NULL），并与值缓冲区分离存放，预先用 `popcnt` 缓存 `null_count`。 | 100 万行的空值标记仅占 ~122 KB，比 `Vec<Option<i64>>` 节省约 7.88 MB；整列无 NULL 时直接为 `None` 零分配。 | 第 1、2 章 |
| **`ScalarBuffer<T>`** | 包裹在 `Buffer` 之上的强类型定长数组视图，构造时已验证起始地址对齐与字节宽度整除性，可零成本 `Deref` 为 `&[T]`。 | `Int64Array` 直接持有 `ScalarBuffer<i64>`，无需经过 `ArrayData` 间接层。 | 第 1、5 章 |
| **`OffsetBuffer<O>`** | 变长字符串（`StringArray`）与列表（`ListArray`）使用的单调非递减偏移数组，长度恒为 `len + 1`，构造时已验证单调与非负性。 | `["hi", NULL, "arrow"]` 对应的 `OffsetBuffer<i32>` 为 `[0, 2, 2, 7]`，第 3 个元素（索引 2）切片为 `data[2..7]`。 | 第 1、5 章 |
| **`ArrayData`** | 位于 `arrow-data` 的通用无类型递归数组容器，由 `data_type`、`len`、`offset`、`buffers`、`child_data` 和 `nulls` 组成，是 IPC、FFI 与三级校验的共同枢纽。 | 注意 `offset` 作用于 `buffers` 和 `child_data`，但 **不作用于 `nulls`**（`NullBuffer` 自带位级偏移）。 | 第 1、5 章 |
| **`PrimitiveArray<T>`** | 定长标量列数组（整数、浮点、日期、时间戳、Decimal32/64/128/256），内部仅含 `data_type`、`ScalarBuffer<T::Native>` 与 `Option<NullBuffer>`。 | 同一物理 `i64` 底层通过不同 `data_type` 可表达无时区或 `"UTC"` 时区的纳秒时间戳。 | 第 1 章 |
| **`StringViewArray` / `GenericByteViewArray`（German Strings）** | 新一代变长字符串数组：每行固定 16 字节（`u128`）视图；≤12 字节短串直接内联零跳转，>12 字节长串内联 4 字节前缀并指向外部多块 `Arc<[Buffer]>`。 | `filter` 和 `sort` 只需重排 16B 视图，字符串体零拷贝；过滤掉 99% 行后需适时调用 `gc()` 释放旧大缓冲。 | 第 1、6 章 |
| **`DictionaryArray<K>`（字典编码数组）** | 将低基数列拆分为紧凑整数索引 `keys: PrimitiveArray<K>` 和去重值表 `values: ArrayRef`，同时大幅压缩内存并加速等值过滤。 | 100 万行 200 种城市名用 `DictionaryArray<Int16>` 仅占 ~2 MB，仅为 `StringArray`（14 MB）的 1/7。 | 第 1、6 章 |
| **`StructArray` / `ListArray`** | Arrow 嵌套类型：`StructArray` 采用 SoA 将各字段拆成等长子数组；`ListArray` 用 `OffsetBuffer` 指向展平后的任意类型子数组 `values`。 | `StructArray` 查询 `user.age` 时完全不加载同行的 `user.bio` 长文本。 | 第 1 章 |
| **`RecordBatch`（记录批次）** | 多列等长 `ArrayRef` 与 `SchemaRef` 外加 `row_count` 组成的二维表切片，是向量化查询引擎算子之间流转的标准数据单元。 | DataFusion 默认每批 `8192` 行，使活跃工作集舒适驻留在 CPU L2 缓存内。 | 第 0、1、6 章 |

---

## 二、SIMD 与向量化计算内核

| 术语（英文 / 中文） | 通俗解释 | 具体实例 / 数值直觉 | 对应章节 |
| :--- | :--- | :--- | :--- |
| **SIMD（单指令多数据）** | Single Instruction, Multiple Data（x86 AVX2/AVX-512、ARM NEON），一条 CPU 向量指令同时对 4、8 或 16 个连续对齐元素执行运算。 | AVX2 256 位寄存器一条加法指令同时算 8 个 `i32` 或 4 个 `f64`，使简单算术快速达到内存带宽上限。 | 第 2 章 |
| **Auto-Vectorization（编译器自动向量化）** | LLVM 编译器自动将无分支、连续切片、无指针别名冲突的普通 Rust 循环编译为目标平台的 SIMD 机器指令，无需手写脆弱汇编。 | `arrow-arith::binary` 对 `a.values()` 和 `b.values()` 做无分支 `.zip().map()`，自动同时适配 x86 AVX2 与 ARM NEON。 | 第 2、5 章 |
| **Branch Misprediction（分支预测失败）** | CPU 猜错 `if/else` 走向导致整条深度指令流水线清空重算的性能惩罚，单次代价约 15～20 个时钟周期。 | 1000 万行随机 50% 分支猜错可白白浪费 ~30 毫秒，而无分支 SIMD `i32` 加法（120 MB 流量）仅需约 3～6 毫秒。 | 第 2 章 |
| **Branchless Null Propagation（无分支空值传播）** | 将空值计算（位图按位与 `&`）与数值计算彻底解耦，数值循环对 NULL 槽位照算不误，结果由空值位图屏蔽，彻底消灭热循环 `if`。 | 浮点与 `add_wrapping` / `arity::binary` 走无分支盲算；默认带溢出检查的整数 `add`/`sub`/`mul` 及除法须走 `try_binary` 跳过空值槽。 | 第 2、6 章 |
| **Volcano Model（火山模型 / 逐行拉取）** | 传统数据库算子间通过 `next()` 每次只拉取 1 行数据的执行模型，千万行查询会引发海量虚函数调用与分支预测失败。 | 向量化执行改为每次拉取 4096~8192 行的 `RecordBatch`，把调度开销摊薄数千倍。 | 第 2 章 |
| **Selectivity（选择率）** | 过滤条件命中行数占总行数的比例。`arrow-select::filter` 以 `0.8`（80%）为阈值动态切换不同物理执行策略。 | 选择率 >80% 走 `SlicesIterator` 大块 `memcpy`；≤80% 走 `IndexIterator` 配合 `tzcnt` 跳过全 0 位块；0%/100% 走零拷贝快路径。 | 第 2 章 |
| **`take` / `interleave`** | `take` 按行号数组从单个数组重排取数；`interleave` 按 `(batch_idx, row_idx)` 从多个数组交错抽取拼装，常用于 K 路归并。 | `take` 用按位与 `&` 代替短路 `&&` 实现 SIMD 越界检查，并用 `const VALIDATE_INDICES` 编译期消除热路径检查。 | 第 2 章 |
| **`arrow-row`（可按字节比较的行格式）** | 将多列排序/分组键临时编码为按无符号字节字典序直接等价（`memcmp` 等价）的紧凑二进制行，消灭多列比较时的跨列缓存抖动。 | 对有符号数翻转符号位转大端序、对 `DESC` 按位取反，让 3 列以上大排序提速 3×~10×。 | 第 2、6 章 |
| **`tzcnt` / `popcnt`** | 现代 CPU 硬件位操作指令：`popcnt` 单指令统计 64 位整数中 `1` 的个数；`tzcnt` 单指令找出最低位 `1` 的位置（尾随零计数）。 | `NullBuffer` 用 `popcnt` 快速算 `null_count`；`filter` 用 `tzcnt` 极速跳过稀疏掩码中的大段 `0`。 | 第 1、2 章 |

---

## 三、Apache Parquet 存储、编码与读取引擎

| 术语（英文 / 中文） | 通俗解释 | 具体实例 / 数值直觉 | 对应章节 |
| :--- | :--- | :--- | :--- |
| **PAX Model（混合列存模型）** | 先将大表水平切分为多个 **RowGroup**，再在每个 RowGroup 内垂直按列存为 **ColumnChunk**，每列块再细分为 **Data Page**。 | 推荐单个 RowGroup 压缩后 64~128 MB，Data Page 默认上限 1 MiB / 20,000 行。 | 第 3、6 章 |
| **File Footer（文件尾部元数据）** | 写在 Parquet 文件末尾的 Thrift 编码 `ParquetMetaData`，包含 Schema、所有 RowGroup 偏移与列统计信息（Min/Max/NullCount）。 | 读取器先读文件末尾几 KB Footer 即可完成粗粒度裁剪，无需下载全文件；写入端可纯顺序追加，完美适配对象存储。 | 第 3 章 |
| **Page Index（页级索引）** | 紧邻 Footer 之前的 `ColumnIndex`（每页 Min/Max/NullCount）与 `OffsetIndex`（每页文件偏移与首行号），支持精确跳过单个 Data Page。 | 写入默认开启 `EnabledStatistics::Page`；读取端须设置 `PageIndexPolicy::Optional` 加载，并由查询引擎基于它生成 `RowSelection` 才能激活页级裁剪。 | 第 3、6 章 |
| **`RLE_DICTIONARY`（游程字典编码）** | Parquet 默认主力编码：列内去重值存入 Dictionary Page，Data Page 只存经 RLE 与位打包压缩的极窄整数索引；超 1 MiB 自动回退 `PLAIN`。 | 可直接解码为 Arrow `DictionaryArray` 实现零展开物化。 | 第 3 章 |
| **`DELTA_BINARY_PACKED`（差分位打包编码）** | 存储首值与相邻整数差值，并按每个微块最小所需比特数紧密打包，对单调递增时间戳和自增主键压缩率极高。 | 缺点：在延迟物化跳过中间记录时必须顺序累加还原差分，随机跳行性能不如 `PLAIN`/`RLE_DICTIONARY`。 | 第 3 章 |
| **`BYTE_STREAM_SPLIT`（字节流拆分编码）** | 将 `N` 个定长浮点数/数值的同一字节位拆成独立字节流（把相似的符号位和指数位聚在一起），再交由 Zstd/Snappy 压缩。 | 专治高基数传感器浮点列（`f32`/`f64`），常使通用压缩率翻倍。 | 第 3 章 |
| **Definition / Repetition Levels（Dremel 定义与重复级别）** | Parquet 用来将任意嵌套类型和空值展平为叶子列的紧凑整数流：def level 表达空值层级，rep level 表达列表边界。 | 非空（`REQUIRED`）列不存 def level；可空平面列单页（≤20,000 行）全非空值经 RLE 编码仅占约 4 字节（V1 另加 4B 长度头）。 | 第 3 章 |
| **Predicate Pushdown（谓词下推）** | 将 SQL `WHERE` 过滤条件下沉到存储读取层：上层引擎评估统计/Bloom/Page Index 产出行组与 `RowSelection`，`parquet` 读取器执行 `RowFilter` 与页跳过。 | 高过滤率宽表查询的实际 S3 下载流量常可压低至原文件的 1%～5%。 | 第 3 章 |
| **Late Materialization（延迟物化）** | 先只下载并解码过滤条件涉及的少数列，算出命中的 `RowSelection` 后，再仅对命中行读取并解码其余几十个投影列。 | 50 列宽表过滤掉 99.9% 行时，其余 48 列省去 99%+ 的网络 I/O 与 CPU 解码。 | 第 3、6 章 |
| **`RowSelection` / `RowSelector`** | 描述 RowGroup 中跳过或保留哪些行的计划结构，`arrow-rs 60.2.0` 支持 RLE 游程（`Vec<RowSelector>`）和紧凑位图（`MaskSelection`）双后端。 | 被完全跳过的 Data Page 连 HTTP Range 请求都不会发出。 | 第 3 章 |
| **Sans-IO（无 I/O 状态机架构）** | 将核心编解码逻辑（`ParquetPushDecoder`）与实际网络/磁盘 I/O 彻底剥离：状态机只吐出所需字节区间 `NeedsData(ranges)`，外层负责批量异步拉取。 | 配合 `object_store::get_byte_ranges` 合并相邻区间，把 50 次零碎 S3 请求合并成 2~3 次大并发拉取。 | 第 3、5 章 |
| **Parquet Bloom Filter（列块布隆过滤器）** | 为每个 RowGroup 特定列构建的概率型存在性索引，用于加速高基数等值点查（`=` / `IN`），零假阴性、可配置假阳性率（默认 FPP=0.05）。 | 仅对高基数高频点查列（如 `trace_id`）按列开启，切忌全表盲目开启导致体积暴涨。 | 第 3、6 章 |

---

## 四、跨边界传输协议（C Data Interface / IPC / Flight）

| 术语（英文 / 中文） | 通俗解释 | 具体实例 / 数值直觉 | 对应章节 |
| :--- | :--- | :--- | :--- |
| **Arrow C Data Interface** | 同进程跨语言零拷贝 ABI 协议，仅由 72 字节的 `FFI_ArrowSchema` 和 80 字节的 `FFI_ArrowArray` 两个 `#[repr(C)]` 结构体组成，零运行时依赖。 | Apache Spark Comet / Auron (incubating) 跨 JVM-Rust JNI 边界以及 `arrow-pyarrow` 互操作的核心底层协议。 | 第 4、6 章 |
| **`release` Callback & `private_data`** | C Data Interface 中由生产方挂载在 `FFI_ArrowArray` 上的释放函数指针与私有上下文，确保消费方用完后精准调用生产方的分配器释放内存。 | Rust 导出时把 `Buffer` 的 `Arc` 钉在 `Box<ArrayPrivateData>` 中，释放后强制将 `release` 置 `None` 防重复释放。 | 第 4、5 章 |
| **Arrow IPC（Stream / File / Feather V2）** | 同机跨进程或本地磁盘的零反序列化列式格式：由 FlatBuffers 元数据头 + 对齐的原始 `Buffer` 字节体组成。 | 用 `FileDecoder` + `mmap` 打开 100 GB 无压缩 IPC 文件的 Footer 耗时 <1 ms（跳过校验时按需缺页零拷贝），广泛用于 AI 数据集与本地 Spill。 | 第 4 章 |
| **FlatBuffers** | 无需反序列化即可按字节偏移直接随机读取字段的二进制元数据格式，被 Arrow IPC 用作每条消息的头部描述。 | 解析 IPC `RecordBatch` 头时直接读取 `FieldNode` 和 `Buffer(offset, length)`，零临时对象分配。 | 第 4 章 |
| **Arrow Flight / Flight SQL** | 基于 gRPC（HTTP/2）的高吞吐分布式列式 RPC 协议：将 Arrow IPC 帧直接塞进 `FlightData` 的 `bytes` 字段，并支持控制面/数据面分离的多节点并行拉取。 | 客户端凭 `FlightInfo` 中的 `Ticket` 并发直连多台数据节点，公开厂商基准中拉数吞吐常见比 JDBC 快 10×～50×。 | 第 4、6 章 |
| **`GRPC_TARGET_MAX_FLIGHT_SIZE_BYTES`** | `arrow-flight` 中 `FlightDataEncoderBuilder` 的默认分片目标大小（`2 MiB`），刻意设在 gRPC 默认 4 MiB 上限之下，自动拆分超大 `RecordBatch`。 | 避免发送大 `RecordBatch` 时触发 gRPC 消息超限报错；`DictionaryHandling` 默认为 `Hydrate`，可切换 `Resend` 省带宽。 | 第 4、6 章 |

---

## 五、Rust 内存安全边界与生产调优术语

| 术语（英文 / 中文） | 通俗解释 | 具体实例 / 数值直觉 | 对应章节 |
| :--- | :--- | :--- | :--- |
| **Sealed Trait（密封 Trait）** | 通过继承模块私有超 trait（`private::Sealed`）禁止外部 crate 为自定义类型实现该 trait，用于死守 `unsafe` 内存契约。 | `ArrowNativeType` 是密封 trait，把只允许 `0/1` 位模式的 `bool` 挡在 `Buffer::typed_data()` 零拷贝强转之外。 | 第 5 章 |
| **`Arc<dyn Allocation>`** | `arrow-buffer` 用来统一追踪外部内存（`mmap`、FFI、`bytes::Bytes`、`Vec`）生命周期的原子引用计数 trait 对象。 | 任何实现 `Send + Sync + RefUnwindSafe` 的类型均自动实现 `Allocation`，最后一个切片销毁时自动触发外部 `Drop`。 | 第 1、5 章 |
| **Trusted Validation Boundary（信任边界 / 三级校验）** | 在外部不可信入口执行一次性严格校验（`validate` → `validate_data` → `validate_full`），通过后依托只读不可变性让内部热路径零重复检查全速奔跑。 | 畸形 IPC 偏移越界包在入口即返回 `Err`，绝不会进入内部 `get_unchecked` 引发内存越界。 | 第 5、6 章 |
| **`force_validate`** | `arrow-rs` 的 Cargo 编译特性开关：在 CI / Miri / Fuzz 开启时强制所有 `*_unchecked` 快捷方法走全量安全校验，生产构建关闭保持零开销。 | 防止长期重构破坏 `new_unchecked` 的隐含不变量，是大型 Rust 基础设施的最佳安全护栏。 | 第 5、6 章 |
| **Memory Retention / `StringView::gc()`（内存滞留与压缩）** | 零拷贝切片或 `StringView` 过滤后，极少数存活行通过 `Arc` 拽着庞大的原始底层 `Buffer` 无法释放导致的 RSS 内存膨胀问题。 | 过滤 99.5% 行后对比 `get_buffer_memory_size()` 与有效数据量，及时调用 `StringViewArray::gc()` 紧凑拷贝释放旧块。 | 第 1、6 章 |
| **Backpressure（端到端背压）** | 当下游消费速度低于上游生产速度时，通过有界队列阻塞上游生产以稳定内存占用的流控机制。 | Arrow Flight 服务端用有界 `mpsc::channel(8)` 衔接 Parquet 读取与 `tonic` 发送，防止慢客户端拖垮服务端 OOM。 | 第 6 章 |
