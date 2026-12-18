# 第 4 章：Arrow IPC、C Data Interface 与 Flight RPC——跨语言、跨进程、跨网络的零反序列化传输体系

前面三章我们一直在“单个 Rust 进程 + 本地/云端磁盘”的世界里打转。但真正让 Apache Arrow 成为大数据与 AI 生态“通用血液”的，是它把零拷贝思想一路延伸到了进程之外，针对软件系统里由近及远的三道物理边界，设计了一套严丝合缝的三层传输协议：

1. **同进程跨语言边界（FFI）**：**Arrow C Data Interface**——只需传递两个几十字节的纯 C 结构体指针，让 Rust、Java（JVM）、Python（PyArrow）、C++（DuckDB / Velox）在同一进程内 **100% 绝对零拷贝** 共享同一块列式内存。这正是 Apache Spark 原生加速引擎 **Comet** 和 **Auron** 跨越 JNI 边界的秘密武器。
2. **同机跨进程 / 临时落盘边界（IPC）**：**Arrow IPC（Stream & File / Feather V2）**——把内存里对齐的 `Buffer` 原封不动拼起来，前面只加极轻量的 FlatBuffers 头。配合操作系统 `mmap`，打开 100 GB 的 IPC 文件耗时不到 **1 毫秒**。
3. **跨机器网络边界（RPC）**：**Arrow Flight / Flight SQL**——构建在 gRPC（底层采用支持多路复用的 HTTP/2 协议）之上，却巧妙绕过了 Protobuf 逐字段反序列化，直接流式吞吐原始 IPC 帧，并原生支持 **控制面与数据面分离的多节点并行拉取**，轻松打满万兆乃至百 G 网卡。

本章将逐层剥开这三大协议的字节帧格式、生命周期闭环与底层源码机制。

---

## 1. 前置背景知识：三道物理边界与传统协议的瓶颈

要看懂 Arrow 为什么要造三套协议而不是“一套打天下”，先看清数据离开当前函数后可能跨越的三道物理边界：

| 物理边界 | 典型场景 | 内存地址是否共享 | 不可避免的物理底线 |
| :--- | :--- | :--- | :--- |
| **同进程跨语言 (FFI)** | Python 调 Rust 扩展；Spark JVM 经 JNI 调 Comet/Auron | **共享同一虚拟地址空间** | 仅需传递指针与释放契约（零字节拷贝） |
| **同机跨进程 (IPC)** | 两个独立微服务通过管道/Socket/共享内存/`mmap` 通信 | 独立地址空间（但可共享物理页） | 指针失效，须改用相对偏移量；`mmap` 下零拷贝 |
| **跨机器网络 (RPC)** | 分布式数仓 Shuffle（跨节点数据重分布）；BI 客户端远程拉取千万行结果 | 完全隔离 | 必须经网卡拷贝字节，但 **反序列化完全可以消灭** |

回顾一下没有 Arrow 时，传统协议在这三道边界上造成的性能灾难：

- **JDBC / ODBC（诞生于 1990 年代的经典行式协议）**：不仅按行逐条序列化，而且天生是 **单 TCP（可靠传输层协议）连接串行拉取**。哪怕后端分布式数仓有 100 台节点并行算出 1000 万行结果，所有数据也必须先汇集到 1 台协调节点，再一行行塞进单条 JDBC 通道，客户端还要在 JVM 里逐行反序列化成几千万个 Java 对象，吞吐常年卡在几十 MB/s。
- **REST（基于 HTTP 的常规 Web API 风格）+ JSON**：文本编码体积膨胀 3~5 倍，解析浮点数和 UTF-8 转义字符能把多核 CPU 跑满。
- **gRPC + Protobuf**：对传递几 KB 的业务微服务结构体非常优秀，但如果用来传 100 万行表格，Protobuf 必须把每一行每个字段编成 `Varint + Field Tag` 字节流，接收端再逐字段解码并堆分配，序列化税依然高达 60%~75%。
- **传统 JNI / PySpark Pickle**：早期 PySpark 调用 Python UDF，JVM 要把行数据序列化成 Pickle 字节流经本地 Socket 发给 Python 进程；Spark 社区早期尝试用 C++/Rust 加速时，若走常规 JNI 逐行构造 Java 对象，JNI 转换开销直接吃掉一半以上的原生加速收益！

---

## 2. 第一层（同进程跨语言）：Arrow C Data Interface 深度剖析

当两个语言运行时（例如 JVM 与 Rust，或 Python 与 C++）运行在 **同一个操作系统进程** 里时，它们看到的本来就是同一片虚拟内存。既然能直接看到彼此的字节，为什么还要序列化、甚至为什么还要拷贝？

Arrow C Data Interface 提出了一套极其克制的 ABI（应用程序二进制接口，约定跨语言结构体布局与调用规范）：**不依赖任何动态链接库、不需要引入任何跨语言运行时、只需双方在内存布局上认同两个纯 C 结构体——`ArrowSchema` 与 `ArrowArray`。**

### 2.1 `FFI_ArrowSchema` 与 `FFI_ArrowArray` 的真实内存布局

在 `arrow-schema/src/ffi.rs` 和 `arrow-data/src/ffi.rs` 中，这两个结构体均标注了 `#[repr(C)]`（强制按 C 语言规则排列字段、禁止 Rust 编译器重排），保证每个字段的字节偏移与 C 语言规范逐字节一致：

- **`FFI_ArrowSchema`**（64 位机上 **72 字节**，9 个指针/整数字段）：用极简的 C 字符串格式码（Format String）递归描述列类型，例如：
  - `"l"` → `Int64`、`"g"` → `Float64`、`"b"` → `Boolean`
  - `"u"` → `Utf8`、`"U"` → `LargeUtf8`、`"vu"` → `Utf8View`（`StringView`）
  - `"+l"` → `List`、`"+s"` → `Struct`（通过 `children` 指针数组递归描述子字段）
- **`FFI_ArrowArray`**（64 位机上 **80 字节**：5 个 `i64` 共 40B + 5 个指针共 40B）：

```text
FFI_ArrowArray (#[repr(C)], 64 位机总计 80 字节):
+--------------------------------------------------------------------+
| length: i64 (8B)       | null_count: i64 (8B)   | offset: i64 (8B) |
+--------------------------------------------------------------------+
| n_buffers: i64 (8B)    | n_children: i64 (8B)                      |
+--------------------------------------------------------------------+
| buffers: *mut *const c_void (8B) --> [ptr_nulls, ptr_values, ...]  |
| children: *mut *mut FFI_ArrowArray (8B) --> 嵌套子数组指针数组     |
| dictionary: *mut FFI_ArrowArray (8B)    --> 字典值数组指针         |
+--------------------------------------------------------------------+
| release: Option<unsafe extern "C" fn(*mut FFI_ArrowArray)> (8B)    |
| private_data: *mut c_void (8B) --> 生产者私有上下文(如 Arc 集合)   |
+--------------------------------------------------------------------+
```

注意几个关键规范细节：对于绝大多数常规类型，**`buffers` 指针数组的第 0 号槽位保留给有效性位图（Validity Bitmap）**（无空值则为 `NULL` 指针），第 1 号槽位起是数据/偏移缓冲；但例外包括 `Null` 与 `RunEndEncoded`（0 块缓冲）、`Union`（无有效性位图），而 `Utf8View`/`BinaryView` 在 C Data Interface 中还会在末尾额外附带一块记录所有变长外部缓冲长度的 `i64` 长度数组。另外 `FFI_ArrowArray` 本身并不直接携带每块缓冲的字节长度，导入方会根据逻辑类型、`length`、`offset` 以及偏移缓冲末值自动推算。若需要跨语言传输流式多批次，Arrow 还定义了配套的 **C Stream Interface（`FFI_ArrowArrayStream`）**，这也是 Python 生态 **Arrow PyCapsule 协议**（利用 Python 原生 `PyCapsule` 指针封装对象实现的 `__arrow_c_array__` / `__arrow_c_stream__` 零拷贝交换协议）的底层基石。

### 2.2 端到端生命周期闭环：Spark Comet / Auron (incubating) 跨 JNI 实战

跨语言零拷贝最怕的不是传过去，而是 **“传过去之后内存什么时候释放、由谁释放”**。Rust 用 `std::alloc`，Java 堆外用 Netty（Java 高性能网络与堆外内存框架）`ArrowBuf`，Python/C++ 用 `jemalloc`（高并发内存分配器）——如果消费方错误地用自己的 `free` 去释放生产方的内存，进程会瞬间段错误崩溃！

C Data Interface 用 **`(private_data, release)` 回调契约** 完美解决了跨语言释放难题。我们以 **Apache Spark Comet / Auron (incubating)**（JVM 与 Rust 双向互传 `RecordBatch`）为例，追踪完整生命周期：

```text
 JVM (Spark / Arrow Java)            Rust (Comet / Auron / arrow-rs)
 ========================            ===============================
1. 堆外分配空 ArrowArray/Schema
2. 仅传两个 8B 地址(jlong)给 Rust -> 3. FFI_ArrowArray::new(&data)
                                        克隆 Buffer Arc 进 Box<Private>
                                        挂在 private_data, 装 release()
                                     4. 将 80B 结构体写入 JVM(零拷贝!)
5. Java 按 buffers[] 零拷贝读    <--
6. 消费完毕，Java 调 release()   --> 7. 回调 Rust release_array(ptr):
                                        Box::from_raw 释放 PrivateData
                                        Buffer Arc 计数减 1 安全释放!
                                        将 release 置 None 防重复释放!
```

反过来，当 **Rust 导入** Java / Python / C++ 导出的 `FFI_ArrowArray` 时（如 `arrow-pyarrow` 从 PyArrow 导入数组，或 Comet 从 Spark JVM 导入批次）：
1. Rust 将外部传来的 `FFI_ArrowArray` 包装进 `Arc<FFI_ArrowArray>`，作为一个实现了 `Allocation` trait 的外部内存所有者；
2. 对 `buffers[]` 中的每一块有效裸指针，调用 `unsafe fn Buffer::from_custom_allocation(ptr, len, owner.clone())` 零拷贝构造出原生 Rust `Buffer`；
3. 此后这批数据在 Rust 中可以随意切片、跨 Tokio 任务传递、进入 SIMD 内核计算；
4. 直到 **最后一个切片** 在 Rust 中被销毁、`Arc<FFI_ArrowArray>` 引用计数归零时，自动触发 `impl Drop for FFI_ArrowArray`，进而回调 Java/Python 生产方提供的 `release(self)` 函数，精准归还堆外内存！

无论这批数据是 1 MB 还是 10 GB，跨语言交接的真实代价永远只是 **80 字节 `ArrowArray` + 72 字节 `ArrowSchema` 结构体赋值以及极少量指针数组元数据操作**，数据字节零拷贝。

---

## 3. 第二层（同机跨进程 / 文件）：Arrow IPC 格式深度剖析

当数据需要离开当前进程——发给本机另一个微服务进程（管道 / Unix Socket 本机套接字 / 共享内存），或者作为临时 Shuffle / AI 数据集落盘到 NVMe（高速 PCIe 协议）SSD 时，虚拟内存地址失效了，C Data Interface 不再适用。

**Arrow IPC（`arrow-ipc` crate）** 用最朴素的方式接棒：**把内存里那几块 64 字节对齐的 `Buffer` 原封不动地首尾拼成一块 Raw Body 写出去，前面只加一个极轻量的 FlatBuffers 元数据头，记录每块缓冲在 Body 中的 `(offset, length)`。**

### 3.1 封装消息（Encapsulated Message）的字节帧格式

无论流式格式还是文件格式，Arrow IPC 的最小传输单元都是一条 **Encapsulated Message**（MetadataVersion::V5）：

```text
+----------------+---------------+------------------+-----------------+
| Continuation4B | MetaSize (4B) | FlatBuffers 头   | 对齐填充 + Body |
| 0xFFFFFFFF     | 小端 i32      | Schema / Batch   | 所有 Buffer 原样|
+----------------+---------------+------------------+-----------------+
                                   |
              +--------------------+--------------------+
              v                                         v
     FieldNode[] 数组                          Buffer[] 数组
     { length, null_count }                    { offset, length }
                                               (+ variadicBufferCounts
                                                  用于 Utf8/BinaryView)
```

为什么元数据头坚持选用 **FlatBuffers** 而不是 Protobuf？
因为 **FlatBuffers 同样支持零解析读取**！接收端不需要把元数据反序列化成一堆堆上对象，直接按结构体偏移量从字节切片里就能读出每个 `FieldNode` 和 `(offset, length)`。

而在 `IpcWriteOptions` 中，默认对齐参数 `alignment = 64`（可选 8、16、32、64），确保 Body 里每一块缓冲都按 64 字节边界对齐填充。

### 3.2 流式格式（IPC Stream）vs 文件格式（IPC File / Feather V2）

`arrow-ipc` 提供两种互补的封装形态：

1. **流式格式（`StreamWriter` / `StreamReader`）**：
   - 先发 1 条 `Schema` 消息，接着按顺序源源不断发送 `DictionaryBatch`（可选）和 `RecordBatch` 消息，最后以 `0xFFFFFFFF + 0x00000000`（8 字节 EOF 即 End of File 流结束标记）收尾；
   - 适合管道（stdin/stdout）、Unix Socket、网络流和无限数据流，缺点是不支持随机跳转。
2. **文件格式（`FileWriter` / `FileReader`，即 Feather V2 / `.arrow` 文件）**：
   - 文件头写 6 字节魔数 `"ARROW1"` + 2 字节填充（共 8 字节）；
   - 中间是和 Stream 格式完全一致的消息序列；
   - 文件尾追加一个 **Footer**（记录 Schema 以及每一个 `RecordBatch` 消息在文件中的精确偏移与长度）、4 字节 Footer 长度和 6 字节尾魔数 `"ARROW1"`；
   - **最大优势**：支持 **O(1) 随机跳转到任意第 `k` 个 `RecordBatch`**，并且天然适配操作系统 **`mmap`（内存映射）**！

### 3.3 `mmap` 零拷贝读取 IPC 文件的正确姿势与校验权衡

注意一个常见的 API 误区：标准的 `FileReader<R: Read + Seek>` 和 `StreamReader<R: Read>` 面向通用 `std::io::Read` 流，会把字节读进新分配的堆缓冲里；真正实现 **`mmap` 零拷贝切片** 应使用底层的 **`arrow_ipc::reader::FileDecoder`**（配合 `read_footer_length` → `root_as_footer` → `read_dictionary` → `read_record_batch(&block, &mmap_buffer)`），或者流式场景下的 `StreamDecoder`。

当你用 `memmap2::Mmap` 映射一个 100 GB 的无压缩 Arrow IPC 文件并包装成单个 `Buffer`（底层 `Deallocation::Custom(Arc<Mmap>)`）交给 `FileDecoder` 时：
1. 打开文件时只读末尾几 KB 的 Footer，耗时 **不到 1 毫秒**，瞬间拿到所有批次的偏移表；
2. 读取第 `k` 个 `RecordBatch` 时，按 FlatBuffers 里的 `Buffer { offset, length }` 对底层 `mmap` `Buffer` 连续调用 `Buffer::slice_with_length(offset, length)`，按需缺页加载；
3. **关键校验权衡**：默认情况下 `FileDecoder` 会校验偏移量与 UTF-8 合法性（这会触碰字符串页触发缺页读取），且若某些缓冲未满足目标类型对齐要求默认会拷贝重对齐。只有在 **可信本地文件** 上显式通过 `unsafe` 跳过校验（`with_skip_validation`）或仅访问定长数值列时，才能实现纯粹的“按需缺页、不碰未读列”的极致零拷贝体验。这正是 **HuggingFace Datasets** 能在普通内存机器上瞬间打开数百 GB 数据集的核心原理！

### 3.4 可选块压缩：LZ4_FRAME 与 ZSTD 的权衡

如果磁盘带宽或网络带宽紧张，`IpcWriteOptions::try_with_compression` 支持对 Body 里的每一块 `Buffer` 单独开启压缩（`CompressionType::LZ4_FRAME` 或 `CompressionType::ZSTD`）。注意开启压缩后的核心权衡：**接收端必须解压并新分配内存，从而失去 `mmap` 零拷贝能力**——但换来 2× 到 5× 的磁盘/网络体积缩减。经验法则：本机共享内存 / 高速 NVMe `mmap` 保持无压缩；跨网络或低速磁盘传输优先开 `LZ4_FRAME`（单核解压吞吐可达 2 到 4 GB/s）。

---

## 4. 第三层（跨机器网络）：Arrow Flight RPC 架构揭秘

跨越机器走以太网时，数据必然要经过网卡和 TCP/IP 协议栈的字节传输。**Arrow Flight**（`arrow-flight` crate）的目标极其明确：**消灭网络之上的序列化/反序列化，并彻底打破 JDBC 的单连接串行瓶颈。**

### 4.1 控制面与数据面分离：多节点并行拉取架构

在分布式查询引擎（如分布式 DataFusion、Dremio、ClickHouse、InfluxDB 3.0）中，结果集天然分布在多台计算节点上。Arrow Flight 定义了一组标准 gRPC 服务接口（`FlightService`），把查询拆成两阶段：

```text
客户端 (FlightClient)       协调节点 (Planner)           数据节点 1..N
       |                            |                           |
       |-- 1. GetFlightInfo(SQL) -->|                           |
       |<- 2. FlightInfo:           |                           |
       |      Schema + Endpoints    |                           |
       |      (各自携带 Ticket) ----|                           |
       |                            |                           |
       |=== 3. 并行 DoGet(Ticket 1) ===========================>| 节点1
       |===    并行 DoGet(Ticket 2) ===========================>| 节点2
       |===    并行 DoGet(Ticket N) ===========================>| 节点N
       |<== 4. N 条 HTTP/2 流并吐 Stream<FlightData> (IPC 帧) ==|
```

协调节点根本不需要中转海量结果数据，只需返回轻量的 **`FlightInfo`**（包含结果 `Schema`、总行数/字节数估算以及多个 `FlightEndpoint` 列表，每个 Endpoint 带有一个不透明取货凭证 **`Ticket`**）。客户端拿到 `FlightInfo` 后，可以瞬间开启 16 条甚至 64 条并发 `DoGet(Ticket)` 流直连所有数据节点，轻松打满万兆乃至百 G 网卡！

除了 `GetFlightInfo` + `DoGet` 拉数之外，`FlightService` 还提供 `DoPut`（批量上传写入）、`DoExchange`（双向流式交换）、`DoAction`（自定义管理动作）、`GetSchema`、`PollFlightInfo`（长查询轮询）与 `Handshake`（鉴权握手，底层原生支持 gRPC TLS 传输层加密与 HTTP/2 窗口背压）。在此之上，**Arrow Flight SQL** 则将 SQL 查询执行、预处理语句（Prepared Statement）和目录元数据（表/列列表）标准化为一组固定 Flight 指令，成为取代 JDBC/ODBC 的新一代数据库驱动标准。

### 4.2 为什么 Flight 跑在 gRPC 之上却免除了逐字段反序列化？

很多人疑惑：“gRPC 底层不就是 Protobuf 吗？怎么能免除序列化税？”

秘密就藏在 `FlightData` 的 Protobuf 消息定义里（见 `arrow-flight/src/arrow.flight.protocol.rs`）：

```text
message FlightData {
    FlightDescriptor flight_descriptor = 1; // DoPut 首帧标识数据集
    bytes            data_header       = 2; // Arrow IPC FlatBuffers 头
    bytes            app_metadata      = 3; // 应用自定义轻量元数据
    bytes            data_body      = 1000; // Arrow IPC 原始缓冲字节体
}
```

Flight 根本没有用 Protobuf 去定义“行”和“列”的嵌套消息，而是把 Protobuf 降级成了一个极薄的信封，**直接把原始 Arrow IPC 的 `data_header` 和 `data_body` 作为两个连续的 `bytes` 字段塞了进去**！

在 `arrow-flight`（基于 Rust 的 `tonic` 异步 gRPC 框架与 `prost` Protobuf 编解码库）中，需要客观理解它的拷贝边界与分片优化：
1. **免除逐字段反序列化（但仍有若干次内存拷贝）**：发送端 IPC 编码器会把多列缓冲拼入连续字节流再经 `tonic` 写出；接收端 `tonic` 从 HTTP/2 帧重组出 `prost::bytes::Bytes`，而 `bytes::Bytes → arrow_buffer::Buffer` 这一跳是零拷贝的（若 `data_body` 起始地址未满足目标对齐要求，IPC 解码器会做一次快速 `memcpy` 重对齐）。虽然存在少量线性 `memcpy`，但彻底消灭了 CPU 最昂贵的逐字段 Varint 解码与海量小对象堆分配！
2. **自动拆分大 `RecordBatch` 适配 gRPC 帧上限**：gRPC 默认单条消息上限通常为 **4 MiB**，直接发送一个 32 MiB 的 `RecordBatch` 会立刻触发 `Status::out_of_range` 报错。`arrow-flight` 的高层流式编码器 `FlightDataEncoderBuilder` 内置了 **`GRPC_TARGET_MAX_FLIGHT_SIZE_BYTES = 2,097,152`（2 MiB 软上限）** 的默认分片目标，会自动把超大 `RecordBatch` 按行零拷贝切分成多条安全的 `FlightData` 帧保序发送（注意接收端 `FlightRecordBatchStream` 看到的是拆分后的子批次）。

此外，针对 `DictionaryArray` 的网络传输，`FlightDataEncoderBuilder` 提供 `DictionaryHandling` 策略：默认采用 `Hydrate`（将字典展开后再传，兼容性最好、无需维护跨批次字典状态），但对低基数大表可切换为 `Resend`（保留字典编码直接传输），往往能把网络流量再省下 5× 到 10×！

---

## 5. 五大跨边界传输方案全景对比

| 传输方案 | 适用边界 | 反序列化开销 | 并行与吞吐形态 | 典型吞吐量级 | 代表性场景 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **JDBC / ODBC** | 跨网络 | 极高（逐行拆包 + 堆分配） | 单流串行 | 10～80 MB/s | 传统 OLTP 业务查询 |
| **gRPC + Protobuf** | 跨网络 | 较高（逐字段 Varint 解码） | 需自行分片 | 200～500 MB/s | 微服务常规小包 RPC |
| **Arrow Flight / Flight SQL** | 跨网络 | **无逐字段反序列化**（直传 IPC 帧） | **原生多端点并行流** | **数 GB/s ～ 跑满网卡** | 分布式 Shuffle、BI/数仓导出 |
| **Arrow IPC (`mmap`)** | 同机跨进程 / 文件 | **零**（按需缺页切片） | 多进程并发只读 | **内存带宽级（数十 GB/s）** | 本地 Spill（内存溢写）、Feather、AI 数据集 |
| **C Data Interface** | 同进程跨语言 | **绝对为零**（仅传 80B/72B 结构体） | 同进程直接零拷贝交接 | **微秒以内元数据交接** | Spark Comet/Auron JNI、PyArrow |

---

## 6. 性能收益与适用边界

这套三层传输体系正在重构整个数据与 AI 基础设施的互联方式：
- **数仓导出与 BI 加速**：Dremio、InfluxDB 3.0、ClickHouse、Apache Doris、StarRocks 等原生支持 Arrow Flight / Flight SQL（同时 Snowflake、BigQuery Storage Read API、Databricks Cloud Fetch 也通过自有 Arrow 结果协议与 ADBC——Arrow Database Connectivity 列式数据库连接标准——返回列式数据），客户端拉取千万行结果集的速度普遍比传统 JDBC 快 **10× 到 50×**。
- **跨语言混血架构零损耗**：你可以放心地用 Python 编排 AI 训练、用 Java 跑 Spark 调度、用 Rust 写核心向量化算子，三者通过 C Data Interface 与 Flight 零损耗无缝衔接。

同时也必须牢记以下 **适用边界与工程坑点**：
1. **不要用 Arrow Flight 替代普通微服务小包 RPC**：如果接口每次只查 1 个用户的昵称和头像，Schema 元数据和 IPC 帧头开销比业务数据本身还大，标准 gRPC + Protobuf 或 JSON 依然是最佳选择。Arrow Flight 只在批量表格传输（数千行到上亿行）时展现威力。
2. **IPC `mmap` 的生命周期契约**：使用 `mmap` 零拷贝读取 IPC 文件时，在所有进程释放对应 `Buffer` 之前，底层文件既不能被 **截断（truncate，会触发致命 `SIGBUS` 信号崩溃）**，也不能被 **原地覆写（会静默破坏正在读取的数据，违背 Rust `&[u8]` 不可变假设而触发 UB 即未定义行为——这也是 `Mmap::map` 为 `unsafe` 的原因）**。生产中应采用“写新文件 + 原子 `rename`”替代原地修改。
3. **FFI 跨语言导入绝不会自动校验！**：`arrow_array::ffi::from_ffi` 是一个 **`unsafe fn`**，它默认信任外部生产方并跳过全量数据校验（仅对未对齐缓冲做重对齐）。如果外部 C/Java/Python 来源不可信，导入后 **必须显式调用 `ArrayData::validate_full()`**（O(N) 校验偏移与 UTF-8，且仍无法防御外部传入的悬垂指针或错误长度）。

---

## 延伸阅读：对应源码入口

- Arrow IPC 读写与零拷贝解码：`arrow-ipc/src/writer.rs`（`IpcWriteOptions`、`IpcDataGenerator`、`DictionaryTracker`）、`arrow-ipc/src/reader.rs`（`FileDecoder`、`StreamDecoder`）
- C Data / Stream Interface：`arrow-schema/src/ffi.rs`（`FFI_ArrowSchema`）、`arrow-data/src/ffi.rs`（`FFI_ArrowArray`、`ArrayPrivateData`、`release_array`）、`arrow-array/src/ffi.rs`、`arrow-array/src/ffi_stream.rs`
- Arrow Flight 协议与流式编解码：`arrow-flight/src/arrow.flight.protocol.rs`、`arrow-flight/src/encode.rs`（`FlightDataEncoderBuilder`、`GRPC_TARGET_MAX_FLIGHT_SIZE_BYTES`）、`arrow-flight/src/decode.rs`
