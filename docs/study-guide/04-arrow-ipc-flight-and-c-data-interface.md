# 第 4 章：零拷贝 IPC、Arrow Flight 与 C Data Interface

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
