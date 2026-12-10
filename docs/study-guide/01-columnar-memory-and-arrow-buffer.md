# 第 1 章：列式内存布局、`Buffer` 与 `ArrayData` 内核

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
