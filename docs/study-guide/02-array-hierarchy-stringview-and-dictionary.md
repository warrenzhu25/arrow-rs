# 第 2 章：数组类型体系、`StringView` 与字典编码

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
