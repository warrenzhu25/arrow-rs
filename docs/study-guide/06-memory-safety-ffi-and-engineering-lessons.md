# 第 6 章：内存安全边界、FFI 生命周期与系统工程启示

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
