# 第 3 章：向量化计算内核、SIMD 与选择算子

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
