# 第 2 章：SIMD 与向量化计算内核——如何榨干现代 CPU 的缓存带宽与流水线

第 1 章我们把数据按列整齐、对齐地排进了内存。但这只是上半场。下半场的灵魂问题是：**同样是对 1000 万行数据做过滤、加法、聚合和排序，为什么 `arrow-rs` 的计算内核能比朴素手写循环快 10 倍甚至 50 倍？**

答案并不神秘，也没有黑魔法。现代超标量 CPU（单周期可并行发射多条指令的处理器）是一台极度挑食的性能怪兽——它有三大核心引擎：**SIMD 向量单元**、**深度指令流水线（分支预测）** 和 **多级高速缓存**。写一个“逻辑正确”的算子只需 10 分钟，但写一个能让这三大引擎同时跑满的算子，必须围绕四条铁律做极致设计：

1. **消灭热循环里的条件分支**（特别是空值检查和短路逻辑）；
2. **用干净的连续切片“讨好”LLVM 自动向量化**，而不是盲目手写脆弱的平台汇编；
3. **根据数据分布（如选择率、LIMIT 比例）自适应切换算法**；
4. **在多列排序等场景敢于做“列转行”的反向工程妥协**。

本章我们将完整剖析 `arrow-arith`、`arrow-select`、`arrow-ord` 和 `arrow-row` 四个核心计算 crate 的内部机制，带你一步步看清每一条指令级优化背后的硬件直觉。

---

## 1. 前置背景知识：SIMD、分支预测与算子执行模型

在拆解具体内核前，先用最直观的方式补齐三个微架构基础概念。

### 1.1 SIMD：CPU 里的“多车道并行收银台”

常规的 CPU 算术指令叫做 **标量指令（SISD，Single Instruction, Single Data）**：一条 `ADD` 指令把两个 32 位整数相加，算出 1 个结果。

而过去二十年里，几乎所有主流服务器与桌面 CPU 都配备了宽大的 **向量寄存器（Vector Register）**，支持 **SIMD（Single Instruction, Multiple Data，单指令多数据）**：
- **ARM NEON / x86 SSE（Streaming SIMD Extensions，x86 128 位向量指令集）**：128 位宽，一条指令同时处理 **4 个 `i32`/`f32`** 或 **2 个 `i64`/`f64`**；
- **x86 AVX2**：256 位宽，一条指令同时处理 **8 个 `i32`/`f32`** 或 **4 个 `i64`/`f64`**；
- **x86 AVX-512**：512 位宽，一条指令同时处理 **16 个 `i32`/`f32`** 或 **8 个 `i64`/`f64`**。

```text
标量加法 (SISD，耗时 8 条指令):
  a[0]+b[0] -> c[0],  a[1]+b[1] -> c[1], ...,  a[7]+b[7] -> c[7]

SIMD 向量加法 (AVX2 256-bit，仅 1 条指令完成 8 次 i32 加法！):
  YMM0: [ a[0] | a[1] | a[2] | a[3] | a[4] | a[5] | a[6] | a[7] ]
      + [ b[0] | b[1] | b[2] | b[3] | b[4] | b[5] | b[6] | b[7] ]
  ----------------------------------------------------------------
  YMM2: [ c[0] | c[1] | c[2] | c[3] | c[4] | c[5] | c[6] | c[7] ]
```

> **图注**：`YMM0`、`YMM2` 是 x86 AVX2 架构下的 256 位宽向量寄存器名称。

算一笔简单的吞吐账：在一颗 3 GHz 的现代 CPU 核心上，配合双发射 AVX2 向量单元，理论峰值每秒可执行超过 **480 亿次** `i32` 加法（对应约 192 GB/s 的数据吞吐）——这已经远远超过了单核能分到的内存带宽（约 20~40 GB/s）！换句话说，**一旦成功触发 SIMD，简单算术和过滤算子就会从“CPU 算不过来（Compute-Bound）”彻底变成“内存喂不过来（Memory-Bandwidth-Bound）”**，达到了物理硬件的理论天花板。

### 1.2 分支预测失败（Branch Misprediction）：流水线的急刹车

现代 CPU 执行一条指令并不是一步到位，而是像汽车装配厂一样拆成 **15~20 个流水线阶段**（取指、译码、重命名、发射、执行、写回），同一时刻流水线里并行塞着上百条处于不同阶段的指令。

当流水线遇到一条 `if (cond)` 条件分支时，真正的 `cond` 结果可能要等 10 个周期后才能算出来。CPU 不可能原地傻等，于是内置了 **分支预测器（Branch Predictor）**，提前猜一边（比如猜 `true`），然后把 `true` 分支后面的几十条指令全都提前拉进流水线开始预执行。

- **如果猜对了**（例如 99.9% 的数据都走同一边）：流水线丝滑如水，几乎零额外开销；
- **如果猜错了**（例如数据里随机混着 20% 到 50% 的空值或随机过滤命中）：CPU 必须拉响急刹车，**把流水线里已经算到一半的所有推测指令全部清空作废**，重新从另一条分支取指，单次惩罚高达 **15 到 20 个时钟周期**！

算一笔账：对 1000 万行数据做循环，如果每行有 50% 概率分支预测失败，光“急刹车重来”就会白白烧掉 `5,000,000 × 18 周期 = 90,000,000 周期`（在 3 GHz CPU 上整整浪费 **30 毫秒**），而同样 1000 万个 `i32`（两列读 + 一列写共 120 MB 内存流量，按单核 20 到 40 GB/s 计）用无分支 SIMD 做加法本身只需要约 **3 到 6 毫秒**！

### 1.3 火山模型 vs 向量化执行 vs JIT（即时编译）代码生成

在数据库历史上，查询执行引擎演化出了三条代表性路线：

```text
路线一：火山模型 (Volcano / 逐行拉取)
  [SUM] <-- next() 每次 1 行 -- [WHERE] <-- 1 行 -- [SCAN]
  痛点：1000 万行触发 3000 万次虚函数调用与空值分支，指令吞吐极低

路线二：向量化执行 (Vectorized，如 X100 / arrow-rs / DataFusion / Velox)
  [SUM] <-- 每次 1 个 RecordBatch (4096~8192 行) -- [WHERE] <-- [SCAN]
  优势：调用开销摊薄数千倍，工作集驻留 L2 Cache，吃满 SIMD

路线三：JIT 代码生成 (Codegen，如 HyPer / Spark Tungsten)
  运行时把 SQL 算子链编译成紧密机器码，消除虚函数调用
  权衡：编译有延迟，调试困难，复杂算子工程维护成本高
```

`arrow-rs` 正是第三代 **向量化执行模型** 的典范：算子之间每次传递一个包含数千行的 `RecordBatch`，每个计算内核都在连续对齐的数组缓冲区上以紧密循环运行，把框架调度开销压低到 0.1% 以下。

---

## 2. 秘诀一：无分支算术与空值分离（`arrow-arith`）

假设要计算两列可空整数相加 `a + b`。按照 SQL 三值逻辑（Three-Valued Logic，含 True / False / NULL 三种真值），只要 `a[i]` 为 NULL 或 `b[i]` 为 NULL，结果 `c[i]` 就必须是 NULL。

### 反面教材：把空值判断塞进算术循环

新手最容易写出如下代码：

```rust
for i in 0..len {
    if a.is_valid(i) && b.is_valid(i) {
        out.push(Some(a.value(i) + b.value(i)));
    } else {
        out.push(None);
    }
}
```

这段代码同时踩中了两个硬件大忌：
1. 每次迭代都要查两遍位图、做一次 `if` 分支判断，随机空值直接打爆分支预测器；
2. 循环体里既有条件分支又有动态变长 `push`，LLVM 编译器彻底放弃自动向量化，老老实实生成标量逐行代码。

### `arrow-arith::arity::binary` 的“双轨解耦”解法

`arrow-arith` 的做法极其反直觉，却把硬件特性利用到了极致——**算空值归算空值，算数值归算数值，两条道彻底解耦**：

```text
列 A 数值: [ 10 | ???? | 30 | 40 ]    A 位图: [ 1 | 0 | 1 | 1 ]
列 B 数值: [  5 |   6  | ?? |  8 ]    B 位图: [ 1 | 1 | 0 | 1 ]
             |     |     |     |                |   |   |   |
    阶段 2: 无分支 SIMD 整块加法         阶段 1: NullBuffer::union
    (无 if! 空值槽位照加不误!)           (64位/SIMD 按位与 AND)
             v     v     v     v                v   v   v   v
结果数值:  [ 15 | 垃圾 | 垃圾| 48 ]   结果位图: [ 1 | 0 | 0 | 1 ]
```

拆解这两个阶段：
- **阶段 1（空值传播）**：调用 `NullBuffer::union(a.logical_nulls().as_ref(), b.logical_nulls().as_ref())`。如果两边都没空值，直接返回 `None`（零开销）；如果只有一边有空值，直接 O(1) 克隆其 `NullBuffer`；如果两边都有空值，对两个底层位图做按位与（`&`），一条 64 位整数指令一次合并 64 行的空值状态，100 万行只需 ~15,625 次按位与（耗时仅几十微秒）。
- **阶段 2（无分支纯数值计算）**：直接对底层连续切片 `a.values()` 和 `b.values()` 做 `.iter().zip().map(|(l, r)| op(*l, *r)).collect()`。因为输入是连续对齐的定长切片、迭代器满足 `TrustedLen`（Rust 迭代器契约，承诺精确长度以便一次性分配输出 `Vec` 容量、无扩容重分配）、且循环体内部 **没有任何 `if` 分支**，LLVM 后端会自动将其向量化为 AVX2 / AVX-512 / NEON 指令！

对于 NULL 槽位里算出来的“垃圾值”，由于结果位图对应比特已经被按位与成了 `0`，下游所有算子都会将其视作 NULL 忽略。**多算几个无害的垃圾值，换来消灭 100 万次分支预测和 8×~16× 的 SIMD 并行吞吐，这笔买卖划算到极致！**

### 两个关键边界：溢出检查/可失败运算、原地覆写与聚合累加

1. **有溢出或除零风险的运算须走 `try_binary`**：
   无分支盲算有一个前提：`op(l, r)` 对任意位模式都不能失败或崩溃。**浮点运算**、**回绕整数运算（`add_wrapping`/`sub_wrapping`/`mul_wrapping`）** 以及直接调用 `arity::binary` 均走无分支全槽盲算；但 **默认整数算术内核 `arrow_arith::numeric::add`/`sub`/`mul` 是带溢出检查的（Checked）**，与整数除法 `div`、取模 `rem`（Rust 整数除零或 `MIN / -1` 会 panic，而 NULL 对应的数值槽位里常常默认填 0）一样，遇到含空值数组时必须走 `try_binary` 路径，跳过空值槽位以防空值槽里的脏数据误报溢出或除零！
2. **链式表达式的零分配复用（`binary_mut`）**：
   对于 `(a + b) * c - d` 这类链式算术表达式，如果每一步都新分配一块结果内存，带宽会被中间缓冲区吃掉一半。`arrow-arith` 的 `binary_mut` 会检查左操作数 `a` 底层 `Buffer` 的 `Arc` 引用计数是否为 `1`（独占所有权且为 `Deallocation::Standard`）：若满足，直接原地覆写结果零分配；若底层缓冲仍被共享，则直接返回 `Err(a)` 把原数组完整退回给调用方，由调用方决定是否回退到新分配路径。
3. **向量化聚合（`sum` / `min` / `max`）的浮点陷阱**：
   对整数列求和（`sum`）可直接连续累加触发 SIMD；但 IEEE 754（计算机浮点数国际通用标准）**浮点数加法不满足结合律**（`(a + b) + c` 与 `a + (b + c)` 存在舍入差异），LLVM 默认不敢把单个浮点累加器自动向量化。为此 `arrow-arith::aggregate` 采用 **多路独立累加器（如 64 槽固定小数组块累加）** 或显式分块归约，把数据依赖链拆成多条并行流水线，同时兼顾空值位图分块掩码清零，让浮点求和也能跑满 SIMD！

---

## 3. 秘诀二：LLVM 自动向量化、编译标志与显式位块优化

很多工程师误以为 `arrow-rs` 源码里塞满了晦涩难懂的 `_mm256_add_epi32` 这类平台专用 SIMD 内联函数（Intrinsics）。实际上恰恰相反：**`arrow-rs` 在算术与比较内核中极少手写平台相关的 SIMD 汇编，而是坚持“布局讨好编译器”策略。**

> **极其关键的生产编译提示**：默认 `cargo build --release` 在 `x86_64` 平台上为了兼容二十年前的老 CPU，只启用 **SSE2（128 位）**，且 `arrow-rs` 默认不做运行时动态指令集分发！要想在生产服务器真正释放 **AVX2（256 位）或 AVX-512（512 位）** 的 2× 到 4× 额外加速，编译时务必显式传入 `RUSTFLAGS="-C target-cpu=native"`（或指定目标集群的最低基线如 `-C target-cpu=x86-64-v3`）。

为什么 `arrow-rs` 坚持自动向量化而非手写汇编？
1. **跨架构可移植性**：今天云原生集群既有 Intel/AMD 的 x86_64（AVX2 / AVX-512），也有 AWS Graviton / Apple Silicon 的 ARM64（NEON / SVE，其中 SVE 是 ARM 新一代可变宽向量指令集），还有 WebAssembly（wasm32）。手写汇编意味着每个算子都要维护 3 到 4 套极易出错的 `#[cfg(target_arch)]` 分支；
2. **Rust + LLVM 的强别名保证**：C/C++ 里指针可能互相重叠（Aliasing），编译器经常不敢自动向量化；而 Rust 的借用规则在编译期向 LLVM 保证了 `&[T]` 与 `&mut [T]` 绝对不重叠（即 `noalias` 优化属性），只要循环满足“连续切片 + 无分支 + 定长步长”，LLVM 自动生成的 SIMD 机器码往往和专家手写汇编不相上下。

回顾第 1 章我们看到的 `Buffer` 存裸指针 `ptr` 而非 `offset`，以及本章后面的“按位与 `&` 代替短路 `&&`”，全都是为了扫除阻碍 LLVM 自动向量化的绊脚石。

而在 **位图扫描与布尔掩码** 等难以被通用自动向量化覆盖的关键路径上，`arrow-rs` 会做显式的底层位块优化：
- 每次按 **64 位整数（`u64` 块）** 批量读取位图；
- 遇到 `word == 0`（连续 64 行全部为 `false` / NULL）：**一步跳过 64 行**；
- 遇到 `word == u64::MAX`（连续 64 行全部为 `true` / 有效）：**直接整块 `memcpy`**；
- 遇到混合块：利用 CPU 硬件指令 **`tzcnt`（`u64::trailing_zeros()`，尾随零计数）** 一步定位下一个为 `1` 的比特位，并用 `word &= word - 1` 清除最低位的 `1`，跳过中间所有 `0` 比特！

---

## 4. 秘诀三：自适应选择算子——`filter`、`take` 与 `interleave`

在 SQL 执行计划里，除了算术聚合，最耗时的三类数据搬运内核都在 `arrow-select` 中：`filter`（`WHERE` 过滤）、`take`（按行号重排）和 `interleave`（多批次归并）。

### 4.1 `arrow-select::filter`：按选择率自适应切换的四档变速箱

执行 `WHERE` 条件后，引擎会得到一个 `BooleanArray` 谓词掩码，接下来需要用 `filter(array, &predicate)` 挑出命中的行。`arrow-select/src/filter.rs` 设计了三层精密优化：

**第一层：空值归一化（`prep_null_mask_filter`）**。
SQL 语义规定 `WHERE NULL` 视同 `false`。在进入过滤前，`filter` 先对 `predicate.values()` 和 `predicate.nulls()` 做一次按位与，得到绝对无空值的纯 `BooleanBuffer`。

**第二层：基于选择率（Selectivity）的四档自适应策略（`IterationStrategy`）**。
先用 `popcnt` 统计掩码中 `true` 的个数 `filter_count`，算出选择率 `selectivity = filter_count / filter_length`，然后对照经验阈值 `FILTER_SLICES_SELECTIVITY_THRESHOLD = 0.8`（源自 ACM 论文研究）自动挂挡：

```text
selectivity == 0%   ---> IterationStrategy::None
                         直接返回空数组，零拷贝零循环！

selectivity == 100% ---> IterationStrategy::All
                         直接 O(1) 零拷贝 Clone 原数组，不搬运任何字节！

selectivity > 80%   ---> IterationStrategy::SlicesIterator (高选择率)
                         合并连续 true 区间为 (start, end)，
                         用大块 memcpy (extend_from_slice) 成片搬运！

selectivity <= 80%  ---> IterationStrategy::IndexIterator (中低选择率)
                         用 64-bit 块 + tzcnt 指令跳到每个 1 bit，
                         跳过整段全 0 字节，直接按稀疏下标收集！
```

**第三层：宽表多列复用过滤计划（`FilterBuilder::optimize` 与 `filter_record_batch`）**。
如果一张 `RecordBatch` 有 50 列，朴素调用 50 次 `filter(col_k, &predicate)`，同一张布尔位图就会被重复扫描 50 遍！使用 `FilterBuilder::new(&predicate).optimize().build()`（`filter_record_batch` 内部已自动开启此优化）时，它会预先把位图物化为 `IterationStrategy::Slices(Vec<(usize, usize)>)` 或 `IterationStrategy::Indices(Vec<usize>)`，让 50 列共享同一份已解析好的过滤计划，省去 49 次位图扫描。

### 4.2 `arrow-select::take`：无分支越界检查与常量泛型消除

排序（`ORDER BY`）和哈希连接（`HASH JOIN`）都不会在计算过程中反复搬运几十列的宽表，而是先算出最终行号数组 `indices: UInt32Array`（例如 `[42, 7, 109, 3, ...]`），最后统一对每列调用 `take(column, &indices)` 重排组装。

`arrow-select/src/take.rs` 中藏着两招极具启发性的 Rust/LLVM 技巧：

1. **用按位与 `&` 代替短路 `&&` 的向量化越界检查（`check_bounds`）**：
   当开启 `TakeOptions { check_bounds: true }`（默认 `false`，越界会在安全索引时 panic）需要返回 `Err` 而非 panic 时，必须检查所有下标都在 `[0, len)` 范围内。如果写 `indices.iter().all(|&i| i >= 0 && i < len)`，因为 `&&` 和 `.all()` 存在短路早退条件分支，LLVM 无法向量化。
   `arrow-rs` 改为写：
   `indices.values().iter().fold(true, |ok, &i| ok & (i >= 0) & (i < len))`
   用无分支按位与 `&` 一口气用 SIMD 扫完整个数组！正常情况下 99.99% 的输入都合法，整段检查跑得飞快；只有最终结果为 `false` 时，才进入慢路径排查究竟是 NULL 槽位里的脏索引还是真的越界。
2. **编译期常量泛型消除边界检查（`const VALIDATE_INDICES: bool`）**：
   核心函数 `take_native<T, I, const VALIDATE_INDICES: bool>` 故意标记了 `#[inline(never)]`（防止过度内联撑爆 CPU 一级指令缓存 L1i），并在 `VALIDATE_INDICES == false` 分支使用 `values.get_unchecked(index)`。由于 `VALIDATE_INDICES` 是编译期常量，编译器会为 `VALIDATE_INDICES = false` 生成完全无边界检查的极紧凑机器码——当调用方已经做过统一边界校验（如 `take_arrays_unchecked`）时，热循环里彻底消灭越界检查分支。

### 4.3 `arrow-select::interleave`：多路归并的利器

`take` 只能从 **单个数组** 中按行号重排；而在分布式排序的 **K 路归并（SortPreservingMerge）** 或 **多批次 Hash Join 探查输出** 中，我们需要同时从 `N` 个 `RecordBatch` 中交错拼出一个新批次——输入下标是一组二元组 `indices: &[(batch_idx, row_idx)]`（例如 `[(0, 5), (2, 1), (0, 6), (1, 9)]`）。

如果热循环里每次都通过 `&dyn Array` 做动态分发（vtable 虚函数表查找）去读第 `batch_idx` 个数组，性能会大幅下降。`arrow-select/src/interleave.rs` 的优化非常干净：**在进入循环前，一次性把所有 `N` 个输入数组向下转型（downcast）为具体切片，并预先抽取出 `Vec<Option<(&[u8], usize)>>` 空值位图切片表**。热循环中只剩下 O(1) 的数组查表和单次位读取，彻底消灭虚函数调用。

---

## 5. 秘诀四：多列排序、Top-K 堆排与 `arrow-row` 反向妥协

排序（`ORDER BY col1 ASC, col2 DESC, col3 ASC LIMIT K`）是分析引擎中最吃 CPU 的算子之一。`arrow-ord` 和 `arrow-row` 联手用四层优化把排序性能推向了极致。

### 5.1 空值前置分区（`partition_validity`）

对单列排序时，如果每比较两个元素都要先检查 `a.is_null()`、`b.is_null()` 再看 `nulls_first` 配置，比较器里充满分支，效率极低。

`arrow-ord/src/sort.rs` 的解法极其干脆：
1. 在排序开始前，调用 `partition_validity` 利用 `BooleanBuffer::set_indices_u32()` 一次性把所有行号拆成两组：**非空行号 `valid_indices`** 和 **空值行号 `null_indices`**；
2. 排序算法 **只对 `valid_indices` 排序**——比较器里完全不需要检查空值，纯比数值！
3. 排完序后，直接按 `SortOptions.nulls_first` 把 `null_indices` 整体拼在头部或尾部。

### 5.2 小 Top-K 堆排特化与 2~5 列常量泛型展开

在 `lexsort_to_indices(columns, limit)` 中，`arrow-ord` 针对真实 SQL 的常见形态做了两项精准特化：
- **小 Top-K 切换堆排序**：当 SQL 带有 `LIMIT` 且 **`limit <= row_count / 10`**（例如从 100 万行里取前 100 名）时，算法放弃 `O(N log N)` 的全量排序，自动切换到基于二叉堆的 `lexsort_topk_fixed`，将时间复杂度骤降至 **`O(N log K)`**，同时省去为 100 万行分配全量下标数组并打乱的开销！
- **2～5 列常量泛型展开**：生产环境绝大多数多列 `ORDER BY` 只有 2 到 5 个排序键。`lexsort_to_indices` 显式用 `match columns.len()` 分发到 `sort_fixed_column::<2..5>` 和 `lexsort_topk_fixed::<2..5>`，让 LLVM 把内层多列循环完全展开（Loop Unrolling）并内联每一列的比较逻辑。

### 5.3 多列大排序的杀手锏：`arrow-row`（可按字节序比较的紧凑行格式）

尽管 `sort_fixed_column` 做了循环展开，但当你要对 1000 万行数据执行 `ORDER BY city, age DESC, score ASC`（无小 LIMIT）时，纯列式比较依然会撞上一堵物理高墙——**跨列缓存抖动（Cache Thrashing）**。

原因很简单：快速排序或归并排序在每次比较第 `i` 行和第 `j` 行时，CPU 必须先跳到 `city` 列的第 `i`/`j` 处，再跳到 `age` 列的第 `i`/`j` 处，再跳到 `score` 列的第 `i`/`j` 处——**单次比较触发多达 6 次随机缓存行缺失！**

为此，`arrow-rs` 专门打造了 **`arrow-row` crate（`RowConverter`）**，做了一个充满工程智慧的“反向妥协”：**临时把参与排序的那几列，编码成一种“可直接按无符号字节序做 `memcmp`（连续内存逐字节比较）的紧凑行格式”！**

它是如何做到让任意类型（负数、浮点数、降序、NULLS FIRST/LAST、变长字符串）全部都能直接按无符号字节 `memcmp` 比较的？原理极其精妙：
- **空值前缀字节**：非空值固定前缀 `0x01`，NULL 则按 `SortOptions.nulls_first` 编为 `0x00`（`NULLS FIRST`）或 `0xFF`（`NULLS LAST`），且该空值哨兵不受 `DESC` 反转影响；
- **有符号整数（如 `i64`）**：先转为大端序（Big-Endian，高位在前），再把最高位符号位取反（`val ^ (1 << 63)`）！这样最小的负数 `i64::MIN` 变成 `0x0000...`，`0` 变成 `0x8000...`，`i64::MAX` 变成 `0xFFFF...`，直接按无符号字节序排就和数学大小完全一致；
- **IEEE 754 浮点数（`f64`）**：采用与 Rust 标准库 `f64::total_cmp` 相同的 IEEE totalOrder 位变换（正数仅翻转符号位，负数翻转全部 64 位，保留 `-0.0 < +0.0` 及 NaN payload 的全序关系），再转大端序即可直接字节比较；
- **降序（`DESC`）**：把编码后的值字节按位取反（`!byte`），升序 `memcmp` 瞬间变成降序比较！
- **变长字符串**：空串用 `EMPTY_SENTINEL = 0x01`，非空串用 `NON_EMPTY_SENTINEL = 0x02` 开头，随后按固定块（`BLOCK_SIZE = 32` 字节，短串按 8 字节微块 `MINI_BLOCK_SIZE` 切分）编码，满块尾部附 `0xFF` 延续标记，末尾块补 0 并附实际长度字节，彻底避免内嵌 `\0` 干扰列边界。

```text
列式多列输入: (city="NY", age=25 DESC, score=98.5 ASC)
       |
       |  RowConverter::convert_columns() 一次性顺序扫描编码
       v
紧凑行: [0x02,'N','Y',.., 0x01,!(BE(25^sign)), 0x01,BE_f64(98.5)]
       |
       |  全量排序：仅做连续 memcmp 字节比较，零跨列随机跳转！
       v
排序行号 indices: [42, 7, 109, ...] -> take 还原为列式 RecordBatch
```

虽然多了一步 `O(N)` 的顺序行编码开销，但顺序扫描列数据对缓存极度友好；而随后的 `O(N log N)` 次比较全部退化为单次连续内存 `memcmp`，在 3 列以上的大规模排序和 `GROUP BY` 哈希键构建中，**`arrow-row` 往往能带来 3× 到 10× 的整体加速**！这也是 Apache DataFusion 在 Sort 和 Hash Aggregation 算子中全面采用 `arrow-row` 的根本原因。

---

## 6. 端到端走查：执行 `WHERE amount > 100 AND status = 200` 发生了什么？

为了把本章所有机制串成一条真实流水线，我们追踪一个包含 **8192 行**、10 列的 `RecordBatch` 执行上述过滤条件的全过程：

1. **向量化比较（`arrow-cmp` / `arrow-ord::cmp`）**：
   - 计算 `amount > 100.0`：在 8192 个连续 `f64`（正好 64 KB，稳稳装进 L2 缓存）上无分支执行 SIMD 比较，每条 AVX2 指令产出 4 个比较结果，用位打包指令写入仅 **1 KB**（`8192 ÷ 8` 字节）的 `BooleanBuffer` `m1`；若 `amount` 有 `NullBuffer`，直接复制引用。
   - 计算 `status = 200`：同理在 `Int32Array`（32 KB）上用 AVX2 一次比较 8 个 `i32`，产出 1 KB 的 `m2`。
2. **布尔掩码合并（`arrow-arith::boolean::and_kleene`）**：
   - 使用 SQL 标准三值逻辑（Kleene 3VL 克莱尼三值逻辑：`false AND NULL = false`，`true AND NULL = NULL`，区别于普通 `and` 只要有一边 NULL 就得 NULL），对 `m1` 和 `m2` 的底层 1 KB 位图按 64 位整数块做位运算（仅需百余次 `u64` 指令，耗时在百纳秒级），得到最终 `BooleanArray` 掩码 `pred`。
3. **空值归一化与策略选择（`arrow-select::filter`）**：
   - 调用 `prep_null_mask_filter(&pred)` 将 NULL 转为 `false`；
   - `popcnt` 统计出命中 800 行（保留率 `800 ÷ 8192 ≈ 9.8% ≤ 80%`）；
   - 因需过滤整张 10 列 `RecordBatch`，`filter_record_batch`（内部调用 `FilterBuilder::optimize()`）将稀疏位图用 `tzcnt` 预先物化为包含 800 个 `usize` 下标的 `IterationStrategy::Indices`（仅 6.4 KB）。
4. **10 列批量过滤**：
   - 对 8 个数值列：按 800 个下标顺序读取并写入新 `ScalarBuffer`；
   - 对 2 个 `StringViewArray` 列：仅拷贝 800 个 16 字节 `u128` 视图（12.8 KB），底层外部字符串 `Arc<[Buffer]>` **零字节拷贝**直接共享（若长期缓存或与多批合并，可按需调用 `gc()` 或 `BatchCoalescer` 压缩释放旧缓冲）！

整批 8192 行、10 列的完整过滤过程几乎全部在 L1/L2 缓存内闭环完成，总耗时通常在 **几十微秒级别**。

---

## 7. 性能收益与适用边界总结

| 计算内核 | 核心瓶颈 | `arrow-rs` 优化机制 | 适用边界与注意事项 |
| :--- | :--- | :--- | :--- |
| `arrow-arith::arity::binary` | 循环判空打断 SIMD | 空值位图按位与 + 数值无分支盲算 + `binary_mut` 原地复用 | 默认整数 `add`/`sub`/`mul` 与除法须走 `try_binary` 防溢出/除零 |
| `arrow-select::filter` | 逐行分支与多列重复扫位图 | `None`/`All`/`Slices`(>80%)/`Index`(≤80%) 四档自适应 + `FilterBuilder::optimize` | 单列过滤无需 `optimize()`，多列过滤用 `filter_record_batch` 自动复用 |
| `arrow-select::take` | 越界检查与随机访存延迟 | 按位与 `&` 向量化越界检查 + `const VALIDATE_INDICES` 编译期消除 | 索引完全乱序且工作集远超 L3 Cache 时受限于 DRAM 随机延迟 |
| `arrow-select::interleave` | 多数组动态分发开销 | 预提取 downcast 切片与位图切片表，热循环零虚函数调用 | 适合 K 路归并和多批次 Join 拼装 |
| `arrow-ord` / `arrow-row` | 多列比较缓存抖动与全量排序 | 空值分离、Top-K 堆排（≤10%）、2～5 列常量展开、`arrow-row` 字节行 `memcmp` | 单列直接用 `arrow-ord`；多列大排序/Hash 键优先用 `arrow-row` |

---

## 延伸阅读：对应源码入口

- 无分支算术与聚合内核：`arrow-arith/src/arity.rs`（`unary`、`binary`、`binary_mut`、`try_binary`）、`arrow-arith/src/numeric.rs`、`arrow-arith/src/aggregate.rs`
- 自适应过滤、按下标取数与交错重排：`arrow-select/src/filter.rs`、`arrow-select/src/take.rs`、`arrow-select/src/interleave.rs`
- 排序、Top-K 与行编码：`arrow-ord/src/sort.rs`、`arrow-row/src/lib.rs`、`arrow-row/src/variable.rs`
