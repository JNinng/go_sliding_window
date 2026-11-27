# go_sliding_window

面向高频统计场景的滑动窗口计数器：无锁、零后台协程、可选分片摊薄多核写争用。窗口时长与桶粒度任意可配。

## 特性

- **墙钟分桶，零相位差**：桶边界锚定 Unix epoch，由 `now.UnixNano()` 直接推导，与实例创建时刻无关。任意实例（含不同粒度）的桶边界横向可比；无 ticker，结构上不可能丢 tick 漂移，天然自校准。
- **无锁写路径**：`closed.Load + word.Load + 单次 CAS`，无系统调用、零内存分配。
- **分片摊薄争用**：每个逻辑桶拆为 `shards` 个独立分片，写路径随机选片，把同一桶上的 CAS 争用摊薄到多条 cache line。
- **伪共享防护**：每分片独占一条 64B cache line（编译期尺寸断言 + 运行时 64B 对齐分配）。
- **惰性复用**：无后台协程、无清理锁。写路径发现分片过期时自助换版清零，读路径按版本过滤，长期无写入也能读到正确结果。
- **迟到写入防护**：goroutine 停顿或时钟回拨超过 window 的写入被丢弃且计入 `Dropped()`，可观测、不污染窗口。
- **回绕安全**：单分片计数上限 2^40，24 位版本号按半区间距离判别回绕，不产生永久不可用的分片。

## 安装

```
go get github.com/jninng/go_sliding_window
```

要求 Go >= 1.26。

## 快速开始

```go
package main

import (
	"fmt"
	"time"

	slw "github.com/jninng/go_sliding_window"
)

func main() {
	// 1s 窗口、8 桶（桶粒度 G=125ms）、16 分片
	w, err := slw.NewSharded(time.Second, 8, 16)
	if err != nil {
		panic(err)
	}
	defer w.Close()

	w.Inc() // 写路径：并发安全，热点方法

	fmt.Println(w.Sum())     // 最近 1s 的总计数（精确口径）
	fmt.Println(w.Rate())    // 平均速率，单位：次/秒
	fmt.Println(w.Dropped()) // 被丢弃的写入总数
}
```

单计数器（不分片）用 `slw.New(window, buckets)`，与 `NewSharded(..., 1)` 等价。

更多可运行示例见 [example/](./example/)：`cd example && go run .`。

## 读方法口径

设当前时刻落在下标 `cur` 的桶（进行中桶）内：

| 方法 | 统计区间 | 口径 |
| --- | --- | --- |
| `HeadCount` | `[(cur-1)G, curG)` 最近一个完整桶 | 精确，无相位偏差 |
| `Sum` | `[(cur-n)G, curG)` 最近 window | 精确，跨度恰为 window |
| `SumInclusive` | `[(cur-n+1)G, now)` 含进行中桶 | 系统性低估，换取新鲜度 |
| `Rate` | `Sum / window` | 精确平均，滞后 ≤ G |
| `Dropped` | 累计丢弃数 | 可观测性 |

精确口径只统计已完整走完的桶，从设计上消除读时刻相位偏差；代价是新鲜度损失最多一个桶粒度 G（确定性的，减小 G 可控）。实例创建后不足一个 window 时，`Sum`/`Rate` 相应偏低，随窗口走满自然收敛。

## 错误处理

参数校验返回哨兵错误，用 `errors.Is` 判别，不依赖错误文本：

```go
_, err := slw.New(time.Second, 7)
if errors.Is(err, slw.ErrInvalidBuckets) {
	// buckets 非 2 的整数次幂
}
```

| 哨兵 | 条件 |
| --- | --- |
| `ErrWindowNotPositive` | window <= 0 |
| `ErrInvalidBuckets` | buckets < 2 或非 2 的整数次幂 |
| `ErrWindowNotDivisible` | window 不能被 buckets 整除 |
| `ErrInvalidShards` | shards < 1 或非 2 的整数次幂 |
| `ErrGranularityTooSmall` | 桶粒度 < 1ns（防御分支，前述约束满足时不可达） |

## 分片选型

`shards` 应不小于并行写入的 goroutine 数，建议取 2 倍留余量：

- `shards` 不足时争用未消除，聚合吞吐可能**低于**单线程基线（每条 cache line 仍被多个核心争用）；
- `shards=1` 退化为单计数器，适合低并发或单协程写入；
- 代价：读路径（`Sum`/`SumInclusive`）与内存随 `shards` 线性增长——每桶 `shards×64B`，读开销为每分片一次原子 Load。

## 性能

i7-14700K（28 线程），1s/8 桶，`BenchmarkIncParallelShards` 实测聚合吞吐（M ops/s，同一次运行）：

| shards \ GOMAXPROCS | 1 | 2 | 4 | 8 | 16 | 28 | 32 | 64 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 134 | 58 | 58 | 56 | 35 | 29 | 29 | 28 |
| 2 | 98 | 69 | 63 | 57 | 27 | 22 | 21 | 21 |
| 4 | 97 | 81 | 82 | 84 | 55 | 46 | 45 | 45 |
| 8 | 97 | 91 | 107 | 121 | 100 | 84 | 84 | 84 |
| 16 | 97 | 100 | 139 | 180 | 175 | 159 | 160 | 159 |
| 32 | 96 | 104 | 164 | 250 | 291 | 302 | 303 | 303 |
| 64 | 96 | 108 | 178 | 300 | 397 | 498 | 497 | 496 |

- 争用崩塌：`shards=1`、`2` 的少数 cache line 被全部核心分抢，核越多吞吐越低；`shards=2` 高核端甚至低于 `shards=1`（每条 line 约 14 个核心分抢，另叠加选片成本）。
- 分片不足：`shards=4`、`8` 在 28 核端低于串行基线（97）——分片数必须盖过并行写入线程数。
- 近线性扩展：`shards=64` 在 28 核满载达 498，约 5 倍于串行基线；GOMAXPROCS=32/64 为超订阅（超过 28 逻辑核），各档位与 28 持平。

内存每桶 `shards×64B`（8 桶 × 64 分片约 32KB）；读路径（`Sum`）开销随 `shards` 线性增加，监控为低频路径，通常可忽略。

复现：

```
go test -run '^$' -bench 'BenchmarkIncParallelShards' -cpu=1,2,4,8,16,28,32,64 -benchmem
```

## License

[MIT](./LICENSE)
