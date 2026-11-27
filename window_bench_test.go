package go_sliding_window

import (
	"fmt"
	"testing"
	"time"
)

// 梯度基准：展示分片数对写路径吞吐的收益曲线。
//
// 推荐运行方式（-cpu 梯度须覆盖到机器满核，否则看不到高核端的形态）：
//
//	go test -run '^$' -bench 'BenchmarkIncParallelShards' -cpu=1,4,8,<GOMAXPROCS> -benchmem
//
// 预期形态（i7-14700K 28 线程实测）：shards=1 聚合吞吐随 GOMAXPROCS
// 单调崩塌（单条 cache line 的 CAS 争用，2 核即腰斩，28 核降至单线程
// 的约 1/4）；shards < GOMAXPROCS 争用未消除，聚合吞吐可低于串行基线
// （shards=4@28 线程约为单线程的 1/2）；shards >= 2×GOMAXPROCS 后争用
// 消除，聚合吞吐近线性扩展，显著超越串行水平（shards=64@28 线程约为
// 单线程的 5 倍）。

// BenchmarkTimeNow 单独测量 time.Now() 的开销，作为 Inc 成本的对照基线：
// Inc 的额外开销 = BenchmarkInc - BenchmarkTimeNow。
func BenchmarkTimeNow(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = time.Now()
	}
}

// newBenchWindow 构造指定分片数的基准实例。
func newBenchWindow(b *testing.B, shards int) *Window {
	b.Helper()
	w, err := NewSharded(time.Second, 8, shards)
	if err != nil {
		b.Fatal(err)
	}
	return w
}

// BenchmarkInc 串行写路径基线（单计数器）。
func BenchmarkInc(b *testing.B) {
	w := newBenchWindow(b, 1)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		w.Inc()
	}
}

// BenchmarkIncShards 串行写路径分片梯度（分片本身不改变串行性能，
// 用于暴露 rand 选片的固定开销）。
func BenchmarkIncShards(b *testing.B) {
	for _, shards := range []int{1, 2, 4, 8, 16, 32, 64} {
		b.Run(fmt.Sprintf("shards=%d", shards), func(b *testing.B) {
			w := newBenchWindow(b, shards)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				w.Inc()
			}
		})
	}
}

// BenchmarkIncParallelShards 并行写路径分片梯度，核心收益曲线。
func BenchmarkIncParallelShards(b *testing.B) {
	for _, shards := range []int{1, 2, 4, 8, 16, 32, 64} {
		b.Run(fmt.Sprintf("shards=%d", shards), func(b *testing.B) {
			w := newBenchWindow(b, shards)
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					w.Inc()
				}
			})
		})
	}
}

// BenchmarkSumShards 读路径随分片数的开销梯度（低频路径）。
func BenchmarkSumShards(b *testing.B) {
		for _, shards := range []int{1, 2, 4, 8, 16, 32, 64} {
		b.Run(fmt.Sprintf("shards=%d", shards), func(b *testing.B) {
			w := newBenchWindow(b, shards)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_ = w.Sum()
			}
		})
	}
}
