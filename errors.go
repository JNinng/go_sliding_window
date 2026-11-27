package go_sliding_window

import "errors"

// New/NewSharded 参数校验失败的哨兵错误。
var (
	// ErrWindowNotPositive 表示 window <= 0。
	ErrWindowNotPositive = errors.New("slidingwindow: window must be positive")

	// ErrInvalidBuckets 表示 buckets < 2 或不是 2 的整数次幂。
	ErrInvalidBuckets = errors.New("slidingwindow: buckets must be >= 2 and a power of two")

	// ErrWindowNotDivisible 表示 window 不能被 buckets 整除。
	ErrWindowNotDivisible = errors.New("slidingwindow: window must be divisible by buckets")

	// ErrInvalidShards 表示 shards < 1 或不是 2 的整数次幂。
	ErrInvalidShards = errors.New("slidingwindow: shards must be >= 1 and a power of two")

	// ErrGranularityTooSmall 表示推导出的桶粒度小于 1ns。防御性分支，
	// 前述约束满足时不可达。
	ErrGranularityTooSmall = errors.New("slidingwindow: bucket granularity is less than 1ns")
)
