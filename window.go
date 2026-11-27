package go_sliding_window

import (
	"math/bits"
	"math/rand/v2"
	"sync/atomic"
	"time"
	"unsafe"
)

// cacheLineSize 是目标平台的 cache line 尺寸（x86-64/ARM64 均为 64B）。
const cacheLineSize = 64

const (
	countBits   = 40 // 打包字中计数的位宽
	versionBits = 24 // 打包字中版本的位宽

	countMask   = uint64(1)<<countBits - 1
	versionMask = uint64(1)<<versionBits - 1
	versionHalf = uint64(1) << (versionBits - 1) // 版本回绕判别的半区间
)

// shard 是一个计数分片，独占一条 cache line。
// word 打包 [version:24 | count:40]：version 是该分片当前承载的环轮转
// 代数对 2^24 取模，count 是该代内的计数。
type shard struct {
	word atomic.Uint64
	_    [cacheLineSize - 8]byte
}

var _ [cacheLineSize - unsafe.Sizeof(shard{})]byte
var _ [unsafe.Sizeof(shard{}) - cacheLineSize]byte

// Window 是一个滑动窗口计数器。窗口总时长与桶粒度均为可配置参数，
//
// 语义总约定：设桶粒度 G = window/buckets，当前墙钟时刻 now 落在下标
// cur = now/G 的桶（进行中桶）内。所有精确口径的指标只统计已完整走完
// 的桶，即下标 < cur 的桶，从设计上消除读时刻相位偏差；代价是新鲜度
// 损失最多一个桶粒度 G，该损失是确定的，调用方可通过减小 G 控制。
type Window struct {
	granularity int64         // 桶粒度 G，纳秒
	n           uint64        // 桶数，2 的整数次幂
	window      time.Duration // 窗口总时长

	bucketMask  uint64  // n-1：桶下标取模的位掩码（n 为 2 的幂）
	bucketShift uint64  // log2(n)：代数除法的移位量
	shardMask   uint64  // shards-1：选片位掩码
	shardShift  uint64  // log2(shards)：逻辑桶 -> 分片基址的移位量
	shardsN     uint64  // 分片总数（2 的整数次幂）
	data        []shard // buckets*shards 个分片，按桶连续布局
	arena       []byte  // 持有 data 底层对齐内存，防止 GC 回收

	dropped atomic.Uint64 // 被丢弃的迟到/溢出/关闭后写入总数
	closed  atomic.Bool

	now func() time.Time // 时钟源，默认 time.Now；测试可替换
}

// New 创建一个滑动窗口计数器（单计数器，不分片）。
//
// 约束：buckets >= 2 且为 2 的整数次幂；window 须能被 buckets 整除
// （桶粒度 G = window/buckets）且 G >= 1ns，违反时返回对应哨兵错误
// （errors.Is 判别）。例如 1s/8桶 -> G=125ms，10s/16桶 -> G=625ms，
// 5m/64桶 -> G≈4.69s。
//
// 桶边界锚定 Unix epoch：下标为 k 的桶覆盖时间区间
// [k*G, (k+1)*G)，与实例创建时刻无关。
func New(window time.Duration, buckets int) (*Window, error) {
	return NewSharded(window, buckets, 1)
}

// NewSharded 创建一个分片滑动窗口计数器。
//
// 每个逻辑桶拆为 shards 个独立分片（各独占一条 cache line），写路径随机
// 选片自增，将同一桶的 CAS 争用摊薄到 shards 条 cache line。分片数应不
// 小于并行写入线程数；读路径与内存的线性代价见包文档"分片化的代价"。
//
// 约束：shards >= 1 且为 2 的整数次幂，违反时返回对应哨兵错误；其余
// 同 New；shards=1 时与 New 完全等价（跳过选片，零额外开销）。
func NewSharded(window time.Duration, buckets, shards int) (*Window, error) {
	if window <= 0 {
		return nil, ErrWindowNotPositive
	}
	if buckets < 2 || buckets&(buckets-1) != 0 {
		return nil, ErrInvalidBuckets
	}
	if window.Nanoseconds()%int64(buckets) != 0 {
		return nil, ErrWindowNotDivisible
	}
	if shards < 1 || shards&(shards-1) != 0 {
		return nil, ErrInvalidShards
	}
	g := window.Nanoseconds() / int64(buckets)
	if g <= 0 {
		return nil, ErrGranularityTooSmall
	}

	n := uint64(buckets)
	sN := uint64(shards)
	bShift := uint64(bits.TrailingZeros64(n))
	sShift := uint64(bits.TrailingZeros64(sN))

	// 运行时 64B 对齐分配：保证每个分片的首地址对齐到 cache line 边界，
	// 配合 64B 尺寸断言，任意两个分片不共享 cache line。
	size := buckets * shards * cacheLineSize
	arena := make([]byte, size+cacheLineSize)
	base := uintptr(unsafe.Pointer(unsafe.SliceData(arena)))
	off := (cacheLineSize - base%cacheLineSize) % cacheLineSize
	data := unsafe.Slice((*shard)(unsafe.Add(unsafe.Pointer(unsafe.SliceData(arena)), off)), buckets*shards)

	w := &Window{
		granularity: g,
		n:           n,
		window:      window,
		bucketMask:  n - 1,
		bucketShift: bShift,
		shardMask:   sN - 1,
		shardShift:  sShift,
		shardsN:     sN,
		data:        data,
		arena:       arena,
		now:         time.Now,
	}
	// 初始化当前窗口内 [cur-n+1, cur] 各桶全部分片的版本（计数为零）。
	// 防御性初始化：保证"环内每分片都承载正确代数"这一不变量自创建即成立。
	cur := w.index(w.now())
	lo := uint64(0)
	if cur+1 > n {
		lo = cur + 1 - n
	}
	for k := lo; k <= cur; k++ {
		v := ((k >> bShift) & versionMask) << countBits
		base := (k & (n - 1)) << sShift
		for s := uint64(0); s < sN; s++ {
			data[base+s].word.Store(v)
		}
	}
	return w, nil
}

// index 由墙钟推导桶下标。假定 now 不早于 1970-01-01（UnixNano >= 0），
// 该前提在任何真实部署中恒成立。
func (w *Window) index(t time.Time) uint64 {
	return uint64(t.UnixNano()) / uint64(w.granularity)
}

// Inc 将当前时刻所属桶的计数加一。写路径为热点路径：
// 正常情况（同代自增）为 closed.Load + word.Load + 一次 CAS（争用失败
// 时重试），无锁、无系统调用、无内存分配，除一次 time.Now() 墙钟读取
// 外无额外开销（shards>1 时另加一次 per-M 随机选片，约 2-5ns）。
// 分片复用（跨代）同样由本调用自助完成：CAS 换版并清零，同时计入本次
// ——复用与自增都是对同一字的单次 CAS，不存在间隙。
//
// 以下情况的写入会被丢弃并计入 Dropped()，以保证窗口数据不被污染：
//   - 迟到写入：goroutine 停顿或时钟回拨超过 window，分片已被更新的
//     代数复用（版本校验失败）；
//   - 计数溢出：单分片计数达到 2^40；
//   - Close 之后的写入。
func (w *Window) Inc() {
	if w.closed.Load() {
		w.dropped.Add(1)
		return
	}
	idx := w.index(w.now())
	k := idx & w.bucketMask // n 为 2 的幂：取模即掩码
	var sh *shard
	if w.shardsN == 1 {
		sh = &w.data[k]
	} else {
		// 选片：math/rand/v2 全局源由 runtime per-M 状态驱动，
		// 无锁且无分配；shards 为 2 的幂：取模即掩码。
		sh = &w.data[k<<w.shardShift|(rand.Uint64()&w.shardMask)]
	}
	v := (idx >> w.bucketShift) & versionMask // n 为 2 的幂：除法即移位
	for {
		word := sh.word.Load()
		ver := word >> countBits
		// dist 为 (ver - v) mod 2^24 的前向距离，用于版本回绕判别：
		// dist == 0 同代；dist ∈ (0, 2^23) 分片更新（迟到写入）；
		// dist ∈ [2^23, 2^24) 分片过期（含回绕后的陈旧分片）。
		switch dist := (ver - v) & versionMask; {
		case dist == 0:
			if word&countMask == countMask {
				w.dropped.Add(1) // 单分片计数溢出（2^40）
				return
			}
			if sh.word.CompareAndSwap(word, word+1) {
				return
			}
		case dist < versionHalf:
			// 分片已被更新的代数复用：迟到写入（goroutine 停顿或时钟
			// 回拨超过 window），丢弃而非污染当前窗口。
			w.dropped.Add(1)
			return
		default:
			// 分片过期：清零并复用，同时计入本次。
			if sh.word.CompareAndSwap(word, v<<countBits|1) {
				return
			}
		}
	}
}

// bucketCount 读取逻辑桶 k 的计数：对桶内全部 shards 个分片求和；
// 分片未承载 k 所属代数（陈旧）时按 0 计。每片单次 Load 即得
// (version, count) 无撕裂快照；读路径以此实现惰性过滤，不依赖任何
// 清理动作。
func (w *Window) bucketCount(k uint64) uint64 {
	base := (k & w.bucketMask) << w.shardShift
	expect := (k >> w.bucketShift) & versionMask
	var sum uint64
	for s := uint64(0); s < w.shardsN; s++ {
		word := w.data[base+s].word.Load()
		if word>>countBits == expect {
			sum += word & countMask
		}
	}
	return sum
}

// HeadCount 返回最近一个完整桶内的计数。
//
// 时间区间：设当前时刻 now 落在下标 cur = now/G 的桶内，则统计区间为
// [(cur-1)*G, cur*G)——长度恰为 G、且已经走完的一段时间，左闭右开。
//
// 不含进行中桶（下标 cur），因此读时刻在桶生命周期内的相位不影响
// 返回值，无相位偏差；代价是新鲜度损失最多 G（确定性的，可通过减小
// G 控制）。
func (w *Window) HeadCount() uint64 {
	cur := w.index(w.now())
	if cur == 0 {
		return 0
	}
	return w.bucketCount(cur - 1)
}

// Sum 返回最近 window 时长内的总计数，语义精确。
//
// 时间区间：设当前时刻 now 落在下标 cur 的桶内，统计区间为 [(cur-n)*G,
// cur*G)——恰好 n 个已完整走完的桶，左闭右开，时间跨度恰等于 window，
// 无相位偏差。不含进行中桶，新鲜度损失最多 G；实例创建后不足一个
// window 时，缺失桶按 0 计（统计跨度不足 window），Rate() 相应偏低。
//
// 一致性取舍见包文档"读快照一致性"（快照最坏误差 <= 1 个桶粒度）。
func (w *Window) Sum() uint64 {
	cur := w.index(w.now())
	lo := uint64(0)
	if cur > w.n {
		lo = cur - w.n
	}
	var sum uint64
	for k := lo; k < cur; k++ {
		sum += w.bucketCount(k)
	}
	return sum
}

// SumInclusive 返回含进行中桶的总和，用于需要新鲜度的场景。
//
// 时间区间：设当前时刻 now 落在下标 cur 的桶内，统计区间为
// [(cur-n+1)*G, now)——最近 n-1 个完整桶加进行中桶已累计部分，左闭
// 右开（右端点 now 不计入，随读时刻移动）。
//
// 口径偏差（必须知悉）：实际跨度在 [window-G, window) 之间，进行中桶
// 只累计已走过比例 f<1 的部分计数，存在随读时刻相位的系统性低估；精确口径用 Sum()。
func (w *Window) SumInclusive() uint64 {
	cur := w.index(w.now())
	lo := uint64(0)
	if cur+1 > w.n {
		lo = cur + 1 - w.n
	}
	var sum uint64
	for k := lo; k <= cur; k++ {
		sum += w.bucketCount(k)
	}
	return sum
}

// Rate 返回每单位时间的平均速率，输出单位固定为"计数/秒"，与桶粒度
// 无关。
//
// 定义：Rate = Sum() / window。其中 Sum() 的统计区间跨度恰好等于
// window（见 Sum 文档），故速率为无相位偏差的精确平均值。
//
// 实例创建后不足一个 window 时，Sum 统计跨度不足 window 而除数仍为
// window，速率偏低，随窗口走满自然收敛。
func (w *Window) Rate() float64 {
	return float64(w.Sum()) / w.window.Seconds()
}

// Dropped 返回被丢弃的写入总数：goroutine 停顿/时钟回拨超过 window
// 的迟到写入、单分片计数溢出（2^40）的写入，以及 Close 之后的写入。
// 用于可观测性。
func (w *Window) Dropped() uint64 {
	return w.dropped.Load()
}

// Close 关闭实例。本实现为零协程设计，无后台资源需要释放，Close 是
// 幂等的状态标记：关闭后 Inc 直接丢弃（计入 Dropped），所有读方法
// （HeadCount/Sum/SumInclusive/Rate/Dropped）仍可用。
//
// Close 与并发中的 Inc 无同步保证：关闭瞬间已在执行中的 Inc 可能
// 正常计入。
func (w *Window) Close() {
	w.closed.Store(true)
}

// Shutdown 是全局生命周期兜底。本实现为零协程设计，无任何全局后台
// 资源，Shutdown 为幂等 no-op，仅为满足生命周期管理契约而提供。
func Shutdown() {}
