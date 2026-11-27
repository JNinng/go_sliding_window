package go_sliding_window

import (
	"errors"
	"sync"
	"testing"
	"time"
	"unsafe"
)

// fakeClock 是测试用的可手动推进时钟，并发安全。
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func newFakeClock(t time.Time) *fakeClock { return &fakeClock{t: t} }

func (f *fakeClock) Now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.t
}

func (f *fakeClock) Set(t time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.t = t
}

func (f *fakeClock) Advance(d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.t = f.t.Add(d)
}

// newTestWindow 创建一个 1s/8桶（G=125ms，buckets 为 2 的幂）的实例，
// 挂载 fake clock，并把时钟前进对齐到下一个桶边界，保证 fake clock
// 下标 >= 创建时刻下标。
func newTestWindow(t *testing.T) (*Window, *fakeClock) {
	t.Helper()
	w, err := New(time.Second, 8)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	fc := newFakeClock(time.Now())
	w.now = fc.Now
	g := w.granularity
	now := fc.Now()
	fc.Set(time.Unix(0, (now.UnixNano()/g+1)*g)) // 前进到下一个桶边界
	return w, fc
}

// shardAt 返回桶下标 idx 所属桶的第一分片指针（测试用）。
func shardAt(w *Window, idx uint64) *shard {
	return &w.data[(idx&w.bucketMask)<<w.shardShift]
}

// TestFirstBucketWritesCounted 回归测试：实例创建后、首个桶边界前的
// 写入必须被计入，不得误丢弃（时钟固定在创建时刻所属桶的正中，
// 确定性触发该路径）。
func TestFirstBucketWritesCounted(t *testing.T) {
	w, err := New(time.Minute, 32) // G=1.875s，首个桶边界前窗口较长
	if err != nil {
		t.Fatal(err)
	}
	fc := newFakeClock(time.Now())
	w.now = fc.Now
	// 固定在当前下标所属桶的正中
	g := w.granularity
	idx := w.index(fc.Now())
	fc.Set(time.Unix(0, int64(idx)*g+g/2))

	const n = 10
	for i := 0; i < n; i++ {
		w.Inc()
	}
	fc.Advance(time.Duration(g)) // 走完创建时的桶
	if got := w.HeadCount(); got != n {
		t.Errorf("HeadCount=%d, 期望 %d（首个桶写入被误丢弃）", got, n)
	}
	if got := w.Sum(); got != n {
		t.Errorf("Sum=%d, 期望 %d", got, n)
	}
	if got := w.Dropped(); got != 0 {
		t.Errorf("Dropped=%d, 期望 0", got)
	}
}

// TestFirstBucketWritesSharded TestFirstBucketWritesCounted 的分片路径
// 回归：写者可能落在任意分片，首个桶写入不得丢失。
func TestFirstBucketWritesSharded(t *testing.T) {
	w, err := NewSharded(time.Minute, 32, 8)
	if err != nil {
		t.Fatal(err)
	}
	fc := newFakeClock(time.Now())
	w.now = fc.Now
	g := w.granularity
	idx := w.index(fc.Now())
	fc.Set(time.Unix(0, int64(idx)*g+g/2))

	const n = 100
	for i := 0; i < n; i++ {
		w.Inc()
	}
	fc.Advance(time.Duration(g))
	if got := w.HeadCount(); got != n {
		t.Errorf("HeadCount=%d, 期望 %d", got, n)
	}
	if got := w.Dropped(); got != 0 {
		t.Errorf("Dropped=%d, 期望 0", got)
	}
}

// TestVersionWraparound 验证 24 位版本回绕的半区间判别：
// 回绕后的陈旧分片（前向距离 >= 2^23）被正常复用，不会永久不可用；
// 真正更新的分片（前向距离 < 2^23）仍按迟到写入丢弃。
func TestVersionWraparound(t *testing.T) {
	w, fc := newTestWindow(t)

	idx := w.index(fc.Now())
	v := (idx / w.n) & versionMask
	b := shardAt(w, idx)

	// 模拟回绕后的陈旧分片：版本 = v-3 (mod 2^24)，前向距离 2^24-3
	staleVer := (v - 3) & versionMask
	b.word.Store(staleVer<<countBits | 99)
	w.Inc()
	if got := b.word.Load(); got != v<<countBits|1 {
		t.Errorf("回绕陈旧分片复用后 word=%x, 期望 %x（版本 %d 计数 1）", got, v<<countBits|1, v)
	}
	if got := w.Dropped(); got != 0 {
		t.Errorf("Dropped=%d, 期望 0", got)
	}

	// 模拟真正更新的分片：版本 = v+1，前向距离 1，写入应丢弃
	b.word.Store((v + 1) << countBits)
	w.Inc()
	if got := w.Dropped(); got != 1 {
		t.Errorf("Dropped=%d, 期望 1（迟到写入）", got)
	}
}

// TestCountOverflow 验证单分片计数达到 2^40 后写入被丢弃并可观测。
func TestCountOverflow(t *testing.T) {
	w, fc := newTestWindow(t)

	idx := w.index(fc.Now())
	b := shardAt(w, idx)
	b.word.Store(((idx/w.n)&versionMask)<<countBits | countMask) // 计数已达上限

	w.Inc()
	if got := w.Dropped(); got != 1 {
		t.Errorf("Dropped=%d, 期望 1（计数溢出丢弃）", got)
	}
	if got := b.word.Load() & countMask; got != countMask {
		t.Errorf("溢出后 count=%d, 期望保持 %d", got, uint64(countMask))
	}
}

// TestNewValidation 验证 New/NewSharded 的参数校验与桶粒度计算。
func TestNewValidation(t *testing.T) {
	if _, err := New(0, 8); !errors.Is(err, ErrWindowNotPositive) {
		t.Errorf("window=0: err=%v, 期望 ErrWindowNotPositive", err)
	}
	if _, err := New(time.Second, 1); !errors.Is(err, ErrInvalidBuckets) {
		t.Errorf("buckets=1: err=%v, 期望 ErrInvalidBuckets", err)
	}
	if _, err := New(time.Second, 7); !errors.Is(err, ErrInvalidBuckets) {
		t.Errorf("buckets=7 非 2 的幂: err=%v, 期望 ErrInvalidBuckets", err)
	}
	if _, err := New(time.Second, 10); !errors.Is(err, ErrInvalidBuckets) {
		t.Errorf("buckets=10 非 2 的幂: err=%v, 期望 ErrInvalidBuckets", err)
	}
	if _, err := New(3, 2); !errors.Is(err, ErrWindowNotDivisible) {
		t.Errorf("3ns 不能被 2 桶整除: err=%v, 期望 ErrWindowNotDivisible", err)
	}
	// 分片校验
	if _, err := NewSharded(time.Second, 8, 0); !errors.Is(err, ErrInvalidShards) {
		t.Errorf("shards=0: err=%v, 期望 ErrInvalidShards", err)
	}
	if _, err := NewSharded(time.Second, 8, 3); !errors.Is(err, ErrInvalidShards) {
		t.Errorf("shards=3 非 2 的幂: err=%v, 期望 ErrInvalidShards", err)
	}
	if _, err := NewSharded(time.Second, 8, 1); err != nil {
		t.Errorf("shards=1 应合法: %v", err)
	}
	if _, err := NewSharded(time.Second, 8, 16); err != nil {
		t.Errorf("shards=16 应合法: %v", err)
	}
	// 合法参数：1s/8桶 -> 125ms，10s/16桶 -> 625ms，5m/64桶 -> 4.6875s
	cases := []struct {
		window  time.Duration
		buckets int
		g       int64
	}{
		{time.Second, 8, int64(125 * time.Millisecond)},
		{10 * time.Second, 16, int64(625 * time.Millisecond)},
		{5 * time.Minute, 64, int64(4687500000)},
	}
	for _, c := range cases {
		w, err := New(c.window, c.buckets)
		if err != nil {
			t.Fatalf("New(%v, %d): %v", c.window, c.buckets, err)
		}
		if w.granularity != c.g {
			t.Errorf("New(%v, %d): G=%d, 期望 %d", c.window, c.buckets, w.granularity, c.g)
		}
	}
}

// TestHeadCountAndSumCompleteBuckets 验证精确口径只统计完整桶：
// 进行中桶不计入，滑出窗口后归零。
func TestHeadCountAndSumCompleteBuckets(t *testing.T) {
	w, fc := newTestWindow(t)
	g := time.Duration(w.granularity)

	for i := 0; i < 5; i++ {
		w.Inc() // 下标 k
	}
	// 进行中桶不计入任何精确口径指标
	if got := w.HeadCount(); got != 0 {
		t.Errorf("HeadCount（进行中桶）=%d, 期望 0", got)
	}
	if got := w.Sum(); got != 0 {
		t.Errorf("Sum（进行中桶）=%d, 期望 0", got)
	}
	if got := w.SumInclusive(); got != 5 {
		t.Errorf("SumInclusive（含进行中桶）=%d, 期望 5", got)
	}

	fc.Advance(g) // 下标 k+1，k 成为最近完整桶
	if got := w.HeadCount(); got != 5 {
		t.Errorf("HeadCount=%d, 期望 5", got)
	}
	if got := w.Sum(); got != 5 {
		t.Errorf("Sum=%d, 期望 5", got)
	}
	if got := w.Rate(); got != 5.0 {
		t.Errorf("Rate=%v, 期望 5（5 次 / 1s）", got)
	}

	fc.Advance(g) // 下标 k+2，最近完整桶 k+1 无写入
	if got := w.HeadCount(); got != 0 {
		t.Errorf("HeadCount=%d, 期望 0", got)
	}
	if got := w.Sum(); got != 5 {
		t.Errorf("Sum=%d, 期望 5（k 仍在窗口内）", got)
	}

	fc.Advance(9 * g) // 下标 k+11，窗口 [k+3, k+10] 不再含 k
	if got := w.Sum(); got != 0 {
		t.Errorf("Sum=%d, 期望 0（k 已滑出窗口）", got)
	}
}

// TestSumExactWindowSpan 验证 Sum 统计跨度恰好等于 window，无相位偏差：
// 在桶边界附近任意相位读取，已完整桶集合不变。
func TestSumExactWindowSpan(t *testing.T) {
	w, fc := newTestWindow(t)
	g := time.Duration(w.granularity)

	// 连续写满 8 个桶（n=8）
	for i := 0; i < 8; i++ {
		w.Inc()
		fc.Advance(g)
	}
	// 现在处于下标 k+8（进行中），完整桶为 k..k+7 共 8 个
	if got := w.Sum(); got != 8 {
		t.Fatalf("Sum=%d, 期望 8", got)
	}
	// 同一桶内推进到任意相位，Sum 不变（无相位偏差）
	fc.Advance(g / 2)
	if got := w.Sum(); got != 8 {
		t.Errorf("桶内相位移动后 Sum=%d, 期望 8", got)
	}
	fc.Advance(g/2 + 1) // 跨过边界进入 k+9
	if got := w.Sum(); got != 7 {
		t.Errorf("跨边界后 Sum=%d, 期望 7（k 出局）", got)
	}
}

// TestLazyClearMultiBuckets 验证一次跨越超过 n 个桶时的惰性全清。
func TestLazyClearMultiBuckets(t *testing.T) {
	w, fc := newTestWindow(t)
	g := time.Duration(w.granularity)

	for i := 0; i < 7; i++ {
		w.Inc() // 下标 k
	}
	fc.Advance(20 * g) // 跨越 20 桶 > n=8，期间无写入不触发复用
	for i := 0; i < 3; i++ {
		w.Inc() // 首次写入触发惰性复用
	}
	fc.Advance(g)
	if got := w.HeadCount(); got != 3 {
		t.Errorf("HeadCount=%d, 期望 3（旧数据已被惰性清除）", got)
	}
	if got := w.Sum(); got != 3 {
		t.Errorf("Sum=%d, 期望 3", got)
	}
	if got := w.Dropped(); got != 0 {
		t.Errorf("Dropped=%d, 期望 0", got)
	}
}

// TestIdleReadCorrectness 验证长期无写入时读路径按版本过滤，
// 不依赖清理动作也能返回正确结果。
func TestIdleReadCorrectness(t *testing.T) {
	w, fc := newTestWindow(t)
	g := time.Duration(w.granularity)

	w.Inc()
	fc.Advance(g)
	if got := w.Sum(); got != 1 {
		t.Fatalf("Sum=%d, 期望 1", got)
	}
	// 长期无写入，分片中残留旧数据，但版本已过期
	fc.Advance(100 * g)
	if got := w.Sum(); got != 0 {
		t.Errorf("长期空闲后 Sum=%d, 期望 0", got)
	}
	if got := w.HeadCount(); got != 0 {
		t.Errorf("长期空闲后 HeadCount=%d, 期望 0", got)
	}
}

// TestClockRollback 验证时钟回拨（NTP 微调）行为。
func TestClockRollback(t *testing.T) {
	w, fc := newTestWindow(t)
	g := time.Duration(w.granularity)

	for i := 0; i < 5; i++ {
		w.Inc() // 下标 k
	}
	fc.Advance(g) // 下标 k+1

	// 回拨未超 window：回拨一格，写入仍落在有效桶 k 内
	fc.Advance(-g)
	w.Inc()
	fc.Advance(g) // 回到 k+1
	if got := w.HeadCount(); got != 6 {
		t.Errorf("回拨一格后 HeadCount=%d, 期望 6", got)
	}
	if got := w.Dropped(); got != 0 {
		t.Errorf("Dropped=%d, 期望 0（回拨未超 window 不应丢弃）", got)
	}

	// 回拨超过 window：迟到写入被丢弃并可观测
	fc.Advance(-20 * g)
	w.Inc()
	if got := w.Dropped(); got != 1 {
		t.Errorf("Dropped=%d, 期望 1（回拨超 window 应丢弃）", got)
	}
	fc.Advance(20 * g) // 恢复
	if got := w.Sum(); got != 6 {
		t.Errorf("恢复后 Sum=%d, 期望 6（未被迟到写入污染）", got)
	}
}

// TestSumInclusiveSpan 验证 SumInclusive 口径：含进行中桶，
// 统计 [cur-n+1, cur] 共 n 个桶。
func TestSumInclusiveSpan(t *testing.T) {
	w, fc := newTestWindow(t)
	g := time.Duration(w.granularity)

	for i := 0; i < 5; i++ {
		w.Inc() // 下标 k
	}
	fc.Advance(g) // 下标 k+1
	for i := 0; i < 2; i++ {
		w.Inc() // 下标 k+1（进行中）
	}
	if got := w.Sum(); got != 5 {
		t.Errorf("Sum=%d, 期望 5（不含进行中桶）", got)
	}
	if got := w.SumInclusive(); got != 7 {
		t.Errorf("SumInclusive=%d, 期望 7（含进行中桶）", got)
	}
	if got := w.HeadCount(); got != 5 {
		t.Errorf("HeadCount=%d, 期望 5", got)
	}
}

// TestBoundaryAlignmentAcrossInstances 验证不同参数实例的桶边界锚定
// 墙钟、零相位差：粗粒度边界必然落在细粒度边界上。
func TestBoundaryAlignmentAcrossInstances(t *testing.T) {
	w1, err := New(10*time.Second, 16) // G=625ms
	if err != nil {
		t.Fatal(err)
	}
	w2, err := New(time.Second, 8) // G=125ms
	if err != nil {
		t.Fatal(err)
	}
	// 若干时刻，w1 的每个桶边界都必须是 w2 的合法桶边界，且下标严格 5 倍关系
	for _, ns := range []int64{0, 1, 123456789, 1 << 60, time.Now().UnixNano()} {
		now := time.Unix(0, ns)
		i1 := w1.index(now)
		boundary := time.Unix(0, int64(i1)*w1.granularity) // w1 某桶起点
		if got := w2.index(boundary); got != i1*5 {
			t.Errorf("now=%d: w2.index(w1边界)=%d, 期望 %d（625ms/125ms=5）", ns, got, i1*5)
		}
	}
}

// TestConcurrentIncRace 固定时钟下高并发写入（单计数器），校验计数
// 精确无丢失。配合 -race 运行验证无数据竞争。
func TestConcurrentIncRace(t *testing.T) {
	w, fc := newTestWindow(t)
	g := time.Duration(w.granularity)

	const writers = 8
	const perWriter = 10000
	var wg sync.WaitGroup
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < perWriter; j++ {
				w.Inc()
			}
		}()
	}
	wg.Wait()

	fc.Advance(g) // 当前桶走完，成为最近完整桶
	if got := w.HeadCount(); got != writers*perWriter {
		t.Errorf("HeadCount=%d, 期望 %d", got, writers*perWriter)
	}
	if got := w.Dropped(); got != 0 {
		t.Errorf("Dropped=%d, 期望 0", got)
	}
}

// TestConcurrentIncShardedRace 固定时钟下高并发写入（8 分片），写者
// 随机选片分散到 8 条 cache line，校验总计数精确无丢失、无丢弃。
func TestConcurrentIncShardedRace(t *testing.T) {
	w, err := NewSharded(time.Second, 8, 8)
	if err != nil {
		t.Fatal(err)
	}
	fc := newFakeClock(time.Now())
	w.now = fc.Now

	const writers = 8
	const perWriter = 10000
	var wg sync.WaitGroup
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < perWriter; j++ {
				w.Inc()
			}
		}()
	}
	wg.Wait()

	fc.Advance(time.Duration(w.granularity))
	if got := w.HeadCount(); got != writers*perWriter {
		t.Errorf("HeadCount=%d, 期望 %d（分片路径存在计数丢失）", got, writers*perWriter)
	}
	if got := w.Dropped(); got != 0 {
		t.Errorf("Dropped=%d, 期望 0", got)
	}
	// 逐分片校验：全部计数落在进行中桶的 8 个分片内
	cur := w.index(fc.Now()) - 1 // 走完后的完整桶下标
	var shardsSum uint64
	for s := uint64(0); s < w.shardsN; s++ {
		sh := &w.data[(cur&w.bucketMask)<<w.shardShift+s]
		if sh.word.Load()>>countBits == (cur/w.n)&versionMask {
			shardsSum += sh.word.Load() & countMask
		}
	}
	if shardsSum != writers*perWriter {
		t.Errorf("分片求和=%d, 期望 %d", shardsSum, writers*perWriter)
	}
}

// TestConcurrentAdvanceRace 并发写入 + 并发时钟推进（触发并发分片复用）+
// 并发读快照。推进总时长小于 window，故所有写入均在有效窗口内，
// 校验最终总计数精确、无丢弃。配合 -race 运行。
func TestConcurrentAdvanceRace(t *testing.T) {
	w, fc := newTestWindow(t)
	g := time.Duration(w.granularity)

	const writers = 8
	const perWriter = 2000
	const advances = 500 // 500 * g/100 = 5 * g，远小于 window=8*g

	var wg sync.WaitGroup
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < perWriter; j++ {
				w.Inc()
			}
		}()
	}
	// 时钟推进者
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < advances; i++ {
			fc.Advance(g / 100)
		}
	}()
	// 并发读者
	stop := make(chan struct{})
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		for {
			select {
			case <-stop:
				return
			default:
				_ = w.Sum()
				_ = w.HeadCount()
				_ = w.SumInclusive()
				_ = w.Rate()
			}
		}
	}()

	wg.Wait() // 等待写入者与时钟推进者
	close(stop)
	<-readerDone

	// 把当前进行中桶走完
	fc.Advance(g)
	want := uint64(writers * perWriter)
	if got := w.Sum(); got != want {
		t.Errorf("Sum=%d, 期望 %d（推进总时长 < window，所有写入应在窗口内）", got, want)
	}
	if got := w.Dropped(); got != 0 {
		t.Errorf("Dropped=%d, 期望 0", got)
	}
}

// TestShardedSumMatchesAcrossConfigs 同一批写入在不同分片数下 Sum
// 结果一致（分片数不影响语义）。
func TestShardedSumMatchesAcrossConfigs(t *testing.T) {
	const n = 5000
	for _, shards := range []int{1, 2, 4, 8, 16} {
		w, err := NewSharded(time.Second, 8, shards)
		if err != nil {
			t.Fatal(err)
		}
		fc := newFakeClock(time.Now())
		w.now = fc.Now
		for i := 0; i < n; i++ {
			w.Inc()
		}
		if got := w.SumInclusive(); got != n {
			t.Errorf("shards=%d: SumInclusive=%d, 期望 %d", shards, got, n)
		}
	}
}

// TestClose 验证 Close 幂等、关闭后写入丢弃可观测、读方法仍可用。
func TestClose(t *testing.T) {
	w, fc := newTestWindow(t)
	g := time.Duration(w.granularity)

	w.Inc()
	w.Close()
	w.Close() // 幂等
	w.Inc()   // 关闭后丢弃
	if got := w.Dropped(); got != 1 {
		t.Errorf("Dropped=%d, 期望 1", got)
	}
	// 读方法仍可用
	fc.Advance(g)
	if got := w.HeadCount(); got != 1 {
		t.Errorf("Close 后 HeadCount=%d, 期望 1", got)
	}
	Shutdown() // 全局兜底，不应 panic
}

// TestIncNoAllocs 验证热点写路径（单计数器）零分配。
func TestIncNoAllocs(t *testing.T) {
	w, _ := newTestWindow(t)
	allocs := testing.AllocsPerRun(1000, func() {
		w.Inc()
	})
	if allocs != 0 {
		t.Errorf("Inc 分配次数 = %v, 期望 0", allocs)
	}
}

// TestIncShardedNoAllocs 验证分片写路径（含 rand 选片）零分配。
func TestIncShardedNoAllocs(t *testing.T) {
	w, err := NewSharded(time.Second, 8, 16)
	if err != nil {
		t.Fatal(err)
	}
	allocs := testing.AllocsPerRun(1000, func() {
		w.Inc()
	})
	if allocs != 0 {
		t.Errorf("分片 Inc 分配次数 = %v, 期望 0", allocs)
	}
}

// TestShardLineAlignment 运行时校验分片地址 64B 对齐。
func TestShardLineAlignment(t *testing.T) {
	w, err := NewSharded(time.Second, 8, 4)
	if err != nil {
		t.Fatal(err)
	}
	for i := range w.data {
		addr := uintptr(unsafe.Pointer(&w.data[i]))
		if addr%cacheLineSize != 0 {
			t.Errorf("分片 %d 地址 %#x 未 %dB 对齐", i, addr, cacheLineSize)
		}
	}
}
