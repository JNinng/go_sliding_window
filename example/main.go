// Command example 演示 go_sliding_window 滑动窗口计数器的核心用法：
// 哨兵错误判别、多协程并发写入、读指标（HeadCount/Sum/SumInclusive/
// Rate/Dropped）随窗口滚动变化，以及 Close 生命周期。
//
// 运行：go run .
package main

import (
	"errors"
	"fmt"
	"sync"
	"time"

	slw "github.com/jninng/go_sliding_window"
)

func main() {
	sentinelDemo()

	w, err := slw.NewSharded(time.Second, 8, 16) // 1s/8桶，G=125ms
	if err != nil {
		panic(err) // 参数已通过校验，不可达
	}

	// 8 个写入方并发 Inc（每毫秒一次），主循环每 250ms 读一次指标。
	const writers = 8
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					w.Inc()
					time.Sleep(time.Millisecond)
				}
			}
		}()
	}
	for i := range 4 {
		time.Sleep(250 * time.Millisecond)
		fmt.Printf("t≈%4dms  Sum=%4d  HeadCount=%3d  SumInclusive=%4d  Rate=%6.1f/s  Dropped=%d\n",
			(i+1)*250, w.Sum(), w.HeadCount(), w.SumInclusive(), w.Rate(), w.Dropped())
	}
	close(stop)
	wg.Wait()

	// Close 后写入被丢弃且计入 Dropped，读方法仍可用。
	w.Close()
	w.Inc()
	fmt.Printf("关闭后 Inc：Dropped=%d，Sum=%d（读方法仍可用）\n", w.Dropped(), w.Sum())
}

// sentinelDemo 演示参数非法时以 errors.Is 判别具体哨兵错误。
func sentinelDemo() {
	_, err := slw.New(100 * time.Millisecond, 7) // 7 非 2 的整数次幂
	fmt.Printf("New(100ms, 7) -> %v\n          errors.Is(ErrInvalidBuckets)=%v\n",
		err, errors.Is(err, slw.ErrInvalidBuckets))
}
