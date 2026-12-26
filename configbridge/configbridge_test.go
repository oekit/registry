package configbridge

import (
	"errors"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeBackend 记录 hooks 调用并可手动推送。
type fakeBackend struct {
	mu        sync.Mutex
	listenN   int
	cancelN   int
	listenErr error
	cancelErr error
	lastRelay ChangeFunc
}

func (f *fakeBackend) hooks() Hooks {
	return Hooks{
		Listen: func(dataID, group string, onChange ChangeFunc) error {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.listenN++
			if f.listenErr != nil {
				return f.listenErr
			}
			f.lastRelay = onChange
			return nil
		},
		Cancel: func(dataID, group string) error {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.cancelN++
			return f.cancelErr
		},
	}
}

func (f *fakeBackend) push(data string) {
	f.mu.Lock()
	relay := f.lastRelay
	f.mu.Unlock()
	if relay != nil {
		relay("ns", "g", "d", data)
	}
}

func (f *fakeBackend) counts() (listen, cancel int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.listenN, f.cancelN
}

// TestMulticastSameKey 多播核心：同 key 多订阅者全部收到，底层只注册一次。
func TestMulticastSameKey(t *testing.T) {
	fk := &fakeBackend{}
	b := New(fk.hooks())

	var gotA, gotB []string
	h1, err := b.Subscribe("d1", "g", func(_, _, _, s string) { gotA = append(gotA, s) })
	if err != nil {
		t.Fatalf("Subscribe A: %v", err)
	}
	h2, err := b.Subscribe("d1", "g", func(_, _, _, s string) { gotB = append(gotB, s) })
	if err != nil {
		t.Fatalf("Subscribe B: %v", err)
	}
	if listen, _ := fk.counts(); listen != 1 {
		t.Fatalf("底层应只注册一次, got %d", listen)
	}

	fk.push("v1")
	if len(gotA) != 1 || gotA[0] != "v1" || len(gotB) != 1 || gotB[0] != "v1" {
		t.Fatalf("两订阅者都应收到 v1: A=%v B=%v", gotA, gotB)
	}

	// 摘 A 不影响 B（句柄独立）。
	if err := b.Unsubscribe("d1", "g", h1); err != nil {
		t.Fatalf("Unsubscribe A: %v", err)
	}
	fk.push("v2")
	if len(gotA) != 1 || len(gotB) != 2 || gotB[1] != "v2" {
		t.Fatalf("摘 A 后仅 B 收到 v2: A=%v B=%v", gotA, gotB)
	}
	if listen, cancel := fk.counts(); listen != 1 || cancel != 0 {
		t.Fatalf("尚有订阅者：不应 Cancel: listen=%d cancel=%d", listen, cancel)
	}

	// 最后一个离开才 Cancel。
	if err := b.Unsubscribe("d1", "g", h2); err != nil {
		t.Fatalf("Unsubscribe B: %v", err)
	}
	if _, cancel := fk.counts(); cancel != 1 {
		t.Fatalf("最后一个订阅者离开应 Cancel, got %d", cancel)
	}
}

// TestUnsubscribeIdempotent 幂等：重复摘、摘不存在的句柄都不报错。
func TestUnsubscribeIdempotent(t *testing.T) {
	fk := &fakeBackend{}
	b := New(fk.hooks())
	h, _ := b.Subscribe("d", "g", func(_, _, _, _ string) {})
	if err := b.Unsubscribe("d", "g", h); err != nil {
		t.Fatalf("首次摘: %v", err)
	}
	if err := b.Unsubscribe("d", "g", h); err != nil {
		t.Fatalf("重复摘应幂等 nil, got %v", err)
	}
	if err := b.Unsubscribe("d", "g", 999); err != nil {
		t.Fatalf("摘不存在句柄应幂等 nil, got %v", err)
	}
	if _, cancel := fk.counts(); cancel != 1 {
		t.Fatalf("Cancel 只应一次, got %d", cancel)
	}
}

// TestListenFailureRollback 注册失败：回滚表项，后续 Subscribe 可重试。
func TestListenFailureRollback(t *testing.T) {
	fk := &fakeBackend{listenErr: errors.New("boom")}
	b := New(fk.hooks())

	if _, err := b.Subscribe("d", "g", func(_, _, _, _ string) {}); err == nil {
		t.Fatal("Subscribe 应透传 Listen 错误")
	}
	// 回滚后重试（清掉错误）应成功且重新走 Listen。
	fk.mu.Lock()
	fk.listenErr = nil
	fk.mu.Unlock()
	h, err := b.Subscribe("d", "g", func(_, _, _, _ string) {})
	if err != nil {
		t.Fatalf("回滚后重试应成功: %v", err)
	}
	if listen, _ := fk.counts(); listen != 2 {
		t.Fatalf("回滚后应重新注册, listen=%d", listen)
	}
	b.Unsubscribe("d", "g", h)
}

// TestPanicIsolation 单订阅者 panic 不影响同 key 其他订阅者，且经 OnPanic 上报。
func TestPanicIsolation(t *testing.T) {
	var reported atomic.Value
	fk := &fakeBackend{}
	h := fk.hooks()
	h.OnPanic = func(dataID, group string, r any, stack string) {
		reported.Store(r.(string))
	}
	b := New(h)

	var got []string
	_, _ = b.Subscribe("d", "g", func(_, _, _, _ string) { panic("poison") })
	_, _ = b.Subscribe("d", "g", func(_, _, _, s string) { got = append(got, s) })

	fk.push("v1") // 不得 panic 逃逸
	if len(got) != 1 {
		t.Fatalf("健康订阅者应收到且不被毒订阅者影响, got %v", got)
	}
	if rep, _ := reported.Load().(string); rep != "poison" {
		t.Fatalf("OnPanic 应上报 poison, got %v", reported.Load())
	}
}

// TestSerialDispatch 派发串行：并发推送不并发进入订阅者回调。
func TestSerialDispatch(t *testing.T) {
	fk := &fakeBackend{}
	b := New(fk.hooks())

	var inCRITICAL atomic.Int32
	var maxSeen atomic.Int32
	_, _ = b.Subscribe("d", "g", func(_, _, _, _ string) {
		n := inCRITICAL.Add(1)
		if n > maxSeen.Load() {
			maxSeen.Store(n)
		}
		time.Sleep(2 * time.Millisecond)
		inCRITICAL.Add(-1)
	})

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			fk.push("x")
		}()
	}
	wg.Wait()
	if maxSeen.Load() > 1 {
		t.Fatalf("同桥回调必须串行, 并发度峰值=%d", maxSeen.Load())
	}
}

// holdDispatchLock 取并锁住某 key 的派发锁（测试用）：让 relay 卡在
// dl.Lock() 之前——生产路径上这正是「快照后、抢 dl 前」的抢占窗口。
// 调用方负责 Unlock。
func holdDispatchLock(b *Bridge, k string) *sync.Mutex {
	b.mu.Lock()
	dl := b.lockFor(k)
	b.mu.Unlock()
	dl.Lock()
	return dl
}

// TestRelaySnapshotInsideDispatchLock 是 registry#355 的回归钉：旧实现把
// 订阅快照取在 per-key 派发锁**之外**——快照点与投递点可分离 ⇒
//   - 同 key 两次连更的「快照序」与「投递序」可以分离（后到的推送先落地，
//     旧值最后生效——#127「快速连更按到达序投递」承诺未兑现）；
//   - 投递用的是快照那一刻的订阅集合：已摘除的订阅者仍收到本次更新、
//     新订阅者漏收本次更新。
//
// 确定性复现 issue 点名的交错「快照后、抢 dl 前被抢占」：
//   - 子用例 1/2：测试持住该 key 的派发锁，推一条推送使其卡在 dl.Lock() 前，
//     窗口内换掉订阅者再解锁——旧实现此刻快照已经取完（A 仍收到、B 漏收），
//     新实现快照在锁内取（A 不收到、B 收到）。单条推送避免两条并发 goroutine
//     在 Go sync.Mutex normal 模式下竞争唤醒序导致的非确定性翻转。
//   - 子用例 3：用回调门闩让 v1 持住派发锁，期间并发推 v2 卡在 dl.Lock() 前
//     并换掉订阅者，再放行 v1——100% 确定性钉住「v1 按旧集合投递、v2 在释放锁
//     后才取新集合快照、常驻订阅者严格按 [v1, v2] 顺序收到」。
func TestRelaySnapshotInsideDispatchLock(t *testing.T) {
	cases := []struct {
		name     string
		swap     bool // 快照与投递之间换掉一个订阅者
		wantA    []string
		wantB    []string
		wantStay []string
	}{
		{
			name:     "订阅者在快照与投递之间被换掉",
			swap:     true,
			wantA:    nil,            // 已摘除 ⇒ 不得再收到本次更新
			wantB:    []string{"v1"}, // 新订阅者 ⇒ 不得漏收
			wantStay: []string{"v1"},
		},
		{
			name:     "订阅者不变",
			swap:     false,
			wantA:    []string{"v1"},
			wantB:    nil, // 未订阅
			wantStay: []string{"v1"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fk := &fakeBackend{}
			b := New(fk.hooks())

			var gotA, gotB, gotStay []string
			hA, err := b.Subscribe("d", "g", func(_, _, _, s string) { gotA = append(gotA, s) })
			if err != nil {
				t.Fatalf("Subscribe A: %v", err)
			}
			if _, err := b.Subscribe("d", "g", func(_, _, _, s string) { gotStay = append(gotStay, s) }); err != nil {
				t.Fatalf("Subscribe stay: %v", err)
			}

			// 持住派发锁：推送卡在 dl.Lock() 前（= 生产路径的抢占窗口）。
			dl := holdDispatchLock(b, keyOf("d", "g"))

			entered := make(chan struct{})
			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				close(entered)
				fk.push("v1")
			}()
			<-entered
			// 多次让出并短暂等待，确保 goroutine 已走到 dl.Lock()（旧实现在此前
			// 已取完快照，新实现卡在 dl.Lock() 内尚未取快照）。
			for range 16 {
				runtime.Gosched()
			}

			if tc.swap {
				if err := b.Unsubscribe("d", "g", hA); err != nil {
					t.Fatalf("Unsubscribe A: %v", err)
				}
				if _, err := b.Subscribe("d", "g", func(_, _, _, s string) { gotB = append(gotB, s) }); err != nil {
					t.Fatalf("Subscribe B: %v", err)
				}
			}

			dl.Unlock()
			wg.Wait()

			if !slices.Equal(gotA, tc.wantA) {
				t.Errorf("订阅者 A 收到 %v, want %v（A 已摘除/未变，见用例名）", gotA, tc.wantA)
			}
			if !slices.Equal(gotB, tc.wantB) {
				t.Errorf("订阅者 B 收到 %v, want %v（新订阅者不得漏收）", gotB, tc.wantB)
			}
			if !slices.Equal(gotStay, tc.wantStay) {
				t.Errorf("常驻订阅者收到 %v, want %v", gotStay, tc.wantStay)
			}
		})
	}

	t.Run("前次推送在途换订阅者后次推送按新集合顺序投递", func(t *testing.T) {
		fk := &fakeBackend{}
		b := New(fk.hooks())

		v1InCB := make(chan struct{})
		releaseV1 := make(chan struct{})
		var once sync.Once

		var gotA, gotB, gotStay []string
		hA, err := b.Subscribe("d", "g", func(_, _, _, s string) {
			gotA = append(gotA, s)
		})
		if err != nil {
			t.Fatalf("Subscribe A: %v", err)
		}
		if _, err := b.Subscribe("d", "g", func(_, _, _, s string) {
			gotStay = append(gotStay, s)
			if s == "v1" {
				once.Do(func() { close(v1InCB) })
				<-releaseV1
			}
		}); err != nil {
			t.Fatalf("Subscribe stay: %v", err)
		}

		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			fk.push("v1")
		}()
		<-v1InCB // v1 正在回调内，确定持有 dl

		// v1 持锁期间换掉订阅者并推入 v2：v2 必然排在 v1 之后拿 dl 并取新快照。
		if err := b.Unsubscribe("d", "g", hA); err != nil {
			t.Fatalf("Unsubscribe A: %v", err)
		}
		if _, err := b.Subscribe("d", "g", func(_, _, _, s string) {
			gotB = append(gotB, s)
		}); err != nil {
			t.Fatalf("Subscribe B: %v", err)
		}

		v2Started := make(chan struct{})
		wg.Add(1)
		go func() {
			defer wg.Done()
			close(v2Started)
			fk.push("v2")
		}()
		<-v2Started

		close(releaseV1)
		wg.Wait()

		if !slices.Equal(gotA, []string{"v1"}) {
			t.Errorf("订阅者 A 收到 %v, want [v1]", gotA)
		}
		if !slices.Equal(gotB, []string{"v2"}) {
			t.Errorf("订阅者 B 收到 %v, want [v2]", gotB)
		}
		if !slices.Equal(gotStay, []string{"v1", "v2"}) {
			t.Errorf("常驻订阅者收到 %v, want [v1 v2]", gotStay)
		}
	})
}

// TestSlowListenDoesNotBlockOtherKeys 回归（registry#250）：hooks.Listen
// 可能含网络首拉（SDK ListenConfig），此前 Subscribe 全程持 regMu——一个
// key 的首拉挂住会串行阻塞该 client 下**所有 key** 的 Subscribe/
// Unsubscribe。修复后只在 b.mu 内占位、网络调用锁外执行，其他 key 不受
// 影响（同 key 仍由 pending 串行化）。
//
// 变异性负对照：恢复「regMu 覆盖 Listen」后 fast 订阅在 2s 内无法返回。
func TestSlowListenDoesNotBlockOtherKeys(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	b := New(Hooks{
		Listen: func(dataID, _ string, _ ChangeFunc) error {
			if dataID == "slow" {
				once.Do(func() { close(entered) })
				<-release // 模拟网络首拉挂住
			}
			return nil
		},
		Cancel: func(_, _ string) error { return nil },
	})

	slowDone := make(chan error, 1)
	go func() {
		_, err := b.Subscribe("slow", "g", func(_, _, _, _ string) {})
		slowDone <- err
	}()
	<-entered // slow 的 Listen 已在途

	fastDone := make(chan error, 1)
	go func() {
		_, err := b.Subscribe("fast", "g", func(_, _, _, _ string) {})
		fastDone <- err
	}()
	select {
	case err := <-fastDone:
		if err != nil {
			t.Fatalf("fast Subscribe: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("#250：另一 key 的 Subscribe 被在途 Listen 阻塞（regMu 覆盖网络调用）")
	}

	close(release)
	if err := <-slowDone; err != nil {
		t.Fatalf("slow Subscribe: %v", err)
	}
}

// TestSlowCancelDoesNotBlockOtherKeys 同 #250 的 Cancel 面：最后一个订阅者
// 离开时的 hooks.Cancel（SDK CancelListenConfig）同样可能阻塞，不得拖住
// 其他 key 的注册；同 key 的重新订阅则必须等 Cancel 完成后再注册，
// 避免「Cancel 在途时抢先 Listen」被随后的 Cancel 一并取消。
func TestSlowCancelDoesNotBlockOtherKeys(t *testing.T) {
	cancelEntered := make(chan struct{})
	cancelRelease := make(chan struct{})
	var once sync.Once
	slowListenN := atomic.Int32{}
	b := New(Hooks{
		Listen: func(dataID, _ string, _ ChangeFunc) error {
			if dataID == "slow" {
				slowListenN.Add(1)
			}
			return nil
		},
		Cancel: func(dataID, _ string) error {
			if dataID == "slow" {
				once.Do(func() { close(cancelEntered) })
				<-cancelRelease
			}
			return nil
		},
	})

	h, err := b.Subscribe("slow", "g", func(_, _, _, _ string) {})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	cancelDone := make(chan error, 1)
	go func() { cancelDone <- b.Unsubscribe("slow", "g", h) }()
	<-cancelEntered // slow 的 Cancel 已在途

	// 其他 key 不得被 Cancel 阻塞
	fastDone := make(chan error, 1)
	go func() {
		_, err := b.Subscribe("fast", "g", func(_, _, _, _ string) {})
		fastDone <- err
	}()
	select {
	case err := <-fastDone:
		if err != nil {
			t.Fatalf("fast Subscribe: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("#250：另一 key 的 Subscribe 被在途 Cancel 阻塞")
	}

	// 同 key 重新订阅必须等 Cancel 完成（pending 串行化）
	sameKeyDone := make(chan error, 1)
	go func() {
		_, err := b.Subscribe("slow", "g", func(_, _, _, _ string) {})
		sameKeyDone <- err
	}()
	select {
	case err := <-sameKeyDone:
		t.Fatalf("同 key 订阅在 Cancel 在途时提前返回（err=%v）：可能与 Cancel 交错", err)
	case <-time.After(100 * time.Millisecond):
		// 预期：等待 Cancel
	}

	close(cancelRelease)
	if err := <-cancelDone; err != nil {
		t.Fatalf("Unsubscribe: %v", err)
	}
	if err := <-sameKeyDone; err != nil {
		t.Fatalf("同 key 重订阅: %v", err)
	}
	if got := slowListenN.Load(); got != 2 {
		t.Fatalf("同 key 重订阅应重新 Listen 一次（slow 总 2 次）, got %d", got)
	}
}

// TestConcurrentSubscribeSameKeySingleListen 并发首订阅同 key：只有一次
// Listen，全部订阅者拿到句柄并收到后续推送（#250 的占位/等待逻辑）。
func TestConcurrentSubscribeSameKeySingleListen(t *testing.T) {
	listenEntered := make(chan struct{})
	listenRelease := make(chan struct{})
	relayCh := make(chan ChangeFunc, 1)
	var listenN atomic.Int32
	b := New(Hooks{
		Listen: func(_ string, _ string, onChange ChangeFunc) error {
			if listenN.Add(1) == 1 {
				close(listenEntered)
				<-listenRelease // 拉长注册窗口，逼出并发等待路径
			}
			relayCh <- onChange
			return nil
		},
		Cancel: func(_, _ string) error { return nil },
	})

	const n = 4
	var received atomic.Int32
	var wg sync.WaitGroup
	handles := make([]Handle, n)
	errs := make([]error, n)
	for i := range n {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			handles[i], errs[i] = b.Subscribe("d", "g", func(_, _, _, _ string) {
				received.Add(1)
			})
		}(i)
	}
	<-listenEntered
	close(listenRelease)
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("Subscribe[%d]: %v", i, err)
		}
	}
	if got := listenN.Load(); got != 1 {
		t.Fatalf("并发首订阅应只 Listen 一次, got %d", got)
	}
	(<-relayCh)("ns", "g", "d", "v")
	if got := received.Load(); got != n {
		t.Fatalf("全部 %d 个订阅者都应收到推送, got %d", n, got)
	}
	for _, h := range handles {
		if err := b.Unsubscribe("d", "g", h); err != nil {
			t.Fatalf("Unsubscribe: %v", err)
		}
	}
}

// TestForSharedByClient 同 client 身份共享同一桥（跨封装闭合点）。
func TestForSharedByClient(t *testing.T) {
	type fakeClient struct{ name string }
	c := &fakeClient{"shared"}
	defer ResetFor(c)

	fk := &fakeBackend{}
	b1 := For(c, fk.hooks())
	b2 := For(c, fk.hooks())
	if b1 != b2 {
		t.Fatal("同一 client 应拿到同一桥")
	}

	var got []string
	_, _ = b1.Subscribe("d", "g", func(_, _, _, s string) { got = append(got, s) })
	// 第二个「封装」经 b2 订阅：不应触发第二次底层注册。
	_, _ = b2.Subscribe("d", "g", func(_, _, _, _ string) {})
	if listen, _ := fk.counts(); listen != 1 {
		t.Fatalf("跨封装同 key 应共享底层注册, listen=%d", listen)
	}
	fk.push("v")
	if len(got) != 1 {
		t.Fatalf("b1 订阅者应收到推送, got %v", got)
	}
}

// TestUnsubscribeCancelFailureRollsBack 是 #251 的回归钉：Unsubscribe 先摘
// 句柄再锁外 Cancel，Cancel 失败时不回滚——句柄从表里永久消失而底层监听
// 仍活着，订阅成为谁也无法再摘的无主泄漏。修复后失败必须恢复表项：
// 推送仍投递、bridged 保持 true（新订阅不重复 Listen）、同句柄可重试成功。
func TestUnsubscribeCancelFailureRollsBack(t *testing.T) {
	fk := &fakeBackend{}
	b := New(fk.hooks())

	var got []string
	h, err := b.Subscribe("d", "g", func(_, _, _, s string) { got = append(got, s) })
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	if listen, _ := fk.counts(); listen != 1 {
		t.Fatalf("首次订阅应 Listen 一次, got %d", listen)
	}

	// Cancel 失败：必须返回错误，且本地表项回滚（订阅仍有效）。
	fk.mu.Lock()
	fk.cancelErr = errors.New("cancel boom")
	fk.mu.Unlock()
	if uerr := b.Unsubscribe("d", "g", h); uerr == nil {
		t.Fatal("Cancel 失败必须上抛错误")
	}
	fk.push("v1")
	if len(got) != 1 || got[0] != "v1" {
		t.Fatalf("#251: Cancel 失败后订阅应回滚并继续投递, got=%v", got)
	}

	// bridged 已恢复：同 key 新订阅只追加本地表项，不得重复 Listen。
	h2, err := b.Subscribe("d", "g", func(_, _, _, _ string) {})
	if err != nil {
		t.Fatalf("回滚后 Subscribe: %v", err)
	}
	if listen, _ := fk.counts(); listen != 1 {
		t.Fatalf("#251: 回滚后 bridged 应保持 true（不得重复 Listen）, got %d", listen)
	}

	// 同句柄重试（Cancel 恢复）：h 不是最后一个（h2 在），不触 Cancel。
	fk.mu.Lock()
	fk.cancelErr = nil
	fk.mu.Unlock()
	if uerr := b.Unsubscribe("d", "g", h); uerr != nil {
		t.Fatalf("重试 Unsubscribe(h): %v", uerr)
	}
	if _, cancel := fk.counts(); cancel != 1 {
		t.Fatalf("尚有订阅者时不应再次 Cancel, got %d", cancel)
	}

	// 最后一个订阅者离开：Cancel 成功，表项清空、不再投递。
	if uerr := b.Unsubscribe("d", "g", h2); uerr != nil {
		t.Fatalf("Unsubscribe(h2): %v", uerr)
	}
	if _, cancel := fk.counts(); cancel != 2 {
		t.Fatalf("最后订阅者离开应 Cancel（累计 2 次：失败尝试 + 成功）, got %d", cancel)
	}
	fk.push("v2")
	if len(got) != 1 {
		t.Fatalf("取消成功后不应再投递, got=%v", got)
	}
}

// TestUnsubscribeCancelFailureDirectRetry 覆盖「唯一订阅者」路径：Cancel
// 失败回滚后，同句柄重试必须能重新走 Cancel 并成功收尾（#251）。
func TestUnsubscribeCancelFailureDirectRetry(t *testing.T) {
	fk := &fakeBackend{}
	b := New(fk.hooks())
	h, err := b.Subscribe("d", "g", func(_, _, _, _ string) {})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	fk.mu.Lock()
	fk.cancelErr = errors.New("cancel boom")
	fk.mu.Unlock()
	if uerr := b.Unsubscribe("d", "g", h); uerr == nil {
		t.Fatal("Cancel 失败必须上抛错误")
	}

	fk.mu.Lock()
	fk.cancelErr = nil
	fk.mu.Unlock()
	if uerr := b.Unsubscribe("d", "g", h); uerr != nil {
		t.Fatalf("Cancel 恢复后重试应成功: %v", uerr)
	}
	if _, cancel := fk.counts(); cancel != 2 {
		t.Fatalf("重试应再次调用 Cancel（累计 2 次）, got %d", cancel)
	}
	// 收尾后句柄幂等且不再触发 Cancel。
	if uerr := b.Unsubscribe("d", "g", h); uerr != nil {
		t.Fatalf("重复摘应幂等 nil, got %v", uerr)
	}
	if _, cancel := fk.counts(); cancel != 2 {
		t.Fatalf("已收尾句柄不应再 Cancel, got %d", cancel)
	}
}

// TestRemoveDropsBridge 覆盖 #251 新增的生产清理入口：Remove 后同一 client
// 的 For 重建新桥（全局表不再永久持有 client 与订阅表）。
func TestRemoveDropsBridge(t *testing.T) {
	type fakeClient struct{ id int }
	c := &fakeClient{id: 1}
	defer Remove(c)

	fk := &fakeBackend{}
	b1 := For(c, fk.hooks())
	Remove(c)
	b2 := For(c, fk.hooks())
	if b1 == b2 {
		t.Fatal("#251: Remove 后 For 应重建桥")
	}
	if _, err := b2.Subscribe("d", "g", func(_, _, _, _ string) {}); err != nil {
		t.Fatalf("新桥 Subscribe: %v", err)
	}
	if listen, _ := fk.counts(); listen != 1 {
		t.Fatalf("新桥应独立注册底层监听, got %d", listen)
	}
}

// TestUnsubscribeCleansInternalTables 是第七轮审计 Lane-4#4 的回归钉
// （按 registry#414/#415 修订）：最后一个订阅者离开时 subs/bridged/pending
// 三张表对该 key 全部回收（白盒断言，仓内测试为同包白盒惯例）；但 per-key
// dispatches 派发互斥量（及 epochs 代数项）**不随摘空删除**——在途旧 relay
// 仍可能握着旧锁，删后重建会让旧/新两代 relay 各持一把锁并发投递。另一 key
// 仍活跃时其表项不受影响。
func TestUnsubscribeCleansInternalTables(t *testing.T) {
	fk := &fakeBackend{}
	b := New(fk.hooks())

	// 邻居 key 常驻：验证回收只作用于摘空的 key。
	nh, err := b.Subscribe("nd", "g", func(_, _, _, _ string) {})
	if err != nil {
		t.Fatalf("邻居 key Subscribe: %v", err)
	}
	defer func() {
		if uerr := b.Unsubscribe("nd", "g", nh); uerr != nil {
			t.Errorf("邻居 key Unsubscribe: %v", uerr)
		}
	}()

	const rounds = 50
	for i := 0; i < rounds; i++ {
		h, err := b.Subscribe("d", "g", func(_, _, _, _ string) {})
		if err != nil {
			t.Fatalf("round %d Subscribe: %v", i, err)
		}
		// 推送一次让 relay 经 lockFor 懒建派发锁（验证其摘空后仍保留）。
		fk.push("v")
		if err := b.Unsubscribe("d", "g", h); err != nil {
			t.Fatalf("round %d Unsubscribe: %v", i, err)
		}
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.subs) != 1 {
		t.Errorf("subs 应只剩邻居 key 一项, got %d", len(b.subs))
	}
	if _, ok := b.subs[keyOf("nd", "g")]; !ok {
		t.Error("邻居 key 的订阅表项不得被误删")
	}
	// subs/bridged/pending 对摘空的 key 不得驻留（白盒按 key 断言；邻居 key
	// 的 bridged 表项仍活跃、合法保留）。
	if _, ok := b.bridged[keyOf("d", "g")]; ok {
		t.Error("Lane-4#4: 摘空后 bridged 表项应回收（此前 false 哨兵永驻）")
	}
	if _, ok := b.bridged[keyOf("nd", "g")]; !ok {
		t.Error("邻居 key 的 bridged 表项不得被误删")
	}
	// 派发锁与代数项按 registry#415 保留（跨代共用同一把锁），不随摘空回收。
	if _, ok := b.dispatches[keyOf("d", "g")]; !ok {
		t.Error("#415: 摘空后 dispatches 派发互斥量应保留（跨代共用同一把锁，删后重建会让两代并发）")
	}
	if _, ok := b.dispatches[keyOf("nd", "g")]; ok {
		t.Error("未被推送过的邻居 key 不应凭空产生 dispatches 表项")
	}
	if len(b.pending) != 0 {
		t.Errorf("pending 占位应全部收口, got %d", len(b.pending))
	}
}

// TestCleanedTablesResubscribeRebuilds 钉住回收后的重建语义：表项
// 摘空清理后再订阅必须走既有懒初始化路径——重新 Listen 底层、推送照常
// 投递；派发锁保留同一把（registry#415：跨代共用，保证摘空重订阅窗口里
// 旧在途 relay 与新 relay 仍严格串行）。
func TestCleanedTablesResubscribeRebuilds(t *testing.T) {
	fk := &fakeBackend{}
	b := New(fk.hooks())

	h1, err := b.Subscribe("d", "g", func(_, _, _, _ string) {})
	if err != nil {
		t.Fatalf("首次 Subscribe: %v", err)
	}
	err = b.Unsubscribe("d", "g", h1)
	if err != nil {
		t.Fatalf("首次 Unsubscribe: %v", err)
	}
	if listen, _ := fk.counts(); listen != 1 {
		t.Fatalf("首轮应 Listen 一次, got %d", listen)
	}

	// 清理后再注册：重新走底层 Listen（bridged 表项已摘，首订阅者语义）。
	var got string
	done := make(chan struct{}, 1)
	h2, err := b.Subscribe("d", "g", func(_, _, _, s string) {
		got = s
		done <- struct{}{}
	})
	if err != nil {
		t.Fatalf("清理后 Subscribe: %v", err)
	}
	if listen, _ := fk.counts(); listen != 2 {
		t.Fatalf("清理后再注册应重新 Listen（首订阅者语义）, got %d", listen)
	}
	fk.push("after-clean")
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("清理重建后推送未投递")
	}
	if got != "after-clean" {
		t.Fatalf("投递内容 = %q, want after-clean", got)
	}
	if err := b.Unsubscribe("d", "g", h2); err != nil {
		t.Fatalf("收尾 Unsubscribe: %v", err)
	}

	// 表项回收面：subs/bridged/pending 收口；派发锁与代数项不随摘空删除
	// （registry#414/#415：在途旧 relay 仍可能握锁，重建会让两代各持一把锁）。
	b.mu.Lock()
	residual := len(b.subs) + len(b.bridged) + len(b.pending)
	dlAfter := b.dispatches[keyOf("d", "g")]
	epochAfter := b.epochs[keyOf("d", "g")]
	b.mu.Unlock()
	if residual != 0 {
		t.Fatalf("派发后收尾 subs/bridged/pending 应全部回收, residual=%d", residual)
	}
	if dlAfter == nil {
		t.Fatal("#415: 摘空后 dispatches 派发锁应保留（跨代共用同一把锁）")
	}
	if epochAfter == 0 {
		t.Fatal("#415: 摘空后 epochs 代数项应保留（旧代 relay 比对用）")
	}
}

// TestUnsubscribeCancelFailureRollbackKeepsDispatchLock 是 registry#414 的
// 回归钉：Unsubscribe 曾在调 hooks.Cancel **之前**就 delete(dispatches, k)，
// Cancel 失败回滚只恢复 subs/bridged 而漏恢复派发锁——失败后同一 key 的下一次
// 推送经 lockFor 懒建出新的互斥量，与 Cancel 在途时仍握着旧锁的慢回调并发。
// 修复后 Cancel 成功前不摘派发锁：失败回滚前后 lockFor(k) 必须返回同一指针。
func TestUnsubscribeCancelFailureRollbackKeepsDispatchLock(t *testing.T) {
	fk := &fakeBackend{}
	b := New(fk.hooks())

	var got []string
	h, err := b.Subscribe("d", "g", func(_, _, _, s string) { got = append(got, s) })
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	k := keyOf("d", "g")

	// 推送一次让 relay 经 lockFor 懒建派发锁（lockFor 之前的 dispatches 无该 key）。
	fk.push("v0")
	b.mu.Lock()
	before := b.dispatches[k]
	b.mu.Unlock()
	if before == nil {
		t.Fatal("setup: 推送后应有 dispatches[k]")
	}

	fk.mu.Lock()
	fk.cancelErr = errors.New("cancel boom")
	fk.mu.Unlock()
	if uerr := b.Unsubscribe("d", "g", h); uerr == nil {
		t.Fatal("Cancel 失败必须上抛错误")
	}

	// 失败回滚后派发锁必须原样保留（同一指针），不得换新锁。
	b.mu.Lock()
	after := b.lockFor(k)
	b.mu.Unlock()
	if after != before {
		t.Fatalf("#414: Cancel 失败回滚后 lockFor(k) 换成了新互斥量（before=%p after=%p）——同 key 派发锁丢失", before, after)
	}

	// 回滚后的订阅仍有效且沿用同一把锁派发。
	fk.push("v1")
	if len(got) != 2 || got[1] != "v1" {
		t.Fatalf("Cancel 失败回滚后订阅应继续投递 v1, got=%v", got)
	}

	// 取消恢复后重试成功：派发锁不随摘空回收（registry#415：在途旧 relay
	// 仍可能握锁，删后重建会让两代各持一把锁并发）——仍为同一指针。
	fk.mu.Lock()
	fk.cancelErr = nil
	fk.mu.Unlock()
	if uerr := b.Unsubscribe("d", "g", h); uerr != nil {
		t.Fatalf("Cancel 恢复后重试应成功: %v", uerr)
	}
	b.mu.Lock()
	afterSuccess := b.dispatches[k]
	b.mu.Unlock()
	if afterSuccess != before {
		t.Errorf("#415: Cancel 成功后 dispatches 派发锁应保留为同一指针（before=%p after=%p）", before, afterSuccess)
	}
}

// TestUnsubscribeCancelFailureRollbackSerialDispatch 是 registry#414 的并发
// 回归钉：快速路径上「旧回调阻塞持锁 → 末订阅者 Unsubscribe 且 Cancel 失败
// 回滚 → 新推送」不得同 key 并行投递。修复前失败回滚丢了 dispatches[k]，
// 新推送的 relay 经 lockFor 懒建新锁，与仍阻塞在旧锁上的回调并发进入。
func TestUnsubscribeCancelFailureRollbackSerialDispatch(t *testing.T) {
	fk := &fakeBackend{}
	b := New(fk.hooks())

	var inCB, maxIn atomic.Int32
	entered := make(chan string, 4)
	releaseV1 := make(chan struct{})
	h, err := b.Subscribe("d", "g", func(_, _, _, s string) {
		cur := inCB.Add(1)
		for {
			prev := maxIn.Load()
			if cur <= prev || maxIn.CompareAndSwap(prev, cur) {
				break
			}
		}
		entered <- s
		if s == "v1" {
			<-releaseV1
		}
		inCB.Add(-1)
	})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	push1Done := make(chan struct{})
	go func() {
		defer close(push1Done)
		fk.push("v1")
	}()
	if s := <-entered; s != "v1" {
		t.Fatalf("setup: 首次回调收到 %q, want v1", s)
	}

	// v1 回调仍阻塞（持有派发锁）时摘最后一个订阅者，并令 Cancel 失败回滚。
	fk.mu.Lock()
	fk.cancelErr = errors.New("cancel boom")
	fk.mu.Unlock()
	if uerr := b.Unsubscribe("d", "g", h); uerr == nil {
		t.Fatal("Cancel 失败必须上抛错误")
	}

	push2Done := make(chan struct{})
	go func() {
		defer close(push2Done)
		fk.push("v2")
	}()

	// 串行契约：v1 未返回前 v2 不得进入订阅者回调。
	early := false
	select {
	case s := <-entered:
		early = true
		_ = s
	case <-time.After(150 * time.Millisecond):
	}

	close(releaseV1)
	if !early {
		if s := <-entered; s != "v2" {
			t.Errorf("回滚后新推送应投递 v2, got %q", s)
		}
	}
	<-push1Done
	<-push2Done

	if early {
		t.Fatalf("#414: 回滚后的新推送在旧回调未返回时并发进入（峰值并发=%d）——dispatches[k] 回滚丢失后 lockFor 懒建了新锁", maxIn.Load())
	}
	if got := maxIn.Load(); got != 1 {
		t.Fatalf("同 key 派发必须串行, 并发峰值=%d", got)
	}
}

// TestSameKeyDispatchSerialAcrossResubscribe 是 registry#415 的回归钉（并发
// 投递面）：最后一个订阅者 Unsubscribe 成功后旧 relay 仍可能在途持有派发锁
// 执行慢回调；重新订阅产生的新 relay 此前经 lockFor 懒建了**另一把**锁，
// 两代 relay 并发投递。修复后派发锁跨代共用：旧回调未返回前新订阅者的回调
// 不得进入。
func TestSameKeyDispatchSerialAcrossResubscribe(t *testing.T) {
	var mu sync.Mutex
	var relays []ChangeFunc
	hooks := Hooks{
		Listen: func(_, _ string, onChange ChangeFunc) error {
			mu.Lock()
			relays = append(relays, onChange)
			mu.Unlock()
			return nil
		},
		Cancel: func(_, _ string) error { return nil },
	}
	b := New(hooks)

	var inCB, maxIn atomic.Int32
	entered := make(chan string, 4)
	releaseA := make(chan struct{})
	doneA := make(chan struct{})
	hA, err := b.Subscribe("d", "g", func(_, _, _, s string) {
		cur := inCB.Add(1)
		for {
			prev := maxIn.Load()
			if cur <= prev || maxIn.CompareAndSwap(prev, cur) {
				break
			}
		}
		entered <- s
		if s == "v1" {
			<-releaseA
			close(doneA)
		}
		inCB.Add(-1)
	})
	if err != nil {
		t.Fatalf("Subscribe A: %v", err)
	}
	mu.Lock()
	relay1 := relays[0]
	mu.Unlock()

	push1Done := make(chan struct{})
	go func() {
		defer close(push1Done)
		relay1("ns", "g", "d", "v1")
	}()
	if s := <-entered; s != "v1" {
		t.Fatalf("setup: A 回调收到 %q, want v1", s)
	}

	// A 的回调仍阻塞（占住旧派发锁）时摘除最后一个订阅者（Cancel 成功），
	// 再立刻重新订阅 B：桥重新 Listen，新的 relay 闭包注册。
	if uerr := b.Unsubscribe("d", "g", hA); uerr != nil {
		t.Fatalf("Unsubscribe A: %v", uerr)
	}
	var gotB []string
	if _, err := b.Subscribe("d", "g", func(_, _, _, s string) {
		cur := inCB.Add(1)
		for {
			prev := maxIn.Load()
			if cur <= prev || maxIn.CompareAndSwap(prev, cur) {
				break
			}
		}
		entered <- s
		gotB = append(gotB, s)
		inCB.Add(-1)
	}); err != nil {
		t.Fatalf("Subscribe B: %v", err)
	}
	mu.Lock()
	relay2 := relays[len(relays)-1]
	mu.Unlock()

	push2Done := make(chan struct{})
	go func() {
		defer close(push2Done)
		relay2("ns", "g", "d", "v2")
	}()

	// 串行契约：A 的回调未返回前 B 的回调不得进入。
	early := false
	select {
	case <-entered:
		early = true
	case <-time.After(200 * time.Millisecond):
	}

	close(releaseA)
	<-doneA
	if !early {
		if s := <-entered; s != "v2" {
			t.Errorf("重订阅后 B 应收到 v2, got %q", s)
		}
	}
	<-push1Done
	<-push2Done

	if early {
		t.Fatalf("#415: 摘空重订阅后同 key 派发并发（峰值并发=%d）——旧 relay 仍握旧派发锁、新 relay 经 lockFor 懒建了新锁", maxIn.Load())
	}
	if got := maxIn.Load(); got != 1 {
		t.Fatalf("同 key 派发必须串行, 并发峰值=%d", got)
	}
	if len(gotB) != 1 || gotB[0] != "v2" {
		t.Errorf("新订阅者 B 收到 %v, want [v2]", gotB)
	}
}

// TestStaleRelayDropsAfterResubscribe 是 registry#415 的回归钉（旧值后到/
// 乱序面）：旧 relay 的一次调用排在派发锁上（尚未取订阅快照）时摘空、重新
// 订阅并投递新值；旧 relay 随后拿到锁若快照到**新代**订阅者，就会把旧值
// 投到新值之后。修复后 relay 携带注册时的代数，取得锁后比对不相等即丢弃。
func TestStaleRelayDropsAfterResubscribe(t *testing.T) {
	var mu sync.Mutex
	var relays []ChangeFunc
	hooks := Hooks{
		Listen: func(_, _ string, onChange ChangeFunc) error {
			mu.Lock()
			relays = append(relays, onChange)
			mu.Unlock()
			return nil
		},
		Cancel: func(_, _ string) error { return nil },
	}
	b := New(hooks)
	k := keyOf("d", "g")

	hA, err := b.Subscribe("d", "g", func(_, _, _, _ string) {
		t.Error("已摘除的订阅者 A 不得再收到投递")
	})
	if err != nil {
		t.Fatalf("Subscribe A: %v", err)
	}
	mu.Lock()
	relay1 := relays[0]
	mu.Unlock()

	// 持住派发锁，让旧 relay 的调用排在 dl.Lock() 上（尚未取快照）。
	dl := holdDispatchLock(b, k)

	staleDone := make(chan struct{})
	go func() {
		defer close(staleDone)
		relay1("ns", "g", "d", "v1-stale")
	}()
	for range 32 {
		runtime.Gosched()
	}

	// 摘掉旧订阅者（Cancel 成功）→ 重新订阅 B（新代 relay）。
	if uerr := b.Unsubscribe("d", "g", hA); uerr != nil {
		t.Fatalf("Unsubscribe A: %v", uerr)
	}
	bGot := make(chan string, 4)
	if _, err := b.Subscribe("d", "g", func(_, _, _, s string) {
		bGot <- s
	}); err != nil {
		t.Fatalf("Subscribe B: %v", err)
	}
	mu.Lock()
	relay2 := relays[len(relays)-1]
	mu.Unlock()

	// 新代 relay 也被同一把保留的派发锁挡在 dl.Lock() 上（#415：锁不重建）。
	newDone := make(chan struct{})
	go func() {
		defer close(newDone)
		relay2("ns", "g", "d", "v2")
	}()
	for range 32 {
		runtime.Gosched()
	}
	dl.Unlock()
	<-staleDone
	<-newDone

	close(bGot)
	var got []string
	for s := range bGot {
		got = append(got, s)
	}
	if !slices.Equal(got, []string{"v2"}) {
		t.Fatalf("#415: 新订阅者 B 收到 %v, want [v2]（旧代 relay 的滞后投递必须丢弃，不得落在新值之后）", got)
	}
}
