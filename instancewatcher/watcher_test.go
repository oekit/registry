package instancewatcher

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/oekit/concurrency/async"
	"github.com/oekit/registry"
	registrymocks "github.com/oekit/registry/registrymocks"
)

func TestNewInstanceWatcher_PanicsOnNilDiscoverer(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Error("expected panic for nil discoverer")
		}
	}()
	NewInstanceWatcher(nil)
}

func TestNewInstanceWatcher_Defaults(t *testing.T) {
	disc := &registrymocks.Discoverer{InstancesMap: make(map[string][]registry.Instance)}
	h := NewInstanceWatcher(disc)

	if h.interval != 10*time.Second {
		t.Errorf("interval = %v, want 10s", h.interval)
	}
	if h.discoverTimeout != DefaultDiscoverTimeout {
		t.Errorf("discoverTimeout = %v, want default %v (#231)", h.discoverTimeout, DefaultDiscoverTimeout)
	}
	if len(h.services) != 0 {
		t.Errorf("len(services) = %d, want 0", len(h.services))
	}
	if h.cache == nil {
		t.Error("cache must be initialized")
	}
}

func TestNewInstanceWatcher_WithOptions(t *testing.T) {
	disc := &registrymocks.Discoverer{InstancesMap: make(map[string][]registry.Instance)}
	called := false

	h := NewInstanceWatcher(disc,
		WithWatchInterval(5*time.Second),
		WithWatchServices("svc-a", "svc-b"),
		WithWatchCallback(func(evt InstanceEvent) { called = true }),
	)

	if h.interval != 5*time.Second {
		t.Errorf("interval = %v, want 5s", h.interval)
	}
	if len(h.services) != 2 {
		t.Errorf("len(services) = %d, want 2", len(h.services))
	}
	if len(h.callbacks) != 1 {
		t.Errorf("len(callbacks) = %d, want 1", len(h.callbacks))
	}
	_ = called
}

// TestWithWatchInterval_NonPositivePanics 回归（hertz#218）：非正间隔必须
// **构造期** panic。此前无校验，0/负值存活到 Start 内 time.NewTicker 才
// panic("non-positive interval for NewTicker")，而 Start 由业务自行起
// goroutine 调用，panic 未包 recover 即进程退出。fail-fast 口径对齐
// NewInstanceWatcher 的 nil discoverer。
func TestWithWatchInterval_NonPositivePanics(t *testing.T) {
	disc := &registrymocks.Discoverer{InstancesMap: make(map[string][]registry.Instance)}
	for name, d := range map[string]time.Duration{"zero": 0, "negative": -time.Second} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if r := recover(); r == nil {
					t.Errorf("WithWatchInterval(%v) must panic at construction (构造期 fail-fast, hertz#218)", d)
				}
			}()
			NewInstanceWatcher(disc, WithWatchInterval(d))
		})
	}
}

// TestWithWatchInterval_PositiveAccepted 钉住合法间隔不受构造期校验影响。
func TestWithWatchInterval_PositiveAccepted(t *testing.T) {
	disc := &registrymocks.Discoverer{InstancesMap: make(map[string][]registry.Instance)}
	h := NewInstanceWatcher(disc, WithWatchInterval(time.Millisecond))
	if h.interval != time.Millisecond {
		t.Errorf("interval = %v, want %v", h.interval, time.Millisecond)
	}
}

func TestInstanceWatcher_GetHealthyInstances_Empty(t *testing.T) {
	disc := &registrymocks.Discoverer{InstancesMap: make(map[string][]registry.Instance)}
	h := NewInstanceWatcher(disc)

	instances := h.GetHealthyInstances("nonexistent")
	if len(instances) != 0 {
		t.Errorf("len(instances) = %d, want 0", len(instances))
	}
}

func TestInstanceWatcher_GetHealthyInstances_Cached(t *testing.T) {
	disc := &registrymocks.Discoverer{InstancesMap: make(map[string][]registry.Instance)}
	h := NewInstanceWatcher(disc)

	h.mu.Lock()
	h.cache["svc-a"] = []registry.Instance{
		{IP: "10.0.0.1", Port: 8080},
	}
	h.mu.Unlock()

	instances := h.GetHealthyInstances("svc-a")
	if len(instances) != 1 {
		t.Fatalf("len(instances) = %d, want 1", len(instances))
	}
	if instances[0].IP != "10.0.0.1" {
		t.Errorf("IP = %q, want %q", instances[0].IP, "10.0.0.1")
	}
}

func TestInstanceWatcher_GetHealthyInstances_ReturnsCopy(t *testing.T) {
	disc := &registrymocks.Discoverer{InstancesMap: make(map[string][]registry.Instance)}
	h := NewInstanceWatcher(disc)

	h.mu.Lock()
	h.cache["svc-a"] = []registry.Instance{
		{IP: "10.0.0.1", Port: 8080},
	}
	h.mu.Unlock()

	instances1 := h.GetHealthyInstances("svc-a")
	instances2 := h.GetHealthyInstances("svc-a")

	// Modify first result
	if len(instances1) > 0 {
		instances1[0].IP = "modified"
	}

	// Second result should be unaffected
	if instances2[0].IP != "10.0.0.1" {
		t.Errorf("IP = %q, want %q (second read must be unaffected)", instances2[0].IP, "10.0.0.1")
	}
}

func TestInstanceWatcher_StartStop(t *testing.T) {
	disc := &registrymocks.Discoverer{InstancesMap: map[string][]registry.Instance{
		"svc-a": {{IP: "10.0.0.1", Port: 8080}},
	}}
	h := NewInstanceWatcher(disc,
		WithWatchInterval(50*time.Millisecond),
		WithWatchServices("svc-a"),
	)

	ctx, cancel := context.WithCancel(context.Background())
	go h.Start(ctx)

	time.Sleep(100 * time.Millisecond)
	cancel()
	h.Stop()

	instances := h.GetHealthyInstances("svc-a")
	if len(instances) != 1 {
		t.Fatalf("len(instances) = %d, want 1", len(instances))
	}
}

// TestInstanceWatcher_StartNilCtx nil ctx 不得 panic（#231）：入口经
// contextx.OrBackground 兜底为 Background 后正常轮询，经 Stop 正常退出。
// 修复前 nil 进 select 的 ctx.Done() 直接 nil 解引用 panic。
func TestInstanceWatcher_StartNilCtx(t *testing.T) {
	disc := &registrymocks.Discoverer{InstancesMap: map[string][]registry.Instance{
		"svc-a": {{IP: "10.0.0.1", Port: 8080}},
	}}
	h := NewInstanceWatcher(disc,
		WithWatchInterval(50*time.Millisecond),
		WithWatchServices("svc-a"),
	)

	done := make(chan struct{})
	go func() {
		defer close(done)
		//nolint:staticcheck // SA1012 故意传 nil，验证 nil ctx 兜底不 panic（#231）
		h.Start(nil)
	}()

	h.Stop()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Start(nil) 未在 Stop 后返回（nil ctx 应按 Background 正常运转）")
	}

	instances := h.GetHealthyInstances("svc-a")
	if len(instances) != 1 {
		t.Fatalf("len(instances) = %d, want 1", len(instances))
	}
}

func TestInstanceWatcher_CallbackTriggered(t *testing.T) {
	disc := &registrymocks.Discoverer{InstancesMap: map[string][]registry.Instance{
		"svc-a": {{IP: "10.0.0.1", Port: 8080}},
	}}

	var mu sync.Mutex
	var events []InstanceEvent
	h := NewInstanceWatcher(disc,
		WithWatchInterval(50*time.Millisecond),
		WithWatchServices("svc-a"),
		WithWatchCallback(func(evt InstanceEvent) {
			mu.Lock()
			events = append(events, evt)
			mu.Unlock()
		}),
	)

	ctx, cancel := context.WithCancel(context.Background())
	go h.Start(ctx)

	time.Sleep(150 * time.Millisecond)
	cancel()
	h.Stop()

	mu.Lock()
	defer mu.Unlock()
	if len(events) == 0 {
		t.Error("expected at least one callback event")
		return
	}
	if events[0].Service != "svc-a" {
		t.Errorf("Service = %q, want %q", events[0].Service, "svc-a")
	}
}

func TestInstanceWatcher_StopIdempotent(t *testing.T) {
	disc := &registrymocks.Discoverer{InstancesMap: make(map[string][]registry.Instance)}
	h := NewInstanceWatcher(disc)

	h.Stop()
	h.Stop() // Should not panic
}

func TestInstancesChanged_DifferentLength(t *testing.T) {
	a := []registry.Instance{{IP: "10.0.0.1", Port: 8080}}
	b := []registry.Instance{{IP: "10.0.0.1", Port: 8080}, {IP: "10.0.0.2", Port: 8080}}
	if !instancesChanged(a, b) {
		t.Error("expected true for different length")
	}
}

func TestInstancesChanged_DifferentIP(t *testing.T) {
	a := []registry.Instance{{IP: "10.0.0.1", Port: 8080}}
	b := []registry.Instance{{IP: "10.0.0.2", Port: 8080}}
	if !instancesChanged(a, b) {
		t.Error("expected true for different IP")
	}
}

func TestInstancesChanged_DifferentPort(t *testing.T) {
	a := []registry.Instance{{IP: "10.0.0.1", Port: 8080}}
	b := []registry.Instance{{IP: "10.0.0.1", Port: 9090}}
	if !instancesChanged(a, b) {
		t.Error("expected true for different port")
	}
}

func TestInstancesChanged_Same(t *testing.T) {
	a := []registry.Instance{{IP: "10.0.0.1", Port: 8080}}
	b := []registry.Instance{{IP: "10.0.0.1", Port: 8080}}
	if instancesChanged(a, b) {
		t.Error("expected false for same instances")
	}
}

func TestInstancesChanged_BothEmpty(t *testing.T) {
	if instancesChanged(nil, nil) {
		t.Error("expected false for both empty")
	}
}

func TestGetHealthyInstances_MetadataIsolation(t *testing.T) {
	watcher := &InstanceWatcher{
		cache: map[string][]registry.Instance{
			"svc": {
				{Service: "svc", IP: "10.0.0.1", Port: 8080, Metadata: map[string]string{"version": "v1"}},
			},
		},
	}

	instances1 := watcher.GetHealthyInstances("svc")
	instances2 := watcher.GetHealthyInstances("svc")

	instances1[0].Metadata["version"] = "mutated"
	instances1[0].Metadata["injected"] = "bad"

	if instances2[0].Metadata["version"] != "v1" {
		t.Errorf("cache corrupted: got version=%q, want %q", instances2[0].Metadata["version"], "v1")
	}
	if _, ok := instances2[0].Metadata["injected"]; ok {
		t.Error("cache corrupted: injected key leaked from caller mutation")
	}
}

func TestEventTypes(t *testing.T) {
	if EventAdded != EventType(0) {
		t.Errorf("EventAdded = %d, want 0", EventAdded)
	}
	if EventRemoved != EventType(1) {
		t.Errorf("EventRemoved = %d, want 1", EventRemoved)
	}
	if EventChanged != EventType(2) {
		t.Errorf("EventChanged = %d, want 2", EventChanged)
	}
}

// waitFor 轮询等待条件成立（同步测试辅助，deadline 内不成立即 fatal）。
func waitFor(t *testing.T, d time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met within deadline")
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// TestInstanceWatcher_SkipRoundDoesNotConsumeChange 是 hertz#133 的回归测试：
// 回调派发被跳过的轮次（上一轮回调仍在异步执行、未排空）里发生的实例变更
// **不得被 cache 消费掉**。
//
// 旧实现先 `h.cache[svc] = copied` 再判 pending-skip：挂死/慢回调期间注册中心
// 发生的变更进了 cache 但派发被跳过；回调恢复后下一轮 diff（prev 已是新值）
// 为 false——变更永久丢失，订阅方停留在旧实例集且无重试/补发。
//
// 复现路径（对齐 issue 实测：interval=200ms、回调睡 6s、t=600ms 注入第二实例）：
//  1. 首轮派发 Added（1 实例），回调挂在 release 上（模拟慢/挂死回调）；
//  2. 注册中心新增第二实例，第二轮 checkService 因 inflight>0 跳过派发——
//     此刻 cache 必须仍是 1 实例（变更未被消费）；
//  3. 放行首轮回调、排空后第三轮重 diff：变更被重新发现并派发（Changed，2 实例），
//     cache 推进为 2。
func TestInstanceWatcher_SkipRoundDoesNotConsumeChange(t *testing.T) {
	disc := &registrymocks.Discoverer{InstancesMap: map[string][]registry.Instance{
		"svc-a": {{IP: "10.0.0.1", Port: 8080}},
	}}

	events := make(chan InstanceEvent, 16)
	release := make(chan struct{})
	h := NewInstanceWatcher(disc,
		WithWatchServices("svc-a"),
		WithWatchCallback(func(evt InstanceEvent) {
			if len(evt.Instances) == 1 {
				// 首轮回调挂起，制造「上一轮派发仍在异步执行」
				<-release
			}
			events <- evt
		}),
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 第一轮：派发决策同步完成，回调在独立 goroutine 异步执行（hertz#167），
	// checkService 立即返回（外层 GoSafe 包装保留，证明调用方不再被拖住）。
	firstDone := make(chan struct{})
	async.GoSafe(func() {
		h.checkService(ctx, "svc-a")
		close(firstDone)
	})

	// 等回调真正进入挂起态（inflight>0 时 Discover 已返回，之后对
	// disc.InstancesMap 的写入不会与 Discover 竞争）。
	waitFor(t, 2*time.Second, func() bool {
		v, ok := h.inflight.Load("svc-a")
		return ok && v.(*atomic.Int32).Load() > 0
	})

	// 注册中心变更：新增第二实例（发生在回调挂起期间）。
	disc.InstancesMap["svc-a"] = []registry.Instance{
		{IP: "10.0.0.1", Port: 8080},
		{IP: "10.0.0.2", Port: 8080},
	}

	// 第二轮：inflight>0 → 跳过派发。核心回归断言：跳过轮不得消费变更。
	h.checkService(ctx, "svc-a")
	if got := len(h.GetHealthyInstances("svc-a")); got != 1 {
		t.Fatalf("skip round consumed the change into cache: cached = %d instances, want 1", got)
	}

	// 放行首轮回调并等 inflight 排空。
	close(release)
	<-firstDone
	waitFor(t, 2*time.Second, func() bool {
		v, ok := h.inflight.Load("svc-a")
		return !ok || v.(*atomic.Int32).Load() == 0
	})

	// 第三轮：重 diff（prev=1 vs current=2）→ 变更重新派发。
	h.checkService(ctx, "svc-a")

	// 首轮 Added（回调放行后才投递）。
	select {
	case evt := <-events:
		if evt.Type != EventAdded || len(evt.Instances) != 1 {
			t.Fatalf("first event = %v (len %d), want Added with 1 instance", evt.Type, len(evt.Instances))
		}
	case <-time.After(2 * time.Second):
		t.Fatal("first event not delivered after release")
	}
	// 被跳过轮次的变更必须补发——旧实现在此永久丢失。
	select {
	case evt := <-events:
		if evt.Type != EventChanged || len(evt.Instances) != 2 {
			t.Fatalf("redispatched event = %v (len %d), want Changed with 2 instances", evt.Type, len(evt.Instances))
		}
	case <-time.After(2 * time.Second):
		t.Fatal("change permanently lost: no redispatch after callback drained (hertz#133)")
	}
	if got := len(h.GetHealthyInstances("svc-a")); got != 2 {
		t.Fatalf("cache after redispatch = %d instances, want 2", got)
	}
}

// evt.Instances 是缓存专属深拷贝（review L8），hertz#167 后进一步是回调专属
// 深拷贝：回调中修改事件实例（含 Metadata map）不得污染 h.cache，也不得
// 影响下一次轮询的 prev diff 基线。若事件别名缓存，第一次回调的修改会让
// 第二次轮询误报 instancesChanged。
func TestInstanceWatcher_CallbackMutationDoesNotCorruptCache(t *testing.T) {
	disc := &registrymocks.Discoverer{InstancesMap: map[string][]registry.Instance{
		"svc-a": {{Service: "svc-a", IP: "10.0.0.1", Port: 8080, Metadata: map[string]string{"version": "v1"}}},
	}}

	var mu sync.Mutex
	eventCount := 0
	h := NewInstanceWatcher(disc,
		WithWatchServices("svc-a"),
		WithWatchCallback(func(evt InstanceEvent) {
			// 恶意/无意的回调修改：改 slice 元素与共享 Metadata map
			evt.Instances[0].IP = "hacked"
			evt.Instances[0].Metadata["version"] = "mutated"
			evt.Instances[0].Metadata["injected"] = "bad"
			mu.Lock()
			eventCount++
			mu.Unlock()
		}),
	)

	// 第一次轮询：触发事件（回调异步执行，hertz#167，等回调跑完再断言）
	h.checkService(context.Background(), "svc-a")
	waitFor(t, 2*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return eventCount == 1
	})

	// 缓存必须保持原值
	cached := h.GetHealthyInstances("svc-a")
	if len(cached) != 1 {
		t.Fatalf("expected 1 cached instance, got %d", len(cached))
	}
	if cached[0].IP != "10.0.0.1" {
		t.Errorf("cache corrupted via event slice: IP = %q, want %q", cached[0].IP, "10.0.0.1")
	}
	if cached[0].Metadata["version"] != "v1" {
		t.Errorf("cache corrupted via event metadata: version = %q, want %q", cached[0].Metadata["version"], "v1")
	}
	if _, ok := cached[0].Metadata["injected"]; ok {
		t.Error("cache corrupted: injected key leaked from callback mutation")
	}

	// 第二次轮询：实例未变化，不得因回调的修改误报第二个事件
	h.checkService(context.Background(), "svc-a")
	time.Sleep(50 * time.Millisecond)
	mu.Lock()
	gotCount := eventCount
	mu.Unlock()
	if gotCount != 1 {
		t.Errorf("expected no extra event after second poll, got %d total", gotCount)
	}
}

// TestWithWatchServices_ClonesInput 回归 hertz#222：选项必须深拷贝入参——
// 调用方构造后复用/改写同一底层数组不得改变 watcher 的服务集合（别名写穿）。
// 与 GetHealthyInstances/cache/回调事件的深拷贝纪律对齐。
func TestWithWatchServices_ClonesInput(t *testing.T) {
	services := []string{"svc-a", "svc-b"}
	opt := WithWatchServices(services...)
	h := &InstanceWatcher{}
	opt(h)

	services[0] = "svc-hacked"
	if h.services[0] != "svc-a" {
		t.Fatalf("watcher services must not alias the caller slice, got %v", h.services)
	}

	// nil / 空变参合法（与既有口径一致）。
	var nilWatcher InstanceWatcher
	WithWatchServices()(&nilWatcher)
	if nilWatcher.services != nil {
		t.Errorf("WithWatchServices() with no args should keep services nil, got %v", nilWatcher.services)
	}
}

// TestInstancesChanged_ClusterServiceGroupFields 钉住比较面补全：Cluster/
// Group/Service 变化都必须判定为变更（此前只比 IP/Port/Weight/Metadata，
// 集群/分组/服务名变更被静默吞掉，不发 EventChanged）。
func TestInstancesChanged_Fields(t *testing.T) {
	base := registry.Instance{Service: "svc", IP: "10.0.0.1", Port: 8080, Weight: 1, Group: "g1", Cluster: "c1", Metadata: map[string]string{"v": "1"}}
	cases := []struct {
		name string
		b    registry.Instance
	}{
		{"Cluster", func() registry.Instance { x := base; x.Cluster = "c2"; return x }()},
		{"Group", func() registry.Instance { x := base; x.Group = "g2"; return x }()},
		{"Service", func() registry.Instance { x := base; x.Service = "svc2"; return x }()},
		{"Weight", func() registry.Instance { x := base; x.Weight = 2; return x }()},
		{"Metadata", func() registry.Instance { x := base; x.Metadata = map[string]string{"v": "2"}; return x }()},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if !instancesChanged([]registry.Instance{base}, []registry.Instance{tc.b}) {
				t.Errorf("instancesChanged must report change for %s", tc.name)
			}
		})
	}
}

// TestInstancesChanged_ReorderNoFalsePositive 钉住排序键补全 + 稳定排序：
// 同一组实例仅交换输入顺序不得误报变更——即使多实例共享 IP:Port、仅
// Cluster/Weight/Metadata 不同（旧排序键只含 IP:Port，等价键顺序不稳定）。
func TestInstancesChanged_ReorderNoFalsePositive(t *testing.T) {
	a := []registry.Instance{
		{Service: "svc", IP: "10.0.0.1", Port: 8080, Weight: 1, Cluster: "blue", Group: "g", Metadata: map[string]string{"zone": "a"}},
		{Service: "svc", IP: "10.0.0.1", Port: 8080, Weight: 2, Cluster: "green", Group: "g", Metadata: map[string]string{"zone": "b"}},
		{Service: "svc", IP: "10.0.0.2", Port: 8080, Weight: 1, Cluster: "blue", Group: "g"},
	}
	b := []registry.Instance{a[2], a[1], a[0]}
	if instancesChanged(a, b) {
		t.Fatal("swapping input order must not report a change (sort key incomplete/unstable)")
	}
}

// TestInstanceWatcher_ClusterChangeTriggersEventChanged 钉住端到端事件面：
// 实例仅 Cluster 变化也必须派发 EventChanged（此前被误判无变更吞掉）。
func TestInstanceWatcher_ClusterChangeTriggersEventChanged(t *testing.T) {
	disc := &registrymocks.Discoverer{InstancesMap: map[string][]registry.Instance{
		"svc-c": {{Service: "svc-c", IP: "10.0.0.1", Port: 8080, Cluster: "blue"}},
	}}
	events := make(chan InstanceEvent, 4)
	h := NewInstanceWatcher(disc,
		WithWatchServices("svc-c"),
		WithWatchCallback(func(evt InstanceEvent) { events <- evt }),
	)

	h.checkService(context.Background(), "svc-c")
	select {
	case evt := <-events:
		if evt.Type != EventAdded || len(evt.Instances) != 1 {
			t.Fatalf("first event = %+v, want EventAdded with 1 instance", evt)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("first event not delivered")
	}

	disc.SetInstances("svc-c", []registry.Instance{
		{Service: "svc-c", IP: "10.0.0.1", Port: 8080, Cluster: "green"},
	})
	h.checkService(context.Background(), "svc-c")
	select {
	case evt := <-events:
		if evt.Type != EventChanged {
			t.Fatalf("cluster change event type = %v, want EventChanged", evt.Type)
		}
		if len(evt.Instances) != 1 || evt.Instances[0].Cluster != "green" {
			t.Fatalf("cluster change event instances = %+v, want Cluster=green", evt.Instances)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cluster-only change did not trigger EventChanged")
	}
}
