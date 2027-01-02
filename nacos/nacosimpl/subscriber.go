package nacos

import (
	"context"
	"errors"
	"maps"
	"runtime/debug"
	"slices"
	"sync"
	"time"

	"github.com/nacos-group/nacos-sdk-go/v2/clients/naming_client"
	"github.com/nacos-group/nacos-sdk-go/v2/model"
	"github.com/nacos-group/nacos-sdk-go/v2/vo"
	"github.com/oekit/concurrency/async"
	"github.com/oekit/logx"
	"github.com/oekit/pkg/contextx"
	pkgerrors "github.com/oekit/pkg/errors"
	"github.com/oekit/registry"
)

// Subscriber 实现 [registry.Subscriber] 接口，基于 Nacos naming client。
//
// 利用 Nacos 的推送机制，当服务实例列表变化时回调注册的 callback。
//
// 回调的 registry.Instance 会还原 Cluster（#94），但不带 Group：
// nacos-sdk-go v2 把 Group 放在 Service 层而不在 model.Instance 上，
// 推送结果无法归属分组（Nacos provider 的 Subscribe 不返回 Group）。
type Subscriber struct {
	client naming_client.INamingClient
	group  string

	mu sync.Mutex
	// lastErrs 按服务名记录最近一次 SDK 推送错误（#54 可观测面；#142 起按
	// 服务分账）：条目存在 = 该服务本地缓存视图可能是旧版本（直至**该服务
	// 自己**的下一次成功推送清除）。无条目 = 视图新鲜（或从未订阅）。
	// 此前是 Subscriber 全局单值 lastErr：任一服务失败置位、任一服务成功
	// 即清零——多服务订阅下服务 A 的失败会被 B 的成功掩盖（陈旧视图伪装成
	// 健康），反之 B 的错误也会让巡检误判 A。
	//
	// ⚠️ 送达面事实（#161）：钉死的 nacos-sdk-go v2.3.6 对 SubscribeCallback
	// 恒传 err=nil（SDK 全仓唯一调用点 naming_cache/subscribe_callback_
	// wrapper.go:59），本账目在当前版本的生产路径上不会被置位——出口语义
	// 见 [Subscriber.LastErr]。
	lastErrs map[string]error
	// pushNano 按服务名记录最近一次**成功**推送（回调无 err）的 UnixNano
	// （#161 真实信号源）：err 账目在钉死的 SDK 版本上不可达（见 lastErrs），
	// 「视图过期」的唯一可达判据是「该服务最近一次成功回调时刻 vs 当前时刻」
	// ——SDK 后台刷新失败（service_info_updater.go updateServiceNow）连续
	// 不达时本信号停走，消费方按业务容忍度取阈值（#54 的真实可达形态）。
	pushNano map[string]int64
	// subs 记录 Subscribe 成功注册的那个 *vo.SubscribeParam（#95）。
	//
	// nacos-sdk-go v2 移除回调按 **指针身份** 匹配：Unsubscribe 时 SDK
	// 用 NewSubscribeCallbackFuncWrapper(&param.SubscribeCallback) 构造
	// wrapper，再与注册时的 wrapper 逐个比较 CallbackFunc 指针
	// （naming_cache.RemoveCallbackFunc）。若 Unsubscribe 重新构造 param，
	// 新的 &param.SubscribeCallback 与注册时的地址必然不同 ⇒ wrapper
	// 永不移除 ⇒ 回调 ghost 不死，且 IsSubscribed 恒 true 连 gRPC 层
	// 退订（serviceProxy.Unsubscribe）也被跳过。因此必须原样复用注册时
	// 的同一个 param——顺带保证 GroupName/Clusters 语义天然对齐。
	// 同一服务允许重复 Subscribe（SDK 支持同服务多回调），故按服务名
	// 存列表；Unsubscribe 全部移除。
	subs map[string][]*vo.SubscribeParam

	// pending 记录「SDK Subscribe 已发起、结果尚未落定」的注册（ctx 竞速
	// 超时后 SDK 调用仍在后台执行）。param 指针必须先登记再调 SDK：超时
	// 路径的后台收尾/并发 Unsubscribe 都要用**同一指针**退订，否则 SDK 按
	// 指针身份移除永远匹配不上，回调 ghost 不死。
	pending map[string][]*pendingSub

	// unsubGate 串行化并发 Unsubscribe 调用（容量 1 信号量，ctx 感知：
	// 等待期间 ctx 到期可退出）；sdkUnsubMu 只串行真正的 SDK.Unsubscribe
	// 调用（含迟到成功的后台清理），两者分离避免 Unsubscribe 等 pending
	// 结果时与后台清理互锁。
	unsubGate  chan struct{}
	sdkUnsubMu sync.Mutex
}

// pendingSub 是一次在途 SDK Subscribe 的登记项（字段除 done 外均由 s.mu 保护）。
type pendingSub struct {
	param *vo.SubscribeParam
	// done 在结果落定（含迟到成功的清理尝试）后关闭。
	done chan struct{}
	// err 是 SDK Subscribe 的返回错误（仅在 done 关闭后有效；nil = 订阅成功）。
	err error
	// canceled 表示并发 Unsubscribe 已认领该在途注册：Subscribe 若随后在
	// 正常竞速路径成功，不得把它写入 subs，而应原地/由 Unsubscribe 清理。
	canceled bool
	// cancelTaken 表示 Subscribe 已在 s.mu 内读到 canceled 并接手取消清理
	// （#439）：此后认领方无法回滚，只能标记放弃。
	cancelTaken bool
	// cancelAbortErr 非 nil 表示认领方 Unsubscribe 在 Subscribe 接手清理后才
	// 因 ctx 到期退出（#439）：订阅已被拆除，Subscribe 必须以该错误返回而不是
	// 谎报成功。
	cancelAbortErr error
	// cleaned 表示 param 的 SDK wrapper 已被成功退订（迟到清理或 Unsubscribe
	// 成功），无需再次退订。
	cleaned bool
}

// LastErr 返回最近一次 SDK 推送错误的**全量聚合**（nil = 所有订阅服务的
// 错误账目为空）。多服务订阅时按服务名聚合（[errors.Join]，服务名字典序，
// 错误文本各自携带服务名可判定归属）。
//
// ⚠️ 送达面事实（#161）：钉死的 nacos-sdk-go v2.3.6 对 SubscribeCallback 的
// 唯一调用点（naming_cache/subscribe_callback_wrapper.go:59 notifyListener）
// 恒以 err=nil 调用——本出口在当前钉死版本的生产路径上**永远返回 nil**
// （只有测试桩手动造非 nil err 能置位账目），不可用作健康检查的「视图
// 过期」判据：SDK 后台刷新失败（service_info_updater.go updateServiceNow）
// 只记日志，连回调都不触发。本出口保留作 SPI 契约面（SDK 升级到会把 err
// 送达回调的版本后自动生效）与同 SPI 其它实现的语义对齐；「视图新鲜度」
// 的真实信号源用 [Subscriber.LastPushFor]（当前版本可达，#161）。
//
// 只关心单个服务时用 [Subscriber.LastErrFor]：任一服务的失败不会稀释
// 其他服务的新鲜状态，也不会反向误报（#142）。
func (s *Subscriber) LastErr() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var errs []error
	for _, name := range slices.Sorted(maps.Keys(s.lastErrs)) {
		if err := s.lastErrs[name]; err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// LastErrFor 返回指定服务最近一次 SDK 推送错误（nil = 该服务错误账目为空，
// 或从未订阅/已退订）。
//
// ⚠️ 送达面事实同 [Subscriber.LastErr]（#161）：钉死的 SDK v2.3.6 上本出口
// 生产路径恒 nil；「视图新鲜度」判据用 [Subscriber.LastPushFor]。
//
// 多服务订阅时按服务取账（#142）：全局聚合 [Subscriber.LastErr] 无法区分
// 「哪个服务的视图过期」，按服务读取才能把「视图过期」信号归到正确的服务。
func (s *Subscriber) LastErrFor(serviceName string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastErrs[serviceName]
}

// LastPushFor 返回指定服务最近一次**成功**推送（回调无 err）的时刻
// （#161 真实信号源）。第二返回值 false = 该服务从未成功推送（或已退订）。
//
// 这是「视图过期」在当前钉死 SDK（v2.3.6）上唯一可达的判据：SDK 不把推送
// 失败传进回调（err 恒 nil，见 [Subscriber.LastErr]），但成功回调本身是
// 真实事件——消费方按业务容忍度取阈值：
//
//	if ts, ok := sub.LastPushFor("svc"); !ok || time.Since(ts) > 5*time.Minute {
//	    // 视图可能过期：SDK 后台刷新失败（updateServiceNow）连续不达时
//	    // 本信号停走，巡检可据此告警（#54 的真实可达形态）
//	}
func (s *Subscriber) LastPushFor(serviceName string) (time.Time, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	nano, ok := s.pushNano[serviceName]
	if !ok {
		return time.Time{}, false
	}
	return time.Unix(0, nano), true
}

var _ registry.Subscriber = (*Subscriber)(nil)

// SubscriberOption 是 Subscriber 的配置选项函数类型。
type SubscriberOption func(*Subscriber)

// WithSubscriberGroup 设置订阅器使用的默认服务分组。
// 默认值 [registry.DefaultGroup]。
func WithSubscriberGroup(group string) SubscriberOption {
	return func(s *Subscriber) { s.group = group }
}

// NewSubscriber 创建基于 Nacos 的服务订阅器。
//
// 必须传入非 nil 的 namingClient，否则返回 ErrNilClient（typed-nil 同拒，#429）。
func NewSubscriber(client naming_client.INamingClient, opts ...SubscriberOption) (*Subscriber, error) {
	if isNilInterface(client) {
		return nil, ErrNilClient
	}
	s := &Subscriber{
		client:    client,
		group:     registry.DefaultGroup,
		subs:      make(map[string][]*vo.SubscribeParam),
		pending:   make(map[string][]*pendingSub),
		unsubGate: make(chan struct{}, 1),
		lastErrs:  make(map[string]error),
		pushNano:  make(map[string]int64),
	}
	for _, opt := range opts {
		opt(s)
	}
	return s, nil
}

// Subscribe 订阅指定服务的实例变更。
//
// 当 Nacos 推送实例变更时，将 SDK 的 model.Instance 列表转换为
// provider 无关的 registry.Instance 列表后回调 cb。
//
// cb 在 SDK 的推送链路上被调用（naming 侧为 gRPC 双向流收包 goroutine，
// 全程无 recover）：本包就地 recover 隔离 cb 的 panic（转错误日志），
// 消费方回调异常不得炸穿 SDK 派发链打死宿主进程（#96，SPI 契约见
// [registry.Subscriber]）。
//
// 同一服务重复 Subscribe 会叠加注册多个回调（SDK 支持同服务多回调），
// Unsubscribe 时一并移除。
//
// ctx 语义（#250）：SDK API 不接收 context，注册以竞速兜底——ctx 已取消/
// 超时快速失败，SDK 调用若已开始会在后台自行完成。与旧实现不同，param
// 指针在发起 SDK 调用前先登记进 pending 表，且超时后由后台等待 SDK 结果：
// 若迟到成功则立即用同一 param 指针退订清理（失败则留给并发/后续
// Unsubscribe 重试），不再把指针随超时返回一起丢掉导致回调 ghost 不死。
//
// 并发 Unsubscribe 认领后的 canceled 清理同样受调用方 ctx 预算约束（#416）：
// 清理退订走 invokeWithCtxErr 竞速（与 Unsubscribe 同口径），预算到期即
// 返回而不是在调用方 goroutine 上随挂起的 SDK Unsubscribe 无限阻塞；清理被
// 打断时保留 pending 条目（cleaned=false），由并发/后续 Unsubscribe 复用同一
// param 指针重试。
//
// 认领与取消清理的竞态（#439）：并发 Unsubscribe 因 ctx 到期退出时会回滚
// 未落定条目的 canceled 认领（见 [Subscriber.Unsubscribe]），因此这里的成功
// 路径要么正常登记活跃订阅并返回 nil，要么在清理已被接手后拆掉订阅并返回
// 非 nil 错误——不会「返回 nil 却无活跃订阅」。
func (s *Subscriber) Subscribe(ctx context.Context, serviceName string, cb func([]registry.Instance)) error {
	ctx = contextx.OrBackground(ctx)
	if err := ctx.Err(); err != nil {
		return wrapErr("subscribe", serviceName, err)
	}
	param := &vo.SubscribeParam{
		ServiceName: serviceName,
		GroupName:   s.group,
		SubscribeCallback: func(services []model.Instance, err error) {
			// #96：SDK 派发链全程无 recover，回调 panic 会沿 gRPC 收包
			// goroutine 上抛打死整个进程。消费方回调质量不可控（nil map/
			// 类型断言/下游透传），就地隔离转为错误日志——不传播、不改变
			// 同步推送语义。
			defer func() {
				if r := recover(); r != nil {
					log.Error("subscribe callback panicked (isolated)",
						"service", serviceName, logx.ErrKey, r, "stack", string(debug.Stack()))
				}
			}()
			if err != nil {
				// #54/#142：per-service 错误账目（SPI 契约面）。⚠️ 送达面
				// 事实（#161）：钉死的 nacos-sdk-go v2.3.6 对回调恒传
				// err=nil（唯一调用点 subscribe_callback_wrapper.go:59），
				// 本分支在当前版本的生产路径不可达——保留作 SPI 契约面
				// （SDK 升级后自动生效）与测试桩语义；「视图过期」的真实
				// 可达信号源见 LastPushFor（成功回调时刻）。
				log.Error("subscribe callback error (cached view may be stale until next push)",
					"service", serviceName, logx.ErrKey, err)
				s.mu.Lock()
				s.lastErrs[serviceName] = pkgerrors.Wrapf(err, "nacosimpl: subscribe push for %s", serviceName)
				s.mu.Unlock()
				return
			}
			s.mu.Lock()
			delete(s.lastErrs, serviceName)                 // 该服务自己的成功推送清它自己的账（#142）
			s.pushNano[serviceName] = time.Now().UnixNano() // #161：真实信号源
			s.mu.Unlock()
			cb(toInstances(serviceName, services))
		},
	}

	// 先登记在途注册（#深挖）：超时路径的后台收尾与并发 Unsubscribe 都必须
	// 能找到同一 *vo.SubscribeParam 指针。
	p := &pendingSub{param: param, done: make(chan struct{})}
	s.mu.Lock()
	if s.pending == nil {
		s.pending = make(map[string][]*pendingSub)
	}
	s.pending[serviceName] = append(s.pending[serviceName], p)
	s.mu.Unlock()

	type subResult struct{ err error }
	ch := make(chan subResult, 1)
	async.GoSafe(func() {
		defer func() {
			if r := recover(); r != nil {
				ch <- subResult{err: pkgerrors.Wrap(pkgerrors.Recovered(r), "nacos sdk call panicked")}
			}
		}()
		ch <- subResult{err: s.client.Subscribe(param)}
	})

	select {
	case r := <-ch:
		if r.err != nil {
			s.mu.Lock()
			s.removePendingLocked(serviceName, p)
			p.err = r.err
			close(p.done)
			s.mu.Unlock()
			return wrapErr("subscribe", serviceName, r.err)
		}
		// SDK Subscribe 成功。与并发 Unsubscribe 的竞态：若已被认领取消，
		// 不写入活跃表，直接用同一指针退订清理。
		s.mu.Lock()
		canceled := p.canceled
		if !canceled {
			s.subs[serviceName] = append(s.subs[serviceName], param)
			s.removePendingLocked(serviceName, p)
			p.err = nil
			close(p.done)
			s.mu.Unlock()
			log.Info("subscribed", "service", serviceName, "group", s.group)
			return nil
		}
		// 认领已被本 goroutine 接手（#439）：认领方不能再回滚。
		p.cancelTaken = true
		s.mu.Unlock()

		// 清理退订使用调用方 ctx（#416）：此前用 context.Background() 在
		// 调用方 goroutine 上同步执行，调用方给 Subscribe 的超时预算到期后
		// 仍随挂起的 SDK Unsubscribe 无限阻塞。改用 ctx 竞速后预算到点即
		// 返回；清理被打断则保留 pending（cleaned=false）留给并发/后续
		// Unsubscribe 以同一指针重试（下方 uerr != nil 分支）。
		uerr := s.unsubscribeParam(ctx, param)
		s.mu.Lock()
		p.err = nil
		if uerr != nil {
			// 清理失败：保留 pending 条目，留给并发/后续 Unsubscribe 重试
			// 同一指针（不得丢弃——丢弃即无主活订阅）。
			p.cleaned = false
			log.Error("subscribe canceled cleanup failed", "service", serviceName, logx.ErrKey, uerr)
		} else {
			p.cleaned = true
			s.removePendingLocked(serviceName, p)
		}
		abortErr := p.cancelAbortErr
		close(p.done)
		s.mu.Unlock()
		if abortErr != nil {
			// 认领方在清理接手后才因 ctx 到期退出（#439）：订阅已被拆除，
			// 必须报错而非谎报成功。
			return wrapErr("subscribe", serviceName, abortErr)
		}
		return nil

	case <-ctx.Done():
		// ctx 先到期：后台等待 SDK Subscribe 结果并收尾（迟到成功立即退订
		// 清理；失败仅摘 pending 记录）。
		async.GoSafe(func() {
			r := <-ch
			if r.err != nil {
				s.mu.Lock()
				s.removePendingLocked(serviceName, p)
				p.err = r.err
				close(p.done)
				s.mu.Unlock()
				return
			}
			uerr := s.unsubscribeParam(context.Background(), param)
			s.mu.Lock()
			p.err = nil
			if uerr != nil {
				p.cleaned = false
				log.Error("late subscribe cleanup failed", "service", serviceName, logx.ErrKey, uerr)
			} else {
				p.cleaned = true
				s.removePendingLocked(serviceName, p)
			}
			close(p.done)
			s.mu.Unlock()
		})
		return wrapErr("subscribe", serviceName, ctx.Err())
	}
}

// Unsubscribe 取消订阅指定服务的实例变更。
//
// 复用 Subscribe 注册时的同一 *vo.SubscribeParam（#95）：SDK 按
// &param.SubscribeCallback 指针身份移除回调，新构造的 param 永远匹配
// 不上 ⇒ 回调 ghost 不死，且 IsSubscribed 恒 true 连 gRPC 层退订也被
// 跳过。移除全部 wrapper 后 IsSubscribed=false，SDK 自会触发 gRPC 层
// 退订（serviceProxy.Unsubscribe）。
//
// 无注册记录（从未 Subscribe 或已退订）时仍向 SDK 发起一次退订（保持
// 旧行为）：SDK 侧无可移除的 wrapper，IsSubscribed=false 直接走 gRPC 层
// 退订。退订失败的 param 会重新入账——重试时仍复用同一指针，换新指针
// 将再次变成静默 no-op。
//
// pending 协调（#深挖）：若调本方法时仍有 Subscribe 的 SDK 调用在途
// （通常是 Subscribe ctx 超时后后台等待结果），先标记认领并等待其落定，
// 再用同一指针退订迟到成功的订阅——避免超时丢失指针导致 ghost。并发
// Unsubscribe 经 unsubGate 串行；真正的 SDK 退订调用经 sdkUnsubMu 串行。
//
// ctx 语义（#250）：与 [Subscriber.Subscribe] 相同，以竞速兜底——这是
// 关停热路径（nns/client 以 closeCtx 5s 预算调用），Nacos 不可达时必须
// 在预算内返回而不是随 SDK 无限挂起。
func (s *Subscriber) Unsubscribe(ctx context.Context, serviceName string) error {
	ctx = contextx.OrBackground(ctx)
	if err := ctx.Err(); err != nil {
		return wrapErr("unsubscribe", serviceName, err)
	}
	// 并发 Unsubscribe 串行（ctx 感知等待，预算内可退出）。
	gate := s.unsubGateFor()
	select {
	case gate <- struct{}{}:
	case <-ctx.Done():
		return wrapErr("unsubscribe", serviceName, ctx.Err())
	}
	defer func() { <-gate }()

	s.mu.Lock()
	params := append([]*vo.SubscribeParam(nil), s.subs[serviceName]...)
	delete(s.subs, serviceName)
	pend := append([]*pendingSub(nil), s.pending[serviceName]...)
	for _, p := range pend {
		p.canceled = true
	}
	s.mu.Unlock()

	// 等待在途 Subscribe 结果落定（含后台迟到清理）；ctx 到期则恢复活跃
	// 订阅记录并返回错误（未发起任何 SDK 退订）。
	for _, p := range pend {
		select {
		case <-p.done:
		case <-ctx.Done():
			s.mu.Lock()
			// 回滚 cancelled 认领（#439）：本次退出未发起任何 SDK 退订，契约
			// 上视为未发生——否则并发的 Subscribe 成功后读到 canceled=true
			// 会拆掉刚建立的订阅却仍返回 nil（订阅静默丢失且谎报成功）。
			// 尚未落定的条目复位 canceled；已被 Subscribe 接手清理的条目
			// 无法回滚，标记放弃让 Subscribe 以错误返回。
			for _, q := range pend {
				select {
				case <-q.done:
					// 已落定：Subscribe 已读出认领，不回滚。
				default:
					if q.cancelTaken {
						q.cancelAbortErr = ctx.Err()
					} else {
						q.canceled = false
					}
				}
			}
			if len(params) > 0 {
				s.subs[serviceName] = append(s.subs[serviceName], params...)
			}
			s.mu.Unlock()
			return wrapErr("unsubscribe", serviceName, ctx.Err())
		}
	}

	type unsubWork struct {
		param *vo.SubscribeParam
		p     *pendingSub
	}
	work := make([]unsubWork, 0, len(params)+len(pend))
	for _, param := range params {
		work = append(work, unsubWork{param: param})
	}
	s.mu.Lock()
	for _, p := range pend {
		if p.err != nil {
			// SDK Subscribe 失败：无 wrapper 可退订，摘除在途记录。
			s.removePendingLocked(serviceName, p)
			continue
		}
		if p.cleaned {
			s.removePendingLocked(serviceName, p)
			continue
		}
		work = append(work, unsubWork{param: p.param, p: p})
	}
	s.mu.Unlock()

	if len(work) == 0 && len(params) == 0 && len(pend) == 0 {
		// 保持旧行为：无注册记录仍向 SDK 发起一次退订（gRPC 层兜底）。
		work = append(work, unsubWork{param: &vo.SubscribeParam{ServiceName: serviceName, GroupName: s.group}})
	}

	for i, w := range work {
		if err := s.unsubscribeParam(ctx, w.param); err != nil {
			// 失败的（含未处理的）活跃 param 放回：重试时仍复用同一指针。
			// pending 条目保持在 pending 中（cleaned=false），后续重试仍可
			// 按同一指针退订。
			s.mu.Lock()
			for _, rest := range work[i:] {
				if rest.p == nil {
					s.subs[serviceName] = append(s.subs[serviceName], rest.param)
				}
			}
			s.mu.Unlock()
			return wrapErr("unsubscribe", serviceName, err)
		}
		if w.p != nil {
			s.mu.Lock()
			w.p.cleaned = true
			s.removePendingLocked(serviceName, w.p)
			s.mu.Unlock()
		}
	}
	// #142：全部退订成功后该服务不再有推送，其 per-service 错误账目随之
	// 移除——否则一次 unclean 推送留下的错误会在聚合面（LastErr）永久滞留，
	// 健康检查对已退订服务误报「视图过期」。退订失败（订阅仍在）则保留账目。
	// pushNano 同步移除（#161）：已退订服务不再有成功推送，时刻账目失去
	// 意义，保留会让 LastPushFor 误报「曾经推送过」。
	s.mu.Lock()
	delete(s.lastErrs, serviceName)
	delete(s.pushNano, serviceName)
	s.mu.Unlock()
	log.Info("unsubscribed", "service", serviceName, "group", s.group)
	return nil
}

// removePendingLocked 从 pending 列表摘除 p（调用方须持 s.mu）。
func (s *Subscriber) removePendingLocked(serviceName string, p *pendingSub) {
	list := s.pending[serviceName]
	for i, cur := range list {
		if cur == p {
			if len(list) == 1 {
				delete(s.pending, serviceName)
			} else {
				s.pending[serviceName] = append(list[:i], list[i+1:]...)
			}
			return
		}
	}
}

// unsubscribeParam 用同一 param 指针执行一次 SDK 退订（ctx 竞速兜底），
// SDK 层调用由 sdkUnsubMu 串行化（并发 Unsubscribe / 迟到清理互斥）。
func (s *Subscriber) unsubscribeParam(ctx context.Context, param *vo.SubscribeParam) error {
	return invokeWithCtxErr(ctx, func() error {
		s.sdkUnsubMu.Lock()
		defer s.sdkUnsubMu.Unlock()
		if err := ctx.Err(); err != nil {
			return err
		}
		return s.client.Unsubscribe(param)
	})
}

// unsubGateFor 返回 UnsubGate 信号量（零值/字面量构造的 Subscriber 懒初始化）。
func (s *Subscriber) unsubGateFor() chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.unsubGate == nil {
		s.unsubGate = make(chan struct{}, 1)
	}
	return s.unsubGate
}
