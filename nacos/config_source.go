package nacos

import (
	"context"
	"runtime/debug"
	"sync/atomic"

	"github.com/oekit/core/config"
	"github.com/oekit/logx"
	"github.com/oekit/pkg/contextx"
	"github.com/oekit/pkg/errors"
	"github.com/oekit/registry/configbridge"

	"github.com/nacos-group/nacos-sdk-go/v2/clients/config_client"
	"github.com/nacos-group/nacos-sdk-go/v2/vo"
)

// ConfigSource 将 Nacos 配置项适配为 config.ConfigSource（读 + 监听），
// 使 config.ConfigWatcher 可以直接消费 Nacos，而无需再手写一份监听逻辑。
//
// 与 ListenCtx 的区别：ListenCtx 自带「拉取 + YAML 解析 + OverlayMerge + 回调」
// 的合并语义；ConfigSource 只负责原始内容的读取与变更通知，
// 解析和合并策略由 ConfigWatcher 的 parser/回调决定。
type ConfigSource struct {
	client config_client.IConfigClient
	cfg    Bootstrap
	// listenErr 记录最近一次 ListenConfig 注册失败（#53 可查询状态面）：
	// nil = 监听已挂上。经 Err() 出口读取。
	listenErr atomic.Pointer[error]
}

// Err 返回 ListenConfig 的注册失败（nil = 监听已挂上）。
// Watch 本身实现 core/config.ConfigSource（void 签名），失败无法经返回值
// 上抛——需要 fail-fast 的调用方在 Watch 之后读本方法。
func (s *ConfigSource) Err() error {
	if p := s.listenErr.Load(); p != nil {
		return *p
	}
	return nil
}

var _ config.ConfigSource = (*ConfigSource)(nil)

// NewConfigSource 创建基于 Nacos 的配置源。
func NewConfigSource(client config_client.IConfigClient, cfg Bootstrap) *ConfigSource {
	return &ConfigSource{client: client, cfg: cfg}
}

// Read 读取当前配置内容。
//
// ⚠️ **本方法不做重试**（口径与 v0.3.0 逐字相同）：读面是**按次读**，
// 不是「首读」——每次变更通知都会再读一次（见 core/config watcher 与
// kitex 治理层），而调用方通常**自带**失败语义：
//
//   - core/config watcher：读失败由它自己报错/记录；
//   - kitex 治理层：读失败要**立刻可见**（记降级态 + 后台退避重试，
//     见 GovernanceConfig.SubscriptionStates）。
//
// 上游若在读面内隐式重试，失败信号会被重试吞掉——调用方看不到「读失败」，
// 降级态永不出现（kitex 治理层的实测：首拉失败被重试掩盖 ⇒ 降级态缺失）。
//
// 首读退避重试的落点是 [LoadAndMerge]（**配置加载**面：启动期一次性读取
// 并与本地配置合并）——那里「读失败即永久回落本地配置」，重试才有语义。
func (s *ConfigSource) Read() ([]byte, error) {
	content, err := s.client.GetConfig(vo.ConfigParam{
		DataId: s.cfg.DataId,
		Group:  s.cfg.GroupOrDefault(),
	})
	if err != nil {
		// #196：错误面与请求面同源（GroupOrDefault），口径同 LoadAndMerge。
		return nil, errors.Wrapf(err, "get nacos config [%s/%s]", s.cfg.GroupOrDefault(), s.cfg.DataId)
	}
	return []byte(content), nil
}

// Watch 监听配置变更，变更时调用 onChange（异步，立即返回）。
//
// ctx 取消后：onChange 不再向调用方投递，且自动调用 SDK CancelListenConfig
// 反注册监听（#126）——SDK 有反注册 API（同矩阵 nacosimpl.StopListenConfig
// 即调它实现），不反注册会让被取消的 watcher 留下永不释放的 SDK 监听
// （cacheMap 条目、服务端数据监听、推送 goroutine 只增不减）。不可取消
// ctx（Done() == nil，如 Background）不启动收尾 goroutine（第七轮审计
// Lane-4#2）——无取消语义则无收尾可言，goroutine 阻塞在 nil channel 上
// 只会永久驻留；本方法同步返回后不再遗留任何后台 goroutine。
//
// onChange 的 panic 被就地隔离（recover 转错误日志，#96）：SDK config 侧
// 在独立 goroutine 上裸调 OnChange（config_client.go 无 recover），回调
// 异常不得打死宿主进程。ctx 收尾 goroutine 里的 SDK 反注册调用（#126）同样
// 就地隔离（#144）——SDK 在 CancelListenConfig 内部 panic 不得打死宿主进程。
//
// ⚠️ 本方法实现 core/config.ConfigSource 接口（void 签名不可改）：注册失败
// 经 **Err()** 可查询（#53）——ListenConfig 失败仅靠一条 ERROR 日志不可见，
// 「配置中心改了下不去」的故障排查时不会先想到看启动日志。失败即需要
// fail-fast 的调用方应在 Watch 后检查 Err()。
func (s *ConfigSource) Watch(ctx context.Context, onChange func()) {
	// nil ctx 按 Background 处理（core#159 全仓口径，registry#240）：本方法
	// 实现 core config.ConfigSource（void 签名不可改），派发闭包与收尾
	// goroutine 都直接 select/<-ctx.Done()，nil 进来即 nil 解引用 panic——
	// void 面无法经返回值上抛，入口兜底是唯一出口。
	ctx = contextx.OrBackground(ctx)
	// registry#177：监听经 configbridge 多播桥——SDK 的 ListenConfig 按 key
	// 单槽（同 key 二次注册新回调被静默丢弃、Cancel 按 key 整删互杀），
	// 桥把单槽抬升为多播：与同 client 的 config_loader/ConfigStore 共享
	// 一张表，句柄互不影响。派发串行（#127）与回调 panic 隔离（#96）由桥
	// 统一承担（OnPanic 见 bridgeHooks）。
	bridge := configbridge.For(s.client, BridgeHooks(s.client))
	id, err := bridge.Subscribe(s.cfg.DataId, s.cfg.GroupOrDefault(),
		func(namespace, group, dataId, data string) {
			select {
			case <-ctx.Done():
				return
			default:
			}
			log.Info("config changed", "namespace", namespace, "group", group, "dataId", dataId)
			onChange()
		})
	if err != nil {
		log.Error("listen config failed", "dataId", s.cfg.DataId, logx.ErrKey, err)
		s.listenErr.Store(&err)
		return
	}
	// #251：成功注册必须清掉上一次的失败状态——Err() 的文档承诺是
	// nil = 监听已挂上。此前只在失败时 Store，一次失败后即使调用方重试
	// 成功（或 SDK 恢复后重连挂上），Err() 仍永久返回旧错误串。
	s.listenErr.Store(nil)
	// #126：ctx 取消即摘除本 watcher 的订阅（桥按句柄 Unsubscribe——只有
	// 最后一个订阅者离开才触底层 Cancel，不再按 key 整删互杀）。此前
	// Watch 无任何停止出口，被取消的 watcher 的监听永不释放（泄漏 + 推送空跑）。
	//
	// #144：收尾 goroutine 会跑进桥的底层 CancelListenConfig——SDK 内部
	// 断言/空指针等 panic 会沿 goroutine 逃逸打死宿主进程。照仓内先例
	// 加内联 recover：panic 转错误日志，反注册失败只损失一次清理，不炸进程。
	//
	// 第七轮审计 Lane-4#2：不可取消 ctx（Background/TODO，Done() 为 nil）
	// 不启动收尾 goroutine——它只会永久阻塞在 nil channel 上，给调用方平白
	// 多驻留一个 goroutine（照抄同模块 ListenCtx 的护栏，config_loader.go
	// 同口径）。不可取消 ctx 无「取消收尾」可言，注册成功即观察面收口。
	if ctxDone := ctx.Done(); ctxDone != nil {
		go func() {
			defer func() {
				if r := recover(); r != nil {
					log.Error("cancel listen config panicked (isolated)",
						"dataId", s.cfg.DataId, logx.ErrKey, r, "stack", string(debug.Stack()))
				}
			}()
			<-ctxDone
			if err := bridge.Unsubscribe(s.cfg.DataId, s.cfg.GroupOrDefault(), id); err != nil {
				log.Error("cancel listen config failed", "dataId", s.cfg.DataId, logx.ErrKey, err)
			}
		}()
	}
}

// BridgeHooks 为 configClient 构造 configbridge 注入面（Listen/Cancel 对
// IConfigClient SDK 调用、OnPanic 走本包日志面的标准三件套）。
//
// 包内消费方：config_source 与 config_loader 以同一 client 共享同一张
// 多播表（跨封装同 key 不再互杀——registry#177 的 nacos 包闭合点）。
// 导出面：nacosimpl.ConfigStore 曾持有一份逐字近同的私有 hooks 副本——
// Listen/Cancel 是对同一 IConfigClient 的同一对 SDK 调用、OnPanic 文案
// 字段完全一致，纯冗余副本且功能上与 configbridge.For 的按 client 身份
// 去重语义叠加（同 client 先后不同 hooks 只有首个生效），nacosimpl 随其
// 地板波迁移到本单源（日志组件名随之归一为 registry/nacos）。
func BridgeHooks(client config_client.IConfigClient) configbridge.Hooks {
	return configbridge.Hooks{
		Listen: func(dataID, group string, onChange configbridge.ChangeFunc) error {
			return client.ListenConfig(vo.ConfigParam{
				DataId:   dataID,
				Group:    group,
				OnChange: onChange,
			})
		},
		Cancel: func(dataID, group string) error {
			return client.CancelListenConfig(vo.ConfigParam{
				DataId: dataID,
				Group:  group,
			})
		},
		OnPanic: func(dataID, group string, r any, stack string) {
			// #96 同口径：SDK 派发链无 recover，消费方回调 panic 会打死
			// 进程；桥逐订阅隔离，此处接本包日志面。
			log.Error("config change callback panicked (isolated)",
				"dataId", dataID, "group", group, logx.ErrKey, r, "stack", stack)
		},
	}
}
