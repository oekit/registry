## [nacos/v0.5.0] — 2027-01-02

- BREAKING：registry/nacosimpl 并回 registry/nacos——作为 registry/nacos/nacosimpl 子包（import 路径改为 github.com/oekit/registry/nacos/nacosimpl，包名仍为 nacos，API 与行为逐字不变；旧嵌套模块 registry/nacosimpl 冻结在 v0.3.10 不再发版）（#456）

关联问题单：registry#456。

## [nacosimpl/v0.3.10] — 2027-01-01

- 依赖地板对齐：registry/nacos v0.4.2 → v0.4.3（同仓嵌套地板随 nacos v0.4.3 后跟版，无 API 变更）

## [nacosimpl/v0.3.9] — 2027-01-01

- 依赖地板对齐：registry v0.12.3 → v0.12.4（同 train 跟版，无 API 变更）

## [nacos/v0.4.3] — 2027-01-01

- 依赖地板对齐：registry v0.12.3 → v0.12.4（同 train 跟版，无 API 变更）

## [nacosimpl/v0.3.8] — 2026-12-31

- nacosimpl 并发 Unsubscribe 超时回滚 canceled 认领并处理清理已接手交错（#439）

关联问题单：registry#439。

## [v0.12.4] — 2026-12-31

- nacosimpl 并发 Unsubscribe 超时回滚 canceled 认领并处理清理已接手交错（#439）

关联问题单：registry#439。

## [nacosimpl/v0.3.7] — 2026-12-30

- nacosimpl ErrNilClient 与 sdbridge 桥函数 nil 判定改反射拦 typed-nil（#429 #430）

关联问题单：registry#429、registry#430。

## [v0.12.3] — 2026-12-30

- nacosimpl ErrNilClient 与 sdbridge 桥函数 nil 判定改反射拦 typed-nil（#429 #430）

关联问题单：registry#429、registry#430。

## [nacosimpl/v0.3.6] — 2026-12-26

- 修复 nacosimpl Subscribe 取消清理分支用裸 context.Background() 同步退订导致调用方被 SDK 拖住：清理步改受调用方 ctx 预算约束（#416、#422）

关联问题单：registry#422。

## [v0.12.2] — 2026-12-26

- 修复 configbridge 派发锁在 Unsubscribe 回滚/摘空窗口丢失与新旧 relay 并发投递（加代数校验拦旧代滞后投递）；修复 nacosimpl Subscriber.Subscribe 的 canceled 清理退订改用调用方 ctx 预算（#414 #415 #416）

关联问题单：registry#414、registry#415、registry#416。

## [nacosimpl/v0.3.5] — 2026-12-23

- fix(nacosimpl): ConfigStore.ListenConfig/Subscriber.Subscribe ctx 超时后后台清理迟到订阅（防监听泄漏/回调 ghost）；WithDiscovererClusters clone 入参
fix(instancewatcher): 比较/排序补 Service/Group/Cluster 字段并稳定排序

## [v0.12.1] — 2026-12-23

- fix(nacosimpl): ConfigStore.ListenConfig/Subscriber.Subscribe ctx 超时后后台清理迟到订阅（防监听泄漏/回调 ghost）；WithDiscovererClusters clone 入参
fix(instancewatcher): 比较/排序补 Service/Group/Cluster 字段并稳定排序

## [v0.12.0] — 2026-12-22

- BREAKING(netutil): ParseAddr 的 GetPodIP 兜底改为错误传播（core v0.24.0 GetPodIP 改 (string, error) 且不再回退 127.0.0.1），取不到本机 IP 时 fail-closed 返回错误

## [v0.11.5] — 2026-12-10

- docs(api-compat): nacos 清单 since 回改随版生效（v0.4.1 tag 内仍是 v0.5.0，本版携带修正后的 v0.4.1 口径）+ 根/nacos/nacosimpl 补单源口径书引用（#366）; build: 矩阵依赖地板对齐（#361）

## [nacosimpl/v0.3.4] — 2026-12-10

- docs(api-compat): nacos 清单 since 回改随版生效（v0.4.1 tag 内仍是 v0.5.0，本版携带修正后的 v0.4.1 口径）+ 根/nacos/nacosimpl 补单源口径书引用（#366）; build: 矩阵依赖地板对齐（#361）

## [nacos/v0.4.2] — 2026-12-10

- docs(api-compat): nacos 清单 since 回改随版生效（v0.4.1 tag 内仍是 v0.5.0，本版携带修正后的 v0.4.1 口径）+ 根/nacos/nacosimpl 补单源口径书引用（#366）; build: 矩阵依赖地板对齐（#361）

## [nacosimpl/v0.3.3] — 2026-12-08

- build(nacos,nacosimpl): 父模块地板对齐 registry v0.11.4

## [nacos/v0.4.1] — 2026-12-08

- build(nacos,nacosimpl): 父模块地板对齐 registry v0.11.4

## [v0.11.4] — 2026-12-08

- fix(configbridge): 订阅快照移进 per-key 派发锁使快照序等于投递序（#355）; docs(api-lifecycle): 根与嵌套台账及汇总表 since 对齐承诺起点口径（#351/#352/#354）; test(configbridge): 消除 TestRelaySnapshotInsideDispatchLock 唤醒序抖动（#359）

## [v0.11.3] — 2026-12-05

- fix(netutil): 注册面不可路由判定补 loopback/未指定——127/8、::1、:: 此前被当可跨节点路由登记（netip 的 IsLinkLocalUnicast 不含它们；R8 差分测试抓到）；新增 urlguard 子集不变量与差异白名单表（私网/CGNAT/TEST-NET/240-4/文档段：注册放行、出站阻断为有意面差，新增差异未入表即红）。

## [v0.11.2] — 2026-12-05

- fix(configbridge): 第七轮审计 Lane-4 四条（#323）——桥表项回收（Delete 后 b.bridged 条目释放，长生命周期桥注册表不再无界残留）/句柄回栈/Watch 收尾护栏/退避可中断；行为按审计契约收敛，无签名变化。

## [nacosimpl/v0.3.2] — 2026-12-05

- fix: 第七轮审计 Lane-4 四条（#323）——句柄回栈（注册失败不再泄漏句柄）/Watch 收尾护栏/退避可中断/桥表项回收（Delete 后 bridge 表项释放）；行为按审计契约收敛，无签名变化。

## [nacos/v0.4.0] — 2026-12-05

- **BREAKING**：`LoadAndMerge` 增加 `ctx context.Context` 首参（registry#319）——配置**首读**退避重试（首读失败不再永久回落本地配置），重试/取消跟随调用方 ctx；同步收窄：ConfigSource.Read 恢复单次读（退避只在加载面）。调用方迁移：传入启动 ctx（`nacos.LoadAndMerge(ctx, client, cfg.Nacos, &cfg)`）。另随车第七轮审计 Lane-4 修复：句柄回栈/Watch 收尾护栏/退避可中断/桥表项回收（#323）。

## [v0.11.1] — 2026-12-01

- refactor: 消费面随 v0.11.0/v0.3.0 迁移单源（2026-12-01 审计·通信族条目）+ pkg 地板 v0.67.0 随迁（tag 快照 CHANGELOG 回填：本版段在打 tag 时漏写，按 matrix-tools #151 先例补记——tag 快照不可动，本段落 main 供审计核验）。

## [nacos/v0.3.2] — 2026-12-02

- fix(nacos): 首读退避重试收窄到配置加载面——ConfigSource.Read 恢复单次读（registry#319）——详见 nacos/CHANGELOG.md 的 [v0.3.2] 段。

## [nacos/v0.3.1] — 2026-12-02

- feat(nacos): 配置首读退避重试——首读失败不再永久回落本地配置（registry#316）——详见 nacos/CHANGELOG.md 的 [v0.3.1] 段。

## [nacos/v0.3.0] — 2026-12-01

- - 2026-12-01 六路审计·通信族收编（registry#301, registry#302）：registry.CloneInstances 新增——实例深拷贝单源（含 Metadata map、nil 保持 nil；nns/client copyInstances 与 instancewatcher deepCopyInstances 双副本收编面，消费方随地板波迁移）；registry/nacos 导出 BridgeHooks——configbridge 注入面三闭包单源（nacosimpl 私有逐字近同副本的收编面，其 panic 日志组件名随迁移归一 registry/nacos）

## [v0.11.0] — 2026-12-01

- - 2026-12-01 六路审计·通信族收编（registry#301, registry#302）：registry.CloneInstances 新增——实例深拷贝单源（含 Metadata map、nil 保持 nil；nns/client copyInstances 与 instancewatcher deepCopyInstances 双副本收编面，消费方随地板波迁移）；registry/nacos 导出 BridgeHooks——configbridge 注入面三闭包单源（nacosimpl 私有逐字近同副本的收编面，其 panic 日志组件名随迁移归一 registry/nacos）

## [v0.10.0] — 2026-11-30

- - feat: sdbridge 收尾两件（registry#291，2026-11-30 深挖审计）——`ResolveServiceName`（hertz/nns ↔ kitex/nns 逐字双生的三级兜底链单源，local 惰性访问器规避 nns 依赖方向）+ `ApplyRegistrar`（mock 静默/非 mock 降级显式报错门单源，kitex 两处内联分支与 hertz applyRegistrar 上收）。连带地板跑步机：pkg v0.64.0 / concurrency v0.41.1 / logx v0.14.0。

## [v0.9.0] — 2026-11-29

- refactor(nacos)!: 删除 Deprecated 兼容入口 Listen[T]（#280）——与 ListenCtx 同参同返回，0 生产调用方（7 处测试已迁 ListenCtx），doc.go 示例同步。BREAKING 迁移：Listen[T](...) → ListenCtx[T](...)（ctx 显式化，语义不变）。

关联问题单：registry#280。

## [v0.8.4] — 2026-11-23

- build: 依赖地板对齐（矩阵地板波次）——新地板：github.com/oekit/pkg v0.60.0 。零行为变化；已发布产物的 go.mod 地板此前滞后于矩阵登记版本，本版把新地板焊进已发布产物。

## [v0.8.3] — 2026-11-21

- - fix: nacosimpl Subscribe/Unsubscribe 改走 invokeWithCtxErr、ListenConfig 整段走 invokeWithCtx（#250）
- fix: configbridge regMu 去除（per-key pending 占位，慢首拉不阻塞全 client）（#250）
- fix: instancewatcher WithDiscoverTimeout 每次 Discover 独立预算——不响应 ctx 的 Discoverer 不再卡死轮询主循环（#231）
- fix: config_source Err() 成功后恢复、config_loader 新增 ListenCtx、nacosimpl Deregister 复用 validateInstance、configbridge Cancel 失败回滚 + Remove 入口（#251）

关联问题单：registry#250、registry#251、registry#231。

## [v0.8.2] — 2026-11-20

- fix(nacosimpl): invokeWithCtx 公共漏斗入口补 nil-ctx 兜底——#231 同文件只修 panic 半边，Discoverer/ConfigStore/Registrar 全部 SPI 入口经此漏斗；ConfigStore.ListenConfig/StopListenConfig 独立预检与 nacos ConfigSource.Watch 一并兜底（#240）
docs(sdbridge): import allowlist 对齐实况（pkg 已进禁令域豁免）；三处"（后续接入）"进度注收敛为点名四个消费文件（#241）

## [v0.8.1] — 2026-11-19

- 第二轮重复逻辑深挖审计（2026-11-19）registry 修复与收敛：

- fix: 权重兜底链收口恒正单口径——InfoFrom 补第三级兜底（w<=dw<=0 落 DefaultInstanceWeight），与 sdbridge.WeightOrDefault 同口径；此前 defaultWeight 也非法时产出 Weight<=0 实例写出 SPI，防线靠 nacosimpl 手写钳制副本互救；nacosimpl 手写钳制收编为 WeightOrDefault 引用（#230）
- fix: nacosimpl invokeWithCtx 的 panic 收编由 %v 拍平改走 pkg/errors.Recovered 单源——panic 值为 error 时身份经 Unwrap 透传，errors.Is/As 可达（core#136 口径，B13 同族残留面）（#231）
- refactor: instancewatcher.Start 入口与 sdbridge.withBudget 手写 nil-ctx 兜底接 contextx.OrBackground（#231）

关联问题单：registry#230、registry#231。

## [v0.8.0] — 2026-11-18

- sdbridge 新增注册预算与构造帮助:RegisterWithBudget/DeregisterWithBudget(DefaultRegisterBudget=3s,kitex#191/#212 口径收口)/InstanceEndpoint/WeightOrDefault/EnsureNotNil——根治 hertz/kitex 四 adapter 孪生漂移(#216);新包 instancewatcher:InstanceWatcher 实例轮询 watcher 自 hertz/nns/health.go 迁入,零框架依赖机制件归位(#319)

关联问题单：registry#216。

## [v0.7.0] — 2026-11-18

- 导出 DefaultGroup/DefaultInstanceWeight 常量收口,消除两仓 6+ 处硬编码靠注释互指(#214);nacosimpl Registrar 入口补端口校验 ErrInvalidPort,负端口不再 uint64 溢出(#215)

关联问题单：registry#214、registry#215。

## [v0.6.2] — 2026-11-16

- refactor: fmt.Errorf → oekit/pkg/errors 三形态对位替换（#520 替换波）+ 依赖地板抬至最新已发布

## [v0.6.1] — 2026-11-15

- 热深厚拷贝改反射单源（#195）：cloneValue JSON 往返换 pkg/reflectx.DeepCopy，未导出字段与引用字段全保，func/chan 不再被跳过
- 错误面分组与请求面同源（#196）：LoadAndMerge/ConfigSource.Read 的 cfg.Group 改 GroupOrDefault()
- parseAddr 端口范围校验（#197）：1-65535 入口拒绝包 ErrInvalidPort，GrpcPort 非 0 同门
- Discoverer 缺省错误路径归位（#198）：缺省回落先判 m.Err 返回 (nil, err)，与 ErrMap 同形状

关联问题单：registry#195、registry#196、registry#197、registry#198。

## [nacosimpl/v0.3.0] — 2026-11-13

- feat(configbridge): 新增多播桥子包——nacos-sdk ListenConfig 单槽语义抬升为多播（#177 P1）。同 (dataID, group) 重复注册新回调静默失效、Cancel 按 key 整删互杀的两处病灶闭合：按 client 身份共享表、底层只注册一次、句柄独立摘除、最后一个订阅者离开才 Cancel；per-key 派发锁 + 逐订阅 panic 隔离。nacosimpl ConfigStore（句柄栈 LIFO 适配无句柄接口，与 etcdx 替换语义同向）、nacos config_source（ctx 按句柄摘除）、config_loader（背压只拖本 key）三处接入。行为变更：无订阅 Stop 从无条件调 SDK Cancel 改为幂等 no-op。

关联问题单：registry#177。

## [nacos/v0.2.0] — 2026-11-13

- feat(configbridge): 新增多播桥子包——nacos-sdk ListenConfig 单槽语义抬升为多播（#177 P1）。同 (dataID, group) 重复注册新回调静默失效、Cancel 按 key 整删互杀的两处病灶闭合：按 client 身份共享表、底层只注册一次、句柄独立摘除、最后一个订阅者离开才 Cancel；per-key 派发锁 + 逐订阅 panic 隔离。nacosimpl ConfigStore（句柄栈 LIFO 适配无句柄接口，与 etcdx 替换语义同向）、nacos config_source（ctx 按句柄摘除）、config_loader（背压只拖本 key）三处接入。行为变更：无订阅 Stop 从无条件调 SDK Cancel 改为幂等 no-op。

关联问题单：registry#177。

## [v0.6.0] — 2026-11-13

- feat(configbridge): 新增多播桥子包——nacos-sdk ListenConfig 单槽语义抬升为多播（#177 P1）。同 (dataID, group) 重复注册新回调静默失效、Cancel 按 key 整删互杀的两处病灶闭合：按 client 身份共享表、底层只注册一次、句柄独立摘除、最后一个订阅者离开才 Cancel；per-key 派发锁 + 逐订阅 panic 隔离。nacosimpl ConfigStore（句柄栈 LIFO 适配无句柄接口，与 etcdx 替换语义同向）、nacos config_source（ctx 按句柄摘除）、config_loader（背压只拖本 key）三处接入。行为变更：无订阅 Stop 从无条件调 SDK Cancel 改为幂等 no-op。

关联问题单：registry#177。

## [nacosimpl/v0.2.1] — 2026-11-13

- fix: 第六轮 sweep 五单——netutil.ParseAddr host 可路由性判据补齐（link-local/multicast/broadcast/this-network fail-closed + 未指定地址语义判定，#157）、registrymocks SPI 契约落地（FireChange/Push 串行投递 + panic 就地收编，#158）、DiscoverAll 按服务名取值（per-service 覆盖与故障注入对全量视图生效，#159）、mocks 锁内注入口 SetXxx 补齐（#160）、nacosimpl Subscriber 送达面修口（LastErr godoc 写明钉死 SDK 恒 nil + LastPushFor 真实信号源，#161）

关联问题单：registry#157、registry#158、registry#159、registry#160、registry#161。

## [v0.5.17] — 2026-11-13

- fix: 第六轮 sweep 五单——netutil.ParseAddr host 可路由性判据补齐（link-local/multicast/broadcast/this-network fail-closed + 未指定地址语义判定，#157）、registrymocks SPI 契约落地（FireChange/Push 串行投递 + panic 就地收编，#158）、DiscoverAll 按服务名取值（per-service 覆盖与故障注入对全量视图生效，#159）、mocks 锁内注入口 SetXxx 补齐（#160）、nacosimpl Subscriber 送达面修口（LastErr godoc 写明钉死 SDK 恒 nil + LastPushFor 真实信号源，#161）

关联问题单：registry#157、registry#158、registry#159、registry#160、registry#161。

## [v0.5.16] — 2026-11-13

- Go 1.26 现代化（nacos 嵌套 range N）+ 依赖地板对齐 concurrency v0.34.1。

## [nacosimpl/v0.2.0] — 2026-11-12

- **BREAKING**（nacosimpl v0.2.0，0.x minor）删 nacosimpl.GetPodIP 纯转发零调用导出（registry#139）——全仓零引用，注册地址改走 registry.ParseAddr / registry.InfoFrom（回环/非法地址 fail-closed），nacos/doc.go 注册示例同步改写
- fix(nacosimpl): Subscriber 推送错误按服务分账（registry#142，P2）——此前 lastErr 全局单值跨服务串扰（任一服务失败置位、任一服务成功清零，A 的陈旧视图被 B 的成功推送伪装成健康）；改 map[service]error 按服务记账，LastErr() 聚合（errors.Join）、新增 LastErrFor(service)，退订成功清账；补跨服务串扰/聚合/退订清账回归测试
- fix(nacosimpl): ConfigStore ctx 纪律对齐（registry#143）——GetConfig/StopListenConfig 走 invokeWithCtx 竞速（预取消快速失败、进行中取消立即返回，新增 error-only 变体 invokeWithCtxErr），ListenConfig 进入前 ctx.Err() 预检并在 godoc 钉明 onChange 不受 ctx 管理；补回归测试 ×4
- refactor(nacosimpl): Registrar.Register/Deregister 的 group/cluster 覆盖逻辑收敛 resolveGroupCluster 单源（registry#140）；日志组件名统一模块前缀（registry#141）：nacos 包 nacos→registry/nacos、nacosimpl 包 registry/nacos→registry/nacosimpl
- fix(nacos): ConfigSource.Watch 的 ctx 收尾 goroutine 补内联 recover（registry#144）——SDK CancelListenConfig panic 不得打死宿主进程（与 onChange 的 #96 隔离同口径）；补 panic 隔离回归测试
- build: Go 地板 1.24.0→1.26.0（根 + nacos + nacosimpl 三模块，ci.yml go-version '1.26'）；logx 地板 v0.9.2→v0.10.0；EncodeTargetTags/copyMetadata 改 slices.Sorted(maps.Keys())/maps.Clone

关联问题单：registry#139、registry#140、registry#141、registry#142、registry#143、registry#144。

## [nacos/v0.1.14] — 2026-11-12

- **BREAKING**（nacosimpl v0.2.0，0.x minor）删 nacosimpl.GetPodIP 纯转发零调用导出（registry#139）——全仓零引用，注册地址改走 registry.ParseAddr / registry.InfoFrom（回环/非法地址 fail-closed），nacos/doc.go 注册示例同步改写
- fix(nacosimpl): Subscriber 推送错误按服务分账（registry#142，P2）——此前 lastErr 全局单值跨服务串扰（任一服务失败置位、任一服务成功清零，A 的陈旧视图被 B 的成功推送伪装成健康）；改 map[service]error 按服务记账，LastErr() 聚合（errors.Join）、新增 LastErrFor(service)，退订成功清账；补跨服务串扰/聚合/退订清账回归测试
- fix(nacosimpl): ConfigStore ctx 纪律对齐（registry#143）——GetConfig/StopListenConfig 走 invokeWithCtx 竞速（预取消快速失败、进行中取消立即返回，新增 error-only 变体 invokeWithCtxErr），ListenConfig 进入前 ctx.Err() 预检并在 godoc 钉明 onChange 不受 ctx 管理；补回归测试 ×4
- refactor(nacosimpl): Registrar.Register/Deregister 的 group/cluster 覆盖逻辑收敛 resolveGroupCluster 单源（registry#140）；日志组件名统一模块前缀（registry#141）：nacos 包 nacos→registry/nacos、nacosimpl 包 registry/nacos→registry/nacosimpl
- fix(nacos): ConfigSource.Watch 的 ctx 收尾 goroutine 补内联 recover（registry#144）——SDK CancelListenConfig panic 不得打死宿主进程（与 onChange 的 #96 隔离同口径）；补 panic 隔离回归测试
- build: Go 地板 1.24.0→1.26.0（根 + nacos + nacosimpl 三模块，ci.yml go-version '1.26'）；logx 地板 v0.9.2→v0.10.0；EncodeTargetTags/copyMetadata 改 slices.Sorted(maps.Keys())/maps.Clone

关联问题单：registry#139、registry#140、registry#141、registry#142、registry#143、registry#144。

## [v0.5.15] — 2026-11-12

- **BREAKING**（nacosimpl v0.2.0，0.x minor）删 nacosimpl.GetPodIP 纯转发零调用导出（registry#139）——全仓零引用，注册地址改走 registry.ParseAddr / registry.InfoFrom（回环/非法地址 fail-closed），nacos/doc.go 注册示例同步改写
- fix(nacosimpl): Subscriber 推送错误按服务分账（registry#142，P2）——此前 lastErr 全局单值跨服务串扰（任一服务失败置位、任一服务成功清零，A 的陈旧视图被 B 的成功推送伪装成健康）；改 map[service]error 按服务记账，LastErr() 聚合（errors.Join）、新增 LastErrFor(service)，退订成功清账；补跨服务串扰/聚合/退订清账回归测试
- fix(nacosimpl): ConfigStore ctx 纪律对齐（registry#143）——GetConfig/StopListenConfig 走 invokeWithCtx 竞速（预取消快速失败、进行中取消立即返回，新增 error-only 变体 invokeWithCtxErr），ListenConfig 进入前 ctx.Err() 预检并在 godoc 钉明 onChange 不受 ctx 管理；补回归测试 ×4
- refactor(nacosimpl): Registrar.Register/Deregister 的 group/cluster 覆盖逻辑收敛 resolveGroupCluster 单源（registry#140）；日志组件名统一模块前缀（registry#141）：nacos 包 nacos→registry/nacos、nacosimpl 包 registry/nacos→registry/nacosimpl
- fix(nacos): ConfigSource.Watch 的 ctx 收尾 goroutine 补内联 recover（registry#144）——SDK CancelListenConfig panic 不得打死宿主进程（与 onChange 的 #96 隔离同口径）；补 panic 隔离回归测试
- build: Go 地板 1.24.0→1.26.0（根 + nacos + nacosimpl 三模块，ci.yml go-version '1.26'）；logx 地板 v0.9.2→v0.10.0；EncodeTargetTags/copyMetadata 改 slices.Sorted(maps.Keys())/maps.Clone

关联问题单：registry#139、registry#140、registry#141、registry#142、registry#143、registry#144。

## [v0.5.14] — 2026-11-11

- docs(config): ConfigStore.ListenConfig SPI 补「panic 隔离」「回调串行、不并发」契约（#125、#127）——与 nacosimpl v0.1.14 的实现修复配套，堵住下一个实现面。本 train 同时发布 nacos/v0.1.13（#126）与 nacosimpl/v0.1.14（#125、#127）。

关联问题单：oekit/registry#125、oekit/registry#126、oekit/registry#127。

## [nacosimpl/v0.1.14] — 2026-11-11

- fix(nacosimpl): ConfigStore 回调串行投递（#127）——SDK 对同一 dataID 每次推送各起一个新 goroutine 裸调 OnChange（config_client.go:103 `go listener(...)`），两次连更并发、乱序进入消费方 onChange，与 etcdx ConfigStore「回调串行执行、不会并发调用 onChange」的承诺分裂，快速连更可能旧配置最后生效（热更最终态停在过期配置）且与读侧构成数据竞争。修法：OnChange 闭包内投递互斥锁串行化（与 etcdx 口径对齐），registry.ConfigStore.ListenConfig 的 SPI 文档补「回调串行、不并发」契约，让两种后端实现行为可互换

关联问题单：oekit/registry#127。

- fix(nacosimpl): ConfigStore.ListenConfig 消费回调 panic 就地隔离（#125）——SDK config 派发链在独立 goroutine 上裸调 OnChange（config_client.go:103 `go listener(...)` 全程无 recover），onChange 解析配置 panic 会沿派发 goroutine 上抛打死宿主进程；与 #96 同构换道复发（naming Subscribe / nacos.Listen / nacos.ConfigSource.Watch 均已收编，唯独 config store 漏网）。修法：OnChange 闭包内 defer recover 转 Error 日志 + stack（与 nacos.Listen 的 #96 收编逐字同款），并给 registry.ConfigStore.ListenConfig 的 SPI 文档补 panic 隔离契约，堵住下一个实现面

关联问题单：oekit/registry#125。

- build: 依赖地板对齐——github.com/oekit/registry v0.5.14（随本 train 发布）。

## [nacos/v0.1.13] — 2026-11-11

- fix(nacos): ConfigSource.Watch 的 ctx 取消后自动反注册 SDK 监听（#126）——此前 Watch 注册后无任何停止出口，注释谎称「SDK 无监听反注册 API」（与同矩阵 nacosimpl.StopListenConfig 直接矛盾，SDK 的 IConfigClient.CancelListenConfig 一直存在）：被取消的 watcher 留下永不反注册的 SDK 监听（cacheMap 条目、服务端数据监听、推送 goroutine 只增不减），排障时按注释以为「已无监听」被误导。修法：Watch 注册成功后挂 ctx 取消钩子，取消即调 CancelListenConfig 反注册（与 nacosimpl.StopListenConfig 同一 API），删除虚假注释

关联问题单：oekit/registry#126。

## [v0.5.13] — 2026-11-10

- - build: 依赖地板对齐（第二轮发版后 floor sync，无代码变更）

## [nacosimpl/v0.1.13] — 2026-11-10

- - build: 嵌套地板发布——registry v0.5.12（floor sync，无代码变更）

## [nacos/v0.1.12] — 2026-11-10

- - fix: ParseAddr 端口维度补 1-65535 范围校验，ErrInvalidPort 可 errors.Is 判定（#104）
- - fix(nacos): Listen 热更合并基线改 atomic.Pointer 承接最近一次交付结果，第二次变更不再回滚第一次（#105）

关联问题单：registry#104、registry#105。

## [v0.5.12] — 2026-11-10

- - fix: ParseAddr 端口维度补 1-65535 范围校验，ErrInvalidPort 可 errors.Is 判定（#104）
- - fix(nacos): Listen 热更合并基线改 atomic.Pointer 承接最近一次交付结果，第二次变更不再回滚第一次（#105）

关联问题单：registry#104、registry#105。

## [nacosimpl/v0.1.12] — 2026-11-09

- fix(nacosimpl): Unsubscribe 复用注册 param 指针真正退订（#95）；消费者回调 panic 隔离（#96）

关联问题单：registry#95、registry#96。

## [nacos/v0.1.11] — 2026-11-09

- fix(nacosimpl): Unsubscribe 复用注册 param 指针真正退订（#95）；消费者回调 panic 隔离（#96）

关联问题单：registry#95、registry#96。

## [v0.5.11] — 2026-11-09

- fix(nacosimpl): Unsubscribe 复用注册 param 指针真正退订（#95）；消费者回调 panic 隔离（#96）

关联问题单：registry#95、registry#96。

## [nacosimpl/v0.1.11] — 2026-11-09

- fix(nacosimpl): toInstance 保留 ClusterName——按集群过滤发现的实例可归属集群（#94）

关联问题单：registry#94。

## [v0.5.10] — 2026-11-09

- fix(nacosimpl): toInstance 保留 ClusterName——按集群过滤发现的实例可归属集群（#94）

关联问题单：registry#94。

## [v0.5.9] — 2026-11-08

### chore: v0.5.8 干净重发（tag 快照缺段，代码与 v0.5.8 完全一致）

v0.5.8 tag 打在补段 PR 合入前（protect-release-tags 不可移动）；消费方请使用 v0.5.9。

## [v0.5.8] — 2026-11-08

### fix(netutil): POD_IP 回环在回退网卡探测前显式拒绝——不被 GetPodIP 的非法值兜底静默掩盖（#77 纵深补丁）

POD_IP=::1 时 core#87 口径的 GetPodIP 会当非法值回退网卡探测，注册面拿到看似可拨通的地址、ErrLoopbackAddr 失效（CI 实测抓到）。

## [v0.5.7] — 2026-11-08

- fix(netutil): ParseAddr 判据收紧——「不是 IP 字面量」的主机一律拒绝（#77，ErrInvalidHostAddr 新错误，与 ErrLoopbackAddr 同族）——修复前判据是「解析成功且是回环 ⇒ 拒」（#64），解析失败分支未被覆盖：域名/垃圾串 host 原样放行且 err==nil，POD_IP 配错时实例以不可拨通地址注册、全程无告警（core#87 已在上游拦非法 POD_IP，本判据是注册面的纵深）；另明确「带 zone 的 IPv6（fe80::1%eth0）」语义并写进文档：地址合法但 zone 是本机接口名，消费方永远拨不通 ⇒ 同按 ErrInvalidHostAddr 拒绝

关联问题单：registry#77。

## [nacosimpl/v0.1.10] — 2026-11-08

- build: 依赖地板对齐——本版把 oekit 依赖地板抬到各依赖当前最新已发布版本（matrix-tools/scripts/align_floors.py 维护轮）

## [nacos/v0.1.10] — 2026-11-08

- build: 依赖地板对齐——本版把 oekit 依赖地板抬到各依赖当前最新已发布版本（matrix-tools/scripts/align_floors.py 维护轮）

## [v0.5.6] — 2026-11-08

- build: 依赖地板对齐——本版把 oekit 依赖地板抬到各依赖当前最新已发布版本（matrix-tools/scripts/align_floors.py 维护轮）

## [nacosimpl/v0.1.9] — 2026-11-07

- build: 父模块地板对齐（嵌套 go.mod 的父仓 require 跟随最新，audit 门禁项）

## [nacos/v0.1.9] — 2026-11-07

- build: 父模块地板对齐（嵌套 go.mod 的父仓 require 跟随最新，audit 门禁项）

## [nacosimpl/v0.1.8] — 2026-11-07

- fix(registry): EncodeTargetTags 的 tag key/value 经 QueryEscape——分隔符只由编码器产生，缓存 key 碰撞面关闭（#63）
- fix(registry): ParseAddr 对回环结果 fail-closed 拒绝注册（ErrLoopbackAddr 哨兵）——GetPodIP 静默回退 127.0.0.1 不再进入注册面（core 侧 GetPodIP 回退 ERROR 见 oekit#141/core v0.13.1）（#64）
- fix(nacosimpl): Registrar/Discoverer 的 ctx 真正下探（invokeWithCtx 竞速）——关停期反注册超时预算生效，SDK panic 转 error（#65）

关联问题单：registry#63、registry#64、registry#65。

## [nacos/v0.1.8] — 2026-11-07

- fix(registry): EncodeTargetTags 的 tag key/value 经 QueryEscape——分隔符只由编码器产生，缓存 key 碰撞面关闭（#63）
- fix(registry): ParseAddr 对回环结果 fail-closed 拒绝注册（ErrLoopbackAddr 哨兵）——GetPodIP 静默回退 127.0.0.1 不再进入注册面（core 侧 GetPodIP 回退 ERROR 见 oekit#141/core v0.13.1）（#64）
- fix(nacosimpl): Registrar/Discoverer 的 ctx 真正下探（invokeWithCtx 竞速）——关停期反注册超时预算生效，SDK panic 转 error（#65）

关联问题单：registry#63、registry#64、registry#65。

## [v0.5.5] — 2026-11-07

- fix(registry): EncodeTargetTags 的 tag key/value 经 QueryEscape——分隔符只由编码器产生，缓存 key 碰撞面关闭（#63）
- fix(registry): ParseAddr 对回环结果 fail-closed 拒绝注册（ErrLoopbackAddr 哨兵）——GetPodIP 静默回退 127.0.0.1 不再进入注册面（core 侧 GetPodIP 回退 ERROR 见 oekit#141/core v0.13.1）（#64）
- fix(nacosimpl): Registrar/Discoverer 的 ctx 真正下探（invokeWithCtx 竞速）——关停期反注册超时预算生效，SDK panic 转 error（#65）

关联问题单：registry#63、registry#64、registry#65。

## [nacos/v0.1.7] — 2026-11-06

- fix(nacos): Group 空值统一回填 `DEFAULT_GROUP` + Listen/Watch 失败可感知（[#51](https://github.com/oekit/registry/issues/51)、[#53](https://github.com/oekit/registry/issues/53)）——文档与 yaml 注释宣称的 Group 默认值此前从未被应用：GetConfig 对空 Group SDK 侧兜底（读路径侥幸工作），`ListenConfig` 对空 Group 直接报错 "Group can not be empty" 且被门面吞掉——YAML 省略 group 时热更从未注册，改配置永远不触发 onChange。修法：`Bootstrap.GroupOrDefault()` 统一回填（与 nacosimpl 同口径，全部 SDK 调用点接线）；**BREAKING** `Listen[T]` 改为返回 error（0.x 允许 breaking）——监听未挂上时调用方必须能感知，失败即 fail-fast；`ConfigSource.Watch` 因实现 core/config 接口（void 签名）不改签名，失败经新增的 **`ConfigSource.Err()`** 可查询（nil=监听已挂上），需 fail-fast 的调用方 Watch 后检查

关联问题单：registry#51、registry#53。

## [nacosimpl/v0.1.7] — 2026-11-06

- fix(nacosimpl): Subscribe 推送错误可感知面（[#54](https://github.com/oekit/registry/issues/54)）——SDK 推送失败此前只 log.Error 后 return：不更新状态、无重试，本地缓存（discover 侧视图）滞留旧版本直至下次推送，无任何可见信号。修法：新增 `Subscriber.LastErr()` 可查询（推送失败非 nil、成功推送清零），供健康检查/巡检暴露「视图可能过期」；日志点名明缓存可能滞后

关联问题单：registry#54。

## [nacosimpl/v0.1.6] — 2026-11-06

- build: 矩阵依赖地板对齐（维护轮 #233）

## [nacos/v0.1.5] — 2026-11-06

- build: 矩阵依赖地板对齐（维护轮 #233）

## [nacosimpl/v0.1.5] — 2026-11-06

- build: 矩阵依赖地板对齐（维护轮 #233）

## [nacos/v0.1.4] — 2026-11-06

- build: 矩阵依赖地板对齐（维护轮 #233）

## [v0.5.4] — 2026-11-06

- build: 矩阵依赖地板对齐（维护轮 #233）

## [nacosimpl/v0.1.4] — 2026-11-03

- build: 把父仓 registry v0.5.3 与 logx v0.8.2 的地板带进已发布产物（nacos/nacosimpl 原快照嵌的是更旧的父仓地板，消费方拿不到最新内容）（registry#49）

关联问题单：registry#49。

## [nacos/v0.1.3] — 2026-11-03

- build: 把父仓 registry v0.5.3 与 logx v0.8.2 的地板带进已发布产物（nacos/nacosimpl 原快照嵌的是更旧的父仓地板，消费方拿不到最新内容）（registry#49）

关联问题单：registry#49。

## [nacosimpl/v0.1.3] — 2026-11-03

- build: 矩阵内依赖地板对齐——把父仓 registry v0.5.2 与 logx v0.8.1 的地板带进已发布产物（nacosimpl 原快照嵌的是 registry v0.5.1 + logx v0.8.0，消费方拿不到新地板内容）

## [nacos/v0.1.2] — 2026-11-03

- build: 矩阵内依赖地板对齐——把父仓 registry v0.5.2 与 logx v0.8.1 的地板带进已发布产物（nacosimpl 原快照嵌的是 registry v0.5.1 + logx v0.8.0，消费方拿不到新地板内容）

## [v0.5.3] — 2026-11-03

- build: 矩阵内依赖地板对齐——把父仓 registry v0.5.2 与 logx v0.8.1 的地板带进已发布产物（nacosimpl 原快照嵌的是 registry v0.5.1 + logx v0.8.0，消费方拿不到新地板内容）

## [nacosimpl/v0.1.2] — 2026-11-03

- ci(dependabot): 补登记嵌套模块目录（/nacos、/nacosimpl）——未登记的嵌套模块依赖永远不会被提议升级且零报错（PR #36）：本仓曾漏登记两个嵌套模块 ⇒ 共 130 项间接依赖被静默冻结（形态是「直接依赖都是最新、落后全在间接依赖」⇒ 冻结落在下游的构建产物上）
- build: 矩阵内依赖地板对齐（align_floors 不动点）：core v0.9.2 → v0.12.1——registry 根模块的 go.mod **仍只 require core**（不直接引入第三方；消费方模块图里的 hertz / yaml.v3 来自 **core 的传递依赖**，本仓不承诺「模块图零第三方」），拆嵌套模块的隔离结论不变（消费方模块图不含 nacos-sdk）

## [nacos/v0.1.1] — 2026-11-03

- ci(dependabot): 补登记嵌套模块目录（/nacos、/nacosimpl）——未登记的嵌套模块依赖永远不会被提议升级且零报错（PR #36）：本仓曾漏登记两个嵌套模块 ⇒ 共 130 项间接依赖被静默冻结（形态是「直接依赖都是最新、落后全在间接依赖」⇒ 冻结落在下游的构建产物上）
- build: 矩阵内依赖地板对齐（align_floors 不动点）：core v0.9.2 → v0.12.1——registry 根模块的 go.mod **仍只 require core**（不直接引入第三方；消费方模块图里的 hertz / yaml.v3 来自 **core 的传递依赖**，本仓不承诺「模块图零第三方」），拆嵌套模块的隔离结论不变（消费方模块图不含 nacos-sdk）

## [v0.5.2] — 2026-11-03

- ci(dependabot): 补登记嵌套模块目录（/nacos、/nacosimpl）——未登记的嵌套模块依赖永远不会被提议升级且零报错（PR #36）：本仓曾漏登记两个嵌套模块 ⇒ 共 130 项间接依赖被静默冻结（形态是「直接依赖都是最新、落后全在间接依赖」⇒ 冻结落在下游的构建产物上）
- build: 矩阵内依赖地板对齐（align_floors 不动点）（#43）：core v0.9.2 → v0.12.1——registry 根模块的 go.mod **仍只 require core**（不直接引入第三方；消费方模块图里的 hertz / yaml.v3 来自 **core 的传递依赖**，本仓不承诺「模块图零第三方」），拆嵌套模块的隔离结论不变（消费方模块图不含 nacos-sdk）

## [nacosimpl/v0.1.1] — 2026-10-28

- build: 父模块依赖地板 v0.5.0 → v0.5.1（跟随 registry v0.5.1 发版）

## [v0.5.1] — 2026-10-28

- fix(registry): 包文档的示例**编译不过**——① `nacosimpl.WithGroup(...)` 该符号不存在（真实的是 `WithRegistrarGroup`/`WithDiscovererGroup`/`WithSubscriberGroup` 三个各自独立的选项）；② `NewConfigStore`/`NewRegistrar` 等返回 `(*T, error)`，示例漏了 error；③ 本包**目录名是 `nacosimpl`、包名却是 `nacos`**（与 `registry/nacos` 同名 ⇒ 同时 import 会 `nacos redeclared`），示例既没展示别名 import 又直接用 `nacosimpl.` 前缀。示例按真实签名改正，并补一条用例把文档承诺的调用形态逐一编译一遍 ⇒ 文档再漂移时当场红

## [nacosimpl/v0.1.0] — 2026-10-21

- Nacos 实现拆成嵌套模块 registry/nacosimpl 与 registry/nacos——根仓回归零第三方依赖（实测 nacos-sdk-go/v2 单独引入即拖 63 个第三方模块，不隔离时只要 SPI 接口的消费方也被连带拖入）；import 路径不变，消费方需在 go.mod 里补 go get github.com/oekit/registry/nacosimpl

## [nacos/v0.1.0] — 2026-10-21

- Nacos 实现拆成嵌套模块 registry/nacosimpl 与 registry/nacos——根仓回归零第三方依赖（实测 nacos-sdk-go/v2 单独引入即拖 63 个第三方模块，不隔离时只要 SPI 接口的消费方也被连带拖入）；import 路径不变，消费方需在 go.mod 里补 go get github.com/oekit/registry/nacosimpl

## [v0.5.0] — 2026-10-21

- Nacos 实现拆成嵌套模块 registry/nacosimpl 与 registry/nacos——根仓回归零第三方依赖（实测 nacos-sdk-go/v2 单独引入即拖 63 个第三方模块，不隔离时只要 SPI 接口的消费方也被连带拖入）；import 路径不变，消费方需在 go.mod 里补 go get github.com/oekit/registry/nacosimpl

## [v0.4.2] — 2026-10-19

- build: 矩阵内依赖地板对齐（align_floors 不动点）：core v0.7.0 → v0.9.2、logx v0.6.0 → v0.7.0

## [v0.4.1] — 2026-10-17

- fix(deps): core 地板 v0.6.0 → v0.7.0、logx 地板 v0.5.0 → v0.6.0（零代码改动）

# Changelog — oekit/registry

由 ekit v0.34.0（git.enjoye.top/enjoydream/ekit，冻结维护）拆分而来。所有 notable 变更记录如下。

## [v0.4.0] — 2026-10-17

### Breaking
- **SPI 包提升至模块根**（与 bootstrap/gormx/hertz/httpx/middleware/network 收平先例一致）：
  - `github.com/oekit/registry/registry` → `github.com/oekit/registry`
  - `github.com/oekit/registry/registry/nacos` → `github.com/oekit/registry/nacosimpl`
  - `github.com/oekit/registry/registry/sdbridge` → `github.com/oekit/registry/sdbridge`
  仅移动目录与导入路径，代码零逻辑变化
- 删除 `Instance.GetWeight()`——负载均衡已迁至 httpx/loadbalance Selector，经 `Node.Weight()` 读取

## [v0.3.1] — 2026-10-17

- fix(deps): 内部依赖地板 core v0.4.0 → v0.6.0、logx v0.1.9 → v0.5.0；go 最低版本降至 1.24.0——x/net v0.50.0、grpc v1.80.0、genproto/rpc 20260120 锁 go1.24 兼容版

## [v0.3.0] — 2026-10-16

### Breaking
- `config` 子包整体迁出至 [oekit/core](https://github.com/oekit/core) v0.4.0
  （`github.com/oekit/registry/config` → `github.com/oekit/core/config`，API 不变）。
  config 只依赖 yaml+logx，原先挂在 registry 下导致只需文件加载的服务被迫拖
  Nacos SDK 依赖树；本仓不再承担本地配置文件加载职责

### 保留
- `registry/nacos.ConfigSource`（实现 `core/config.ConfigSource`）——Nacos 配置源
  适配器，配合 `core/config.ConfigWatcher` 做远端配置热更新

### 迁移
- import 路径替换即可，无 API 变化

## [v0.2.6] — 2026-10-15

- v0.2.6

## [v0.1.0] — 2026-10-15

自 ekit v0.34.0（git.enjoye.top/enjoydream/ekit，冻结维护）拆分而来的初始公开版本，完成拆分稳定化：模块路径统一为 `github.com/oekit/registry`，多轮拆分/合并收敛至当前模块边界，组织基建（共享 CI workflow、golangci v2、Dependabot）就位。