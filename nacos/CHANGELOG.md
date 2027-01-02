# Changelog — oekit/registry/nacos

由 oekit/registry v0.5.0 拆分而来（Nacos 客户端门面独立成模块——nacos-sdk 重依赖
隔离在此，registry 根仓回归零第三方依赖）。

## [v0.5.0] — 2027-01-02

- 随本次 train 一并发布（只发嵌套模块，父模块本次不发版）（registry#456）

关联问题单：registry#456。

## [v0.4.3] — 2027-01-01

- 随本次 train 一并发布（只发嵌套模块，父模块本次不发版）

## [v0.4.2] — 2026-12-10

- 跟随 registry v0.11.5 发版（release_train 嵌套 train）

## [v0.4.1] — 2026-12-08

- 随本次 train 一并发布（只发嵌套模块，父模块本次不发版）

## [v0.4.0] — 2026-12-05

- 随本次 train 一并发布（只发嵌套模块，父模块本次不发版）

## [v0.3.2] — 2026-12-02

- fix(nacos): 首读退避重试**收窄到配置加载面**——ConfigSource.Read 恢复单次读（registry#319）——v0.3.1 把重试同时铺到了「配置加载」面（LoadAndMerge）与「按次读」面（ConfigSource.Read），后者是**越界**：读面每次变更通知都会再读一次，且**失败语义归调用方**（core/config watcher 自己报错；kitex 治理层要立刻看到读失败才记降级态 + 后台退避重试）。上游在读面内隐式重试 ⇒ 失败信号被重试吞掉 ⇒ 调用方看不到「读失败」，降级态永不出现（kitex 实测：首拉失败被重试掩盖 ⇒ 降级态缺失，治理面门禁变红）。修法：Read 恢复 v0.3.0 的单次读语义（GetConfig 调一次、失败原样上抛），重试只保留在 LoadAndMerge（配置加载面：启动期一次性读取并与本地配置合并，那里「读失败即永久回落本地配置」，重试才有语义）。Bootstrap 的 FirstReadAttempts / FirstReadBackoffSeconds 口径同步收窄到加载面（字段与 yaml tag 不变，语义范围收窄）。判据：新增两条用例钉住「读面只调一次 GetConfig、失败原样上抛」（变异自证：把读面重新接回首读重试路径 ⇒ 用例立即变红）

关联问题单：oekit/registry#319。

## [v0.3.1] — 2026-12-02

- feat(nacos): 配置首读退避重试——首读失败不再永久回落本地配置（registry#316）——首读失败在「Nacos 开了鉴权 + ClusterIP 短暂没有 ready 后端」时是常态而非异常：SDK 取配置前必须先 login，此刻 login connection refused ⇒ 拿不到 token ⇒ 后续读取一律 403「user not found」；又因消费方普遍把 NotLoadCacheAtStart 设成 true（没有本地缓存兜底）⇒ **首读失败即永久回落本地配置**：运行时真相源当场失效，而按回落配置建好的客户端（S3/MinIO 等）不会随后重建。修法：Bootstrap 新增 FirstReadAttempts（0=默认 3 次，负数=关闭重试）与 FirstReadBackoffSeconds（0=默认 2s，第 n 次尝试前睡 (n-1)×base），LoadAndMerge 与 ConfigSource.Read 共用同一条重试路径（loadRemoteConfig）。默认开启而非默认关闭——首读失败的代价是「运行时真相源静默失效」；只重试「取配置」失败，取到内容但为空不是失败；最终仍失败照旧上抛错误，消费方「回落本地配置」的降级语义逐字不变

关联问题单：oekit/registry#316。

## [v0.3.0] — 2026-12-01

- 跟随 registry v0.11.0 发版（release_train 嵌套 train）

## [v0.2.0] — 2026-11-13

- 跟随 registry v0.6.0 发版（release_train 嵌套 train）（registry#177）

关联问题单：registry#177。

## [v0.1.14] — 2026-11-12

- 跟随 registry v0.5.15 发版（release_train 嵌套 train）（registry#139、registry#140、registry#141、registry#142、registry#143、registry#144）

关联问题单：registry#139、registry#140、registry#141、registry#142、registry#143、registry#144。

## [v0.1.13] — 2026-11-11

- fix(nacos): ConfigSource.Watch 的 ctx 取消后自动反注册 SDK 监听（#126）——此前 Watch 注册后无任何停止出口，注释谎称「SDK 无监听反注册 API」（与同矩阵 nacosimpl.StopListenConfig 直接矛盾，SDK 的 IConfigClient.CancelListenConfig 一直存在）：被取消的 watcher 留下永不反注册的 SDK 监听（cacheMap 条目、服务端数据监听、推送 goroutine 只增不减），排障时按注释以为「已无监听」被误导。修法：Watch 注册成功后挂 ctx 取消钩子，取消即调 CancelListenConfig 反注册（与 nacosimpl.StopListenConfig 同一 API），删除虚假注释

关联问题单：oekit/registry#126。

## [v0.1.12] — 2026-11-10

- 跟随 registry v0.5.12 发版（release_train 嵌套 train）（registry#104、registry#105）

关联问题单：registry#104、registry#105。

## [v0.1.11] — 2026-11-09

- 跟随 registry v0.5.11 发版（release_train 嵌套 train）（registry#95、registry#96）

关联问题单：registry#95、registry#96。

## [v0.1.10] — 2026-11-08

- 随本次 train 一并发布（只发嵌套模块，父模块本次不发版）

## [v0.1.9] — 2026-11-07

- 随本次 train 一并发布（只发嵌套模块，父模块本次不发版）

## [v0.1.8] — 2026-11-07

- 跟随 registry v0.5.5 发版（release_train 嵌套 train）（registry#63、registry#64、registry#65）

关联问题单：registry#63、registry#64、registry#65。

## [v0.1.7] — 2026-11-06

- 随本次 train 一并发布（只发嵌套模块，父模块本次不发版）（registry#51、registry#53、registry#54）

关联问题单：registry#51、registry#53、registry#54。

## [v0.1.5] — 2026-11-06

- 随本次 train 一并发布（只发嵌套模块，父模块本次不发版）

## [v0.1.4] — 2026-11-06

- 跟随 registry v0.5.4 发版（release_train 嵌套 train）

## [v0.1.3] — 2026-11-03

- 随本次 train 一并发布（只发嵌套模块，父模块本次不发版）（registry#49）

关联问题单：registry#49。

## [v0.1.2] — 2026-11-03

- 跟随 registry v0.5.3 发版（release_train 嵌套 train）

## [v0.1.1] — 2026-11-03

- 跟随 registry v0.5.2 发版（release_train 嵌套 train）

## [v0.1.0] — 2026-10-21

- refactor: 自 registry v0.5.0 拆出为独立模块——**import 路径不变**
  （`github.com/oekit/registry/nacos`），变的只是「由哪个 module 提供」：
  消费方需在自己的 go.mod 里补 `github.com/oekit/registry/nacos`
- build: 依赖 nacos-sdk-go v2 + core/config + logx；父仓 registry 保持零第三方依赖
  （实测：nacos-sdk-go/v2 单独引入即拖 63 个第三方模块，不隔离时只要 SPI 接口的
  消费方也会被连带拖入）
