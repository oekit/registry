// Package nacos 提供 [registry] 接口的 Nacos 实现。
//
// 本包封装 nacos-sdk-go 的 naming_client 和 config_client，
// 实现 registry 包定义的 Registrar、Discoverer、Subscriber 和 ConfigStore 接口。
//
// # 与 ekit/nacos 包的关系
//
//	ekit/nacos         SDK 薄封装：Bootstrap 配置、NewNamingClient/NewConfigClient 工厂
//	ekit/registry      provider 无关的抽象接口
//	registry/nacos/nacosimpl（本包）  将 SDK client 适配为 registry 接口
//
// 典型用法：
//
// 本包**的目录名是 nacosimpl，但包名是 nacos**（与 registry/nacos 同名）⇒
// import 时必须起别名，否则与 registry/nacos 同时 import 时会「nacos redeclared」。
// org 内既有消费方一律按 `nacosimpl "github.com/oekit/registry/nacos/nacosimpl"` 引入。
//
// 本包原为独立嵌套模块 github.com/oekit/registry/nacosimpl（nacosimpl/vX.Y.Z
// 版本线，冻结在 v0.3.10）；2027-01（registry#456）并回 registry/nacos 模块成为
// 同模块子包，旧模块路径与 tag 线停发，消费方改 import 前缀即可。
//
// # 兄弟依赖声明（mt#374）
//
// 本包 import registry/nacos（本模块根包）复用 BridgeHooks 单源
// （registry#302：Listen/Cancel 是对同一 IConfigClient 的同一对 SDK 调用，
// 逐字近同副本纯冗余）。并回前两单元同为 nacos-sdk 重依赖嵌套模块——兄弟
// 拖拽不新增任何第三方权重，属显式设计分层（该例外曾在 matrix-tools
// consumer_probe 的 DECLARED_SIBLING_DEPS 登记并写明理由，声明制不许静默
// 豁免）；并回后为本模块内子包→根包引用，不再跨模块。
//
//	import nacosimpl "github.com/oekit/registry/nacos/nacosimpl"
//
//	namingClient, _ := nacos.NewNamingClient(cfg)
//	configClient, _ := nacos.NewConfigClient(cfg)
//
//	reg, err := nacosimpl.NewRegistrar(namingClient, nacosimpl.WithRegistrarGroup(cfg.Group))
//	if err != nil {
//	    return err
//	}
//	disc, err := nacosimpl.NewDiscoverer(namingClient, nacosimpl.WithDiscovererGroup(cfg.Group))
//	if err != nil {
//	    return err
//	}
//	sub, err := nacosimpl.NewSubscriber(namingClient, nacosimpl.WithSubscriberGroup(cfg.Group))
//	if err != nil {
//	    return err
//	}
//	store, err := nacosimpl.NewConfigStore(configClient)
//	if err != nil {
//	    return err
//	}
//
// 所有实现均满足并发安全要求（底层 SDK client 自身并发安全）。
//
// 生命周期: Stable
package nacos
