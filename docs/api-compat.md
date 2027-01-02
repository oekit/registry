# API 兼容口径

> **口径单源**：三档分级、breaking 定义、`since` 复算公式、嵌套模块边界与 `symbols` `remove` 纪律统一见 [`oekit/matrix-tools/docs/api-lifecycle-guide.md`](https://github.com/oekit/matrix-tools/blob/main/docs/api-lifecycle-guide.md)。

本仓按 oekit 的 api-lifecycle 治理清单管理导出面稳定性：各模块的
`api-lifecycle.yaml` 是声明面，各包 package doc 的 `// 生命周期: <级别>` 标记是
可执行面，`matrix-tools/scripts/api_lifecycle_gate.py` 在 CI 双向核对「清单 ↔
包注释标记 ↔ 生产包集合」三处一致（新增包未登记 / level 与标记不一致 / 标记
缺失或重复 ⇒ 红）。

## 三档定义

- **Experimental**：可随时改、删、拆，不承诺任何兼容；升级风险自负。适用于
  消费方为零、接口仍在演进，或测试辅助类的包。
- **Stable**：同一 minor 线内只允许 additive（新增导出符号、新增方法且给零值
  默认实现、新增错误值）；跨 minor 需要破坏性变更时，先走降级流程（降为
  Experimental + 公告）再改——降级是承诺的兑现方式，不是违约。
- **Deprecated**：本身仍按 Stable 兼容，但必须给替代符号与迁移路径；删除只
  发生在 minor 版本边界，且 CHANGELOG 必须带 BREAKING 段。

`breaking = 改已有导出符号的签名 / 改可观测语义 / 改默认值 / 删导出符号`。
修 bug（行为向文档已声明的语义收敛）不算 breaking。

## 本仓承诺

| 模块 | 包 | 级别 | since | 一句话 |
|---|---|---|---|---|
| 根模块 | `.` | Stable | v0.12.0 | provider 无关注册发现 SPI（Instance/Registrar/Discoverer/Subscriber/ConfigStore + 实例模型/netutil） |
| 根模块 | `instancewatcher` | Stable | v0.8.0 | 框架无关实例轮询 watcher（hertz/nns/health.go 迁入单源） |
| 根模块 | `sdbridge` | Stable | v0.5.0 | 服务发现适配器共享核心（拉取+校验+错误包装、注册预算、端点/权重帮助） |
| 根模块 | `configbridge` | Experimental | v0.6.0 | 配置监听多播桥注入面（外部消费方为零，接口仍在收敛） |
| 根模块 | `registrymocks` | Experimental | v0.1.0 | 四接口统一 mock 测试套件（只被 _test.go 引用） |
| nacos | `.` | Stable | v0.4.1 | Nacos 配置源 / 客户端门面（Bootstrap、LoadAndMerge/ListenCtx、ConfigSource） |
| nacos | `nacosimpl` | Stable | v0.5.0 | Nacos SDK 的 Registrar/Discoverer/Subscriber/ConfigStore 实现（2027-01 自独立模块并回 nacos 子包；旧模块 `github.com/oekit/registry/nacosimpl` 冻结在 v0.3.10） |

`since` 的口径 = **当前级别承诺的起点**：最后一次 breaking 的**下一发布版**——
最后一次 breaking 当版仍含破坏性变更，承诺自其后的第一个发布版起（两份
`api-lifecycle.yaml` 台账——根模块 + nacos 模块——同口径，本表逐条对齐台账；
#354 起两者同 PR 改）。
`nacos/v0.4.1` 已于 2026-12-08 发布且是首个携带本清单的发布版，nacos 的 `since`
已由原预填的 `v0.5.0` 回改为 `v0.4.1`。`nacosimpl` 子包 2027-01（registry#456）
自独立嵌套模块并回 nacos 模块（import 前缀改为
`github.com/oekit/registry/nacos/nacosimpl`，旧模块线冻结在 v0.3.10），其 `since`
预填 v0.5.0（并回后首个携带该子包的 nacos 发布版），发版时按实际携带版本核对。

Stable 承诺覆盖：导出符号的存在性、签名、文档化的可观测语义。不覆盖：未导出
符号、内部实现、日志/错误文案的逐字措辞（除非 godoc 明确将其声明为契约）。

本波无 Deprecated 包，也无已标 `// Deprecated:` 的导出符号；两份清单的
`symbols` 段均为空。

## 分级依据（可复算）

消费方口径：oekit 工作区内除 registry 自身外的全部 git 仓，逐仓扫 HEAD 源码里
`github.com/oekit/registry` 及其子包的 import（生产 import 与 `_test.go` 分列；
`oekit/matrix.go` 的元数据字符串不算 import）；计数单位 = 消费方仓数 + import
文件数。同仓嵌套模块的自用不计外部下游。

- **根包 `.`**：8 个仓——生产 30 个 import 文件 + 测试 66 个（nns 9+26、
  hertz 6+6、etcdx 5+10、kitex 4+7、bootstrap 2+3、nns-endpoint 2+7、httpx
  1+6、middleware 1+1）。最后一次 breaking 是 v0.4.0 SPI 提升至模块根（导入
  路径变更 + 删 Instance.GetWeight，已公告迁移）；v0.5→v0.11 只有修复或
  additive（v0.7.0 常量导出、v0.11.0 CloneInstances）⇒ Stable，承诺自 v0.5.0
  （最后 breaking v0.4.0 的下一发布版）起。
- **instancewatcher**：1 个仓——hertz 1 个生产 import 文件 + 1 个测试文件
  （hertz/nns/health.go 的 re-export 薄壳）。v0.8.0 迁入时类型名与行为不变，
  此后仅 additive（DefaultDiscoverTimeout/WithDiscoverTimeout），v0.8.3 为
  每轮独立预算的修复 ⇒ 有真实生产下游且判据面定型 ⇒ Stable。
- **sdbridge**：5 个仓——生产 11 个 import 文件 + 测试 2 个（hertz 4+1、
  kitex 4、httpx 1、nns 1+1、nns-endpoint 1）。自 v0.4.0（随 SPI 提升至模块
  根，导入路径变更）起只增不改：v0.8.0 注册预算/端点/权重帮助、v0.10.0
  ResolveServiceName/ApplyRegistrar ⇒ Stable，承诺自 v0.5.0（最后 breaking v0.4.0
  的下一发布版）起。
- **configbridge**：外部消费方 0 个仓（唯一消费面是同仓 nacos/nacosimpl，
  模块边界内自用）；v0.8.3/v0.11.2 仍在按审计契约收敛行为 ⇒ Experimental。
- **registrymocks**：生产消费方 0 个仓；测试消费方 3 个仓 31 个测试 import 文件
  （nns 22、kitex 5、hertz 4）——测试辅助件，接口随下游测试场景扩展 ⇒
  Experimental（同 cachetest 口径）。
- **nacos `.`**：6 个仓——生产 4 仓 5 个 import 文件 + 测试 4 仓 9 个
  （bootstrap 1+6、kitex-examples 2、nns 1+1、kitex 1、hertz 0+1、
  nns-endpoint 0+1）。已公告 breaking：v0.3.0/train 删 Listen[T]、v0.4.0
  LoadAndMerge 增 ctx 首参；v0.4.0 后导出面零变化 ⇒ Stable，承诺自 v0.4.1
  （最后 breaking v0.4.0 的下一发布版，2026-12-08 发布且首个携带本清单）起。
- **nacos `nacosimpl`**：2 个仓——生产 3 个 import 文件（kitex-examples 2、nns 1），
  测试 0；nns 的默认实现接线是真实生产下游。原为独立嵌套模块
  `github.com/oekit/registry/nacosimpl`（nacosimpl/v0.1.0 首发、v0.3.10 冻结）：
  旧版本线最后一次 breaking 是 nacosimpl/v0.2.0 删纯转发导出 GetPodIP（0 调用方），
  此后均为修复或 additive ⇒ Stable。2027-01（registry#456）代码原样并回 nacos 模块
  为 `nacosimpl` 子包（import 路径 `github.com/oekit/registry/nacos/nacosimpl`，
  旧模块路径停发），新路径随 nacos 下一发布版首次落地，承诺自该版起
  （since 预填 v0.5.0）。

`since` 记**当前级别承诺**的起点，不追溯未承诺期：优先取包文件最早出现的已发布
tag（`git log --diff-filter=A` + `git tag --contains`）；若此后有已公告的
breaking，取**最后一次 breaking 的下一发布版**——最后一次 breaking 当版仍含破坏
性变更，承诺自其后的第一个发布版起（三份台账同口径）。该版尚未发布时，承诺自
**实际携带本清单的那一版**起生效（台账头部即按此自披露）。复算方法：

```sh
sha=$(git log --diff-filter=A --format=%H -- <包目录> | tail -1)
git tag --contains "$sha" --sort=v:refname | grep -E '^v[0-9]+\.[0-9]+\.[0-9]+$' | head -1
```

⚠️ 嵌套模块走**各自的 tag 线**（`nacos/vX.Y.Z`）——复算时
按对应前缀过滤，拿顶层 `vX.Y.Z` 判会得到错误的首现版本（`nacosimpl/vX.Y.Z` 线
随并回冻结在 v0.3.10，不再用于复算）：

```sh
sha=$(git log --diff-filter=A --format=%H -- nacos | tail -1)
git tag --contains "$sha" --sort=v:refname | grep -E '^nacos/v[0-9]+\.[0-9]+\.[0-9]+$' | head -1
```

## 嵌套模块各自成册

`nacos/` 自带 `go.mod`（module `github.com/oekit/registry/nacos`）与独立 tag 线
（`nacos/vX.Y.Z`），是**独立模块**：根模块清单不登记它的包，它有自己的
`api-lifecycle.yaml`，CI 对两个模块（根 + nacos）各跑一次门禁（判据按各自
`go.mod` 读 module 路径，replacement 只允许指向本模块内的符号）。
`nacosimpl/` 已于 2027-01（registry#456）并回 nacos 作为其子包（目录
`nacos/nacosimpl/`，import 路径 `github.com/oekit/registry/nacos/nacosimpl`，
无独立 go.mod/tag 线），由 nacos 清单的 `pkg: nacosimpl` 登记；旧独立模块
`github.com/oekit/registry/nacosimpl` 冻结在 v0.3.10。

## 维护纪律

- 新增生产包 ⇒ 同步登记对应模块的 `api-lifecycle.yaml` + 在 package doc 加
  标记，否则 CI 的 API Lifecycle job 判红；
- 包定级变更（升/降级）⇒ 同步改清单、包注释标记与本文档；
- 退役导出符号 ⇒ 源码标 `// Deprecated:` 并在清单 `symbols:` 段登记
  since/remove/reason/replacement，到期未删即门禁红。
- **嵌套模块发版与 `since` 核对**：每次嵌套模块发版前确认该版携带对应
  `api-lifecycle.yaml` 且 `since` 与实际发布版本线一致；若先前曾预填未来
  版本号，须在发版时回改为实际携带清单的发布版本（历史留痕：`nacos/v0.4.1`
  已于 2026-12-08 携带清单发布，原预填的 `v0.5.0` 已按本纪律回改为
  `v0.4.1`，见 AGENTS.md「版本与发版」）。
- **台账与本文档同 PR 改**：任一模块台账的 `since` 变更时，本文的汇总表必须
  同 PR 更新（#354 的教训：#352 只改三份台账，汇总表滞后 4 条）。
