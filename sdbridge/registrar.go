package sdbridge

import (
	"github.com/oekit/registry"
)

// ResolveServiceName 对空服务名做三级兜底（registry#291，2026-11-30 深挖
// 审计收编）：显式名 → 显式默认名 → 本地服务名。此前 hertz/nns 与
// kitex/nns 各持一份逐字相同的 12 行 resolveServiceName（#336/#93 两套
// 注释互指对账——正是 redisx#162 修掉的「靠注释维持一致」病灶），本函数
// 是两份的收敛点。
//
//   - name：注册信息携带的服务名（hertz Info.ServiceName / kitex
//     registry.Info.ServiceName，实测可能为空串）；
//   - explicitDefault：适配器 WithDefaultServiceName 的显式默认；
//   - local：惰性取「ServiceClient Init 声明的自身服务名」（FullName）。
//     以访问器形态传入而非字符串：本包是 registry SPI 桥，不能 import nns
//     （nns 依赖本仓），nil 安全（GetLocalService() 可能返回 nil）与取值
//     时机留在调用方。非热路径（仅 Register/Deregister），惰性成本可忽略。
//
// 兜底链语义（两适配器行为逐字保持）：均空返回空串——下游 ToInstance 对
// 空名硬报 "registry: service name is empty"，fail-closed 保留。
func ResolveServiceName(name, explicitDefault string, local func() string) string {
	if name != "" {
		return name
	}
	if explicitDefault != "" {
		return explicitDefault
	}
	if local != nil {
		return local()
	}
	return ""
}

// ApplyRegistrar 解析当前生效的 registrar 并执行 apply（registry#291：
// hertz/nns 的 applyRegistrar（#217 收敛版）语义上收为桥单源，kitex/nns
// Register/Deregister 各自内联的两份同款分支随之退役）。
//
// 降级语义（三方逐字保持）：registrar 未装配（nil，含 typed-nil，#430）时——
//   - mock 模式（有意跳过外部注册中心）：静默放行，返回 nil；
//   - 非 mock 降级（启动时注册中心不可达）：显式报错 degradedMsg——静默
//     放行会让服务"正常启动但永不可被发现"且无当次调用信号。
//
// degradedMsg 由调用方传全文（含各自前缀 "nns-hertz registry: ..." /
// "nns-kitex registry: ..."），错误文案逐字兼容。
func ApplyRegistrar(reg registry.Registrar, mockMode bool, degradedMsg string, apply func(registry.Registrar) error) error {
	if isNilInterface(reg) {
		if mockMode {
			return nil // mock 模式：静默跳过
		}
		return &registrarUnavailableError{msg: degradedMsg}
	}
	return apply(reg)
}

// registrarUnavailableError 保留 degradedMsg 全文（含调用方前缀），
// errors.Is 对 registry.ErrRegistrarUnavailable 的可判定性不做假设
// （历史文案本就未绑定哨兵，行为零变化）。
type registrarUnavailableError struct{ msg string }

func (e *registrarUnavailableError) Error() string { return e.msg }
