package sdbridge

import "reflect"

// isNilInterface 判定接口值是否为 nil（含 typed-nil，#430）：无类型 nil 直接
// 判等；指针/映射/切片/通道/函数等可 nil 种类用反射 IsNil 判定。
//
// 三个自带「不 panic / 降级」承诺的运行期帮助函数（[RegisterWithBudget] /
// [DeregisterWithBudget] / [ApplyRegistrar]）共用此判据：接口恒等判定只挡
// 无类型 nil，(*nacosimpl.Registrar)(nil) 这类条件装配产物会被当成「已装配」
// 递进调用点，把文档承诺的返回错误 / 降级分支变成运行期裸 panic。
// 注意：[EnsureNotNil] 的文档口径（仅检接口层面 nil，typed-nil 不在检查范围）
// 不受影响，那是有意的构造期 fail-fast 口径。同族口径：authx validator
// isNilValidator、pkg/webhook isNilInterface、concurrency#574。
func isNilInterface(v any) bool {
	if v == nil {
		return true
	}
	switch rv := reflect.ValueOf(v); rv.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return rv.IsNil()
	default:
		return false
	}
}
