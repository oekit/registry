package nacos

import "reflect"

// isNilInterface 判定接口值是否为 nil（含 typed-nil，#429）：无类型 nil 直接
// 判等；指针/映射/切片/通道/函数等可 nil 种类用反射 IsNil 判定。
//
// 四个构造器（[NewDiscoverer] / [NewRegistrar] / [NewConfigStore] /
// [NewSubscriber]）的 ErrNilClient 守卫共用此判据：接口恒等判定只挡无类型
// nil，(*naming_client.NamingClient)(nil) 这类 typed-nil（条件装配的常见
// 产物）会构造成功，把承诺的构造期 ErrNilClient 推迟到首次 SDK 调用（被
// recover 收编为「nacos sdk call panicked」，对 ErrNilClient 的 errors.Is
// 判不到）。同族口径：authx validator isNilValidator、pkg/webhook
// isNilInterface、concurrency#574。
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
