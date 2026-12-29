package nacos

import (
	"errors"
	"testing"

	"github.com/nacos-group/nacos-sdk-go/v2/clients/config_client"
	"github.com/nacos-group/nacos-sdk-go/v2/clients/naming_client"
)

// TestConstructors_RejectTypedNilClient 钉住 #429：四个构造器的 ErrNilClient
// 守卫必须同时拦住无类型 nil 与 typed-nil——(*naming_client.NamingClient)(nil)
// / (*config_client.ConfigClient)(nil) 这类条件装配产物此前被接口恒等判定
// 放行，构造成功后在首次 SDK 调用上被 recover 收编为「nacos sdk call
// panicked」，对 ErrNilClient 的 errors.Is 判不到。
func TestConstructors_RejectTypedNilClient(t *testing.T) {
	var (
		typedNilNaming *naming_client.NamingClient
		typedNilConfig *config_client.ConfigClient
	)
	cases := []struct {
		name string
		ctor func() error
	}{
		{"NewDiscoverer(untyped nil)", func() error { _, err := NewDiscoverer(nil); return err }},
		{"NewDiscoverer(typed-nil)", func() error { _, err := NewDiscoverer(typedNilNaming); return err }},
		{"NewRegistrar(untyped nil)", func() error { _, err := NewRegistrar(nil); return err }},
		{"NewRegistrar(typed-nil)", func() error { _, err := NewRegistrar(typedNilNaming); return err }},
		{"NewConfigStore(untyped nil)", func() error { _, err := NewConfigStore(nil); return err }},
		{"NewConfigStore(typed-nil)", func() error { _, err := NewConfigStore(typedNilConfig); return err }},
		{"NewSubscriber(untyped nil)", func() error { _, err := NewSubscriber(nil); return err }},
		{"NewSubscriber(typed-nil)", func() error { _, err := NewSubscriber(typedNilNaming); return err }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.ctor()
			if !errors.Is(err, ErrNilClient) {
				t.Fatalf("err = %v, want errors.Is(err, ErrNilClient)", err)
			}
		})
	}
}
