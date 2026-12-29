package sdbridge

import (
	"context"
	"errors"
	"testing"

	"github.com/oekit/registry"
)

// stubRegistrar 最小 Registrar 桩（ApplyRegistrar 的 apply 通路验证）。
type stubRegistrar struct{ err error }

func (s *stubRegistrar) Register(_ context.Context, _ registry.Instance) error   { return s.err }
func (s *stubRegistrar) Deregister(_ context.Context, _ registry.Instance) error { return nil }

// TestResolveServiceNameChain 三级兜底链语义钉（registry#291）：显式名 →
// 显式默认 → 惰性 local；均空 fail-closed 空串；nil local 安全。
func TestResolveServiceNameChain(t *testing.T) {
	t.Parallel()

	cases := []struct {
		desc, svc, def string
		local          func() string
		want           string
	}{
		{"显式名优先", "svc", "def", nil, "svc"},
		{"空名走默认", "", "def", func() string { return "def" }, "def"},
		{"默认空走 local", "", "", func() string { return "local.svc" }, "local.svc"},
		{"local 返回空保持 fail-closed", "", "", func() string { return "" }, ""},
		{"nil local 安全", "", "", nil, ""},
	}
	for _, tc := range cases {
		if got := ResolveServiceName(tc.svc, tc.def, tc.local); got != tc.want {
			t.Fatalf("%s: got %q want %q", tc.desc, got, tc.want)
		}
	}
}

// TestApplyRegistrarGate 降级门语义钉：mock 静默放行、非 mock 显式报错
// （degradedMsg 全文保留）、registrar 在场走 apply。
func TestApplyRegistrarGate(t *testing.T) {
	t.Parallel()

	msg := "nns-kitex registry: registrar unavailable (degraded, not mock mode); service would be undiscoverable"

	// mock：静默放行不调 apply。
	applied := false
	if err := ApplyRegistrar(nil, true, msg, func(registry.Registrar) error {
		applied = true
		return nil
	}); err != nil || applied {
		t.Fatalf("mock 应静默放行且不调 apply: err=%v applied=%v", err, applied)
	}

	// 非 mock：显式报错，文案逐字保留。
	err := ApplyRegistrar(nil, false, msg, func(registry.Registrar) error { return nil })
	if err == nil || err.Error() != msg {
		t.Fatalf("非 mock 应报 degradedMsg 全文: %v", err)
	}

	// registrar 在场：apply 透传（含错误）。
	wantErr := errors.New("boom")
	if err := ApplyRegistrar(&stubRegistrar{err: wantErr}, false, msg, func(r registry.Registrar) error {
		return r.Register(t.Context(), registry.Instance{})
	}); err != wantErr {
		t.Fatalf("apply 错误应透传: %v", err)
	}
}

// TestApplyRegistrar_TypedNilDegrades 钉住 #430：typed-nil registrar 与无类型
// nil 同判——mock 静默放行、非 mock 显式降级报错，apply 一次都不调用
// （typed-nil 若被当成「已装配」，降级保护在首次 Register 上裸 panic）。
func TestApplyRegistrar_TypedNilDegrades(t *testing.T) {
	t.Parallel()

	msg := "nns-kitex registry: registrar unavailable (degraded, not mock mode); service would be undiscoverable"
	var reg *typedNilRegistrar

	applied := false
	apply := func(registry.Registrar) error {
		applied = true
		return nil
	}
	if err := ApplyRegistrar(reg, true, msg, apply); err != nil || applied {
		t.Fatalf("typed-nil + mock 应静默放行且不调 apply: err=%v applied=%v", err, applied)
	}

	err := ApplyRegistrar(reg, false, msg, apply)
	if err == nil || err.Error() != msg {
		t.Fatalf("typed-nil + 非 mock 应报 degradedMsg 全文: %v", err)
	}
	if applied {
		t.Fatal("typed-nil registrar 不得被递进 apply")
	}
}
