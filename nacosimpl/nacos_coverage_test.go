package nacos

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nacos-group/nacos-sdk-go/v2/clients/config_client"
	"github.com/nacos-group/nacos-sdk-go/v2/clients/naming_client"
	"github.com/nacos-group/nacos-sdk-go/v2/model"
	"github.com/nacos-group/nacos-sdk-go/v2/vo"
	"github.com/oekit/registry"
)

// stubNamingClient is a minimal mock of [naming_client.INamingClient].
// We embed the interface so we only have to override the methods we
// exercise in tests; the embedded field stays nil and we never call
// the un-overridden methods.
type stubNamingClient struct {
	naming_client.INamingClient

	regInstanceFunc        func(vo.RegisterInstanceParam) (bool, error)
	deregInstanceFunc      func(vo.DeregisterInstanceParam) (bool, error)
	getServiceFunc         func(vo.GetServiceParam) (model.Service, error)
	selectInstancesFunc    func(vo.SelectInstancesParam) ([]model.Instance, error)
	selectAllInstancesFunc func(vo.SelectAllInstancesParam) ([]model.Instance, error)
	subscribeFunc          func(*vo.SubscribeParam) error
	unsubscribeFunc        func(*vo.SubscribeParam) error
}

func (s *stubNamingClient) RegisterInstance(p vo.RegisterInstanceParam) (bool, error) {
	if s.regInstanceFunc != nil {
		return s.regInstanceFunc(p)
	}
	return true, nil
}

func (s *stubNamingClient) DeregisterInstance(p vo.DeregisterInstanceParam) (bool, error) {
	if s.deregInstanceFunc != nil {
		return s.deregInstanceFunc(p)
	}
	return true, nil
}

func (s *stubNamingClient) GetService(p vo.GetServiceParam) (model.Service, error) {
	if s.getServiceFunc != nil {
		return s.getServiceFunc(p)
	}
	return model.Service{Name: p.ServiceName, GroupName: p.GroupName}, nil
}

func (s *stubNamingClient) SelectInstances(p vo.SelectInstancesParam) ([]model.Instance, error) {
	if s.selectInstancesFunc != nil {
		return s.selectInstancesFunc(p)
	}
	return nil, nil
}

func (s *stubNamingClient) SelectAllInstances(p vo.SelectAllInstancesParam) ([]model.Instance, error) {
	if s.selectAllInstancesFunc != nil {
		return s.selectAllInstancesFunc(p)
	}
	return nil, nil
}

func (s *stubNamingClient) Subscribe(p *vo.SubscribeParam) error {
	if s.subscribeFunc != nil {
		return s.subscribeFunc(p)
	}
	return nil
}

func (s *stubNamingClient) Unsubscribe(p *vo.SubscribeParam) error {
	if s.unsubscribeFunc != nil {
		return s.unsubscribeFunc(p)
	}
	return nil
}

// stubConfigClient is a minimal mock of [config_client.IConfigClient].
type stubConfigClient struct {
	config_client.IConfigClient

	getConfigFunc          func(vo.ConfigParam) (string, error)
	publishConfigFunc      func(vo.ConfigParam) (bool, error)
	listenConfigFunc       func(vo.ConfigParam) error
	cancelListenConfigFunc func(vo.ConfigParam) error
}

func (s *stubConfigClient) GetConfig(p vo.ConfigParam) (string, error) {
	if s.getConfigFunc != nil {
		return s.getConfigFunc(p)
	}
	return "", nil
}

func (s *stubConfigClient) PublishConfig(p vo.ConfigParam) (bool, error) {
	if s.publishConfigFunc != nil {
		return s.publishConfigFunc(p)
	}
	return true, nil
}

func (s *stubConfigClient) ListenConfig(p vo.ConfigParam) error {
	if s.listenConfigFunc != nil {
		return s.listenConfigFunc(p)
	}
	return nil
}

func (s *stubConfigClient) CancelListenConfig(p vo.ConfigParam) error {
	if s.cancelListenConfigFunc != nil {
		return s.cancelListenConfigFunc(p)
	}
	return nil
}

// --- Registrar tests ---

// TestRegistrar_NewWithOptions verifies WithRegistrarGroup and
// WithRegistrarCluster options are applied.
func TestRegistrar_NewWithOptions(t *testing.T) {
	stub := &stubNamingClient{}
	r, err := NewRegistrar(stub,
		WithRegistrarGroup("CUSTOM_GROUP"),
		WithRegistrarCluster("CUSTOM_CLUSTER"),
	)
	if err != nil {
		t.Fatalf("NewRegistrar: %v", err)
	}
	if r.group != "CUSTOM_GROUP" {
		t.Errorf("expected group=CUSTOM_GROUP, got %q", r.group)
	}
	if r.cluster != "CUSTOM_CLUSTER" {
		t.Errorf("expected cluster=CUSTOM_CLUSTER, got %q", r.cluster)
	}
}

// TestRegistrar_NewDefaultGroup covers the default "DEFAULT_GROUP"
// when WithRegistrarGroup is not used.
func TestRegistrar_NewDefaultGroup(t *testing.T) {
	r, err := NewRegistrar(&stubNamingClient{})
	if err != nil {
		t.Fatalf("NewRegistrar: %v", err)
	}
	if r.group != "DEFAULT_GROUP" {
		t.Errorf("expected default group=DEFAULT_GROUP, got %q", r.group)
	}
}

// TestRegistrar_Register_HappyPath verifies the Register call goes
// through to the Nacos client and returns nil on success.
func TestRegistrar_Register_HappyPath(t *testing.T) {
	stub := &stubNamingClient{
		regInstanceFunc: func(p vo.RegisterInstanceParam) (bool, error) {
			if p.ServiceName != "svc-x" {
				t.Errorf("expected ServiceName=svc-x, got %q", p.ServiceName)
			}
			return true, nil
		},
	}
	r, _ := NewRegistrar(stub, WithRegistrarGroup("G"), WithRegistrarCluster("C"))
	err := r.Register(context.Background(), registry.Instance{
		Service: "svc-x", IP: "10.0.0.1", Port: 8080,
	})
	if err != nil {
		t.Errorf("Register: %v", err)
	}
}

// TestRegistrar_Register_DefaultWeight covers the inst.Weight<=0 → 10
// fallback.
func TestRegistrar_Register_DefaultWeight(t *testing.T) {
	stub := &stubNamingClient{
		regInstanceFunc: func(p vo.RegisterInstanceParam) (bool, error) {
			if p.Weight != 10 {
				t.Errorf("expected default Weight=10, got %v", p.Weight)
			}
			return true, nil
		},
	}
	r, _ := NewRegistrar(stub)
	err := r.Register(context.Background(), registry.Instance{Service: "s", IP: "1.1.1.1", Port: 1})
	if err != nil {
		t.Errorf("Register: %v", err)
	}
}

// TestRegistrar_Register_CustomWeight covers the non-default Weight
// passthrough.
func TestRegistrar_Register_CustomWeight(t *testing.T) {
	stub := &stubNamingClient{
		regInstanceFunc: func(p vo.RegisterInstanceParam) (bool, error) {
			if p.Weight != 50 {
				t.Errorf("expected Weight=50, got %v", p.Weight)
			}
			return true, nil
		},
	}
	r, _ := NewRegistrar(stub)
	err := r.Register(context.Background(), registry.Instance{Service: "s", IP: "1.1.1.1", Port: 1, Weight: 50})
	if err != nil {
		t.Errorf("Register: %v", err)
	}
}

// TestRegistrar_Register_SDKError covers the error path.
func TestRegistrar_Register_SDKError(t *testing.T) {
	stub := &stubNamingClient{
		regInstanceFunc: func(_ vo.RegisterInstanceParam) (bool, error) {
			return false, errors.New("nacos connection refused")
		},
	}
	r, _ := NewRegistrar(stub)
	err := r.Register(context.Background(), registry.Instance{Service: "s", IP: "1.1.1.1", Port: 1})
	if err == nil {
		t.Fatal("expected error from SDK, got nil")
	}
	if !contains(err.Error(), "register") {
		t.Errorf("expected error to mention 'register', got: %v", err)
	}
}

// TestRegistrar_Register_ReturnedFalse covers the (false, nil) case.
func TestRegistrar_Register_ReturnedFalse(t *testing.T) {
	stub := &stubNamingClient{
		regInstanceFunc: func(_ vo.RegisterInstanceParam) (bool, error) {
			return false, nil
		},
	}
	r, _ := NewRegistrar(stub)
	err := r.Register(context.Background(), registry.Instance{Service: "s", IP: "1.1.1.1", Port: 1})
	if err == nil {
		t.Fatal("expected error when SDK returns false, got nil")
	}
}

// TestRegistrar_Register_InvalidPort covers the #215 local port guard:
// callers using Registrar directly bypass ParseAddr/buildInstance, so a
// negative port must fail fast with ErrInvalidPort instead of silently
// overflowing uint64(inst.Port) into 18446744073709551615 inside the SDK
// param. The SDK call must not be attempted at all.
func TestRegistrar_Register_InvalidPort(t *testing.T) {
	called := false
	stub := &stubNamingClient{
		regInstanceFunc: func(_ vo.RegisterInstanceParam) (bool, error) {
			called = true
			return true, nil
		},
	}
	r, _ := NewRegistrar(stub)

	for _, port := range []int{-1, 0, 65536} {
		err := r.Register(context.Background(), registry.Instance{Service: "s", IP: "1.1.1.1", Port: port})
		if err == nil {
			t.Fatalf("expected error for port %d, got nil", port)
		}
		if !errors.Is(err, ErrInvalidPort) {
			t.Errorf("expected errors.Is(err, ErrInvalidPort) for port %d, got: %v", port, err)
		}
		if called {
			t.Errorf("SDK RegisterInstance must not be called for invalid port %d", port)
			called = false
		}
	}
}

// TestRegistrar_Register_PortBoundaries pins the valid range [1, 65535]:
// both ends must pass through to the SDK untouched.
func TestRegistrar_Register_PortBoundaries(t *testing.T) {
	var ports []uint64
	stub := &stubNamingClient{
		regInstanceFunc: func(p vo.RegisterInstanceParam) (bool, error) {
			ports = append(ports, p.Port)
			return true, nil
		},
	}
	r, _ := NewRegistrar(stub)
	for _, port := range []int{1, 65535} {
		if err := r.Register(context.Background(), registry.Instance{Service: "s", IP: "1.1.1.1", Port: port}); err != nil {
			t.Errorf("Register port %d: %v", port, err)
		}
	}
	if len(ports) != 2 || ports[0] != 1 || ports[1] != 65535 {
		t.Errorf("expected SDK ports [1 65535], got %v", ports)
	}
}

// TestRegistrar_Deregister_HappyPath covers the Deregister happy path.
func TestRegistrar_Deregister_HappyPath(t *testing.T) {
	called := false
	stub := &stubNamingClient{
		deregInstanceFunc: func(p vo.DeregisterInstanceParam) (bool, error) {
			called = true
			if p.ServiceName != "svc-y" {
				t.Errorf("expected ServiceName=svc-y, got %q", p.ServiceName)
			}
			return true, nil
		},
	}
	r, _ := NewRegistrar(stub, WithRegistrarGroup("G"), WithRegistrarCluster("C"))
	if err := r.Deregister(context.Background(), registry.Instance{Service: "svc-y", IP: "1.1.1.1", Port: 1}); err != nil {
		t.Errorf("Deregister: %v", err)
	}
	if !called {
		t.Error("expected SDK DeregisterInstance to be called")
	}
}

// TestRegistrar_Deregister_SDKError covers the error path.
func TestRegistrar_Deregister_SDKError(t *testing.T) {
	stub := &stubNamingClient{
		deregInstanceFunc: func(_ vo.DeregisterInstanceParam) (bool, error) {
			return false, errors.New("nacos unavailable")
		},
	}
	r, _ := NewRegistrar(stub)
	err := r.Deregister(context.Background(), registry.Instance{Service: "s", IP: "1.1.1.1", Port: 1})
	if err == nil {
		t.Fatal("expected error from SDK, got nil")
	}
	if !contains(err.Error(), "deregister") {
		t.Errorf("expected error to mention 'deregister', got: %v", err)
	}
}

// TestRegistrar_Deregister_InvalidPort 是 #251 的回归钉：Deregister 此前
// 直接 uint64(inst.Port)（负端口静默溢出成 18446744073709551615），把
// 对不上真实实例的反注册请求发给 Nacos——失败后残留幽灵实例。现在与
// Register 共用 validateInstance：非法端口入口即返回 ErrInvalidPort，
// SDK 调用不得发起。
func TestRegistrar_Deregister_InvalidPort(t *testing.T) {
	called := false
	stub := &stubNamingClient{
		deregInstanceFunc: func(_ vo.DeregisterInstanceParam) (bool, error) {
			called = true
			return true, nil
		},
	}
	r, _ := NewRegistrar(stub)

	for _, port := range []int{-1, 0, 65536} {
		err := r.Deregister(context.Background(), registry.Instance{Service: "s", IP: "1.1.1.1", Port: port})
		if err == nil {
			t.Fatalf("expected error for port %d, got nil", port)
		}
		if !errors.Is(err, ErrInvalidPort) {
			t.Errorf("expected errors.Is(err, ErrInvalidPort) for port %d, got: %v", port, err)
		}
		if !contains(err.Error(), "deregister") {
			t.Errorf("expected error to mention 'deregister' for port %d, got: %v", port, err)
		}
		if called {
			t.Errorf("SDK DeregisterInstance must not be called for invalid port %d", port)
			called = false
		}
	}
}

// --- Discoverer tests ---

// TestDiscoverer_NewWithOptions verifies WithDiscovererGroup/Cluster.
func TestDiscoverer_NewWithOptions(t *testing.T) {
	d, err := NewDiscoverer(&stubNamingClient{},
		WithDiscovererGroup("DG"),
		WithDiscovererClusters("DC1", "DC2"),
	)
	if err != nil {
		t.Fatalf("NewDiscoverer: %v", err)
	}
	if d.group != "DG" {
		t.Errorf("expected group=DG, got %q", d.group)
	}
	if len(d.clusters) != 2 || d.clusters[0] != "DC1" || d.clusters[1] != "DC2" {
		t.Errorf("expected clusters=[DC1, DC2], got %v", d.clusters)
	}
}

// TestDiscoverer_Discover_HappyPath verifies Discover reads from
// the SDK and converts to ekit instances. (Uses SelectInstances, not
// GetService — see discoverer.go.)
func TestDiscoverer_Discover_HappyPath(t *testing.T) {
	stub := &stubNamingClient{
		selectInstancesFunc: func(p vo.SelectInstancesParam) ([]model.Instance, error) {
			if p.ServiceName != "svc-z" {
				t.Errorf("expected ServiceName=svc-z, got %q", p.ServiceName)
			}
			return []model.Instance{
				{Ip: "10.0.0.1", Port: 8080, Weight: 10},
				{Ip: "10.0.0.2", Port: 8081, Weight: 20},
			}, nil
		},
	}
	d, _ := NewDiscoverer(stub)
	got, err := d.Discover(context.Background(), "svc-z")
	if err != nil {
		t.Fatalf("Discover: %v", err)
	}
	if len(got) != 2 {
		t.Errorf("expected 2 instances, got %d", len(got))
	}
	if got[0].IP != "10.0.0.1" || got[1].IP != "10.0.0.2" {
		t.Errorf("unexpected IPs: %v", got)
	}
}

// TestClusterRoundTrip 是 #94 的 round-trip 钉：Register 写入的集群名，
// Discover/DiscoverAll 读回时必须原样带回（stub 充当 Nacos 服务端——
// RegisterInstance 捕获 ClusterName，SelectInstances/SelectAllInstances
// 按捕获值返回 model.Instance，模拟服务端持久化并回读）。
// 此前 toInstance 丢掉 ClusterName，写读两侧不对称，按集群发现
// （WithDiscovererClusters）的结果无法归属集群。
func TestClusterRoundTrip(t *testing.T) {
	// 服务端视角：Register 写入的 ClusterName 被持久化，实例查询按其返回。
	var persistedClusterName string
	stub := &stubNamingClient{
		regInstanceFunc: func(p vo.RegisterInstanceParam) (bool, error) {
			persistedClusterName = p.ClusterName
			return true, nil
		},
		selectInstancesFunc: func(_ vo.SelectInstancesParam) ([]model.Instance, error) {
			return []model.Instance{
				{Ip: "10.0.0.1", Port: 8080, Weight: 10, ClusterName: persistedClusterName},
			}, nil
		},
		selectAllInstancesFunc: func(_ vo.SelectAllInstancesParam) ([]model.Instance, error) {
			return []model.Instance{
				{Ip: "10.0.0.1", Port: 8080, Weight: 10, ClusterName: persistedClusterName},
			}, nil
		},
	}

	r, err := NewRegistrar(stub, WithRegistrarCluster("gray"))
	if err != nil {
		t.Fatalf("NewRegistrar: %v", err)
	}
	inst := registry.Instance{Service: "svc-rt", IP: "10.0.0.1", Port: 8080}
	if regErr := r.Register(context.Background(), inst); regErr != nil {
		t.Fatalf("Register: %v", regErr)
	}
	if persistedClusterName != "gray" {
		t.Fatalf("Register did not persist ClusterName: got %q, want gray", persistedClusterName)
	}

	d, err := NewDiscoverer(stub)
	if err != nil {
		t.Fatalf("NewDiscoverer: %v", err)
	}
	got, err := d.Discover(context.Background(), "svc-rt")
	if err != nil {
		t.Fatalf("Discover: %v", err)
	}
	if len(got) != 1 || got[0].Cluster != "gray" {
		t.Fatalf("Discover round-trip lost Cluster: got %+v, want Cluster=gray", got)
	}

	all, err := d.DiscoverAll(context.Background(), "svc-rt")
	if err != nil {
		t.Fatalf("DiscoverAll: %v", err)
	}
	if len(all) != 1 || all[0].Cluster != "gray" {
		t.Fatalf("DiscoverAll round-trip lost Cluster: got %+v, want Cluster=gray", all)
	}

	// inst.Cluster 非空覆盖 Registrar 默认值的写侧行为也一并钉住。
	persistedClusterName = ""
	if regErr := r.Register(context.Background(), registry.Instance{Service: "svc-rt", IP: "10.0.0.2", Port: 8081, Cluster: "unit-b"}); regErr != nil {
		t.Fatalf("Register with inst.Cluster: %v", regErr)
	}
	if persistedClusterName != "unit-b" {
		t.Errorf("inst.Cluster override not written: got %q, want unit-b", persistedClusterName)
	}
}

// TestDiscoverer_Discover_Error covers the error path.
func TestDiscoverer_Discover_Error(t *testing.T) {
	stub := &stubNamingClient{
		selectInstancesFunc: func(_ vo.SelectInstancesParam) ([]model.Instance, error) {
			return nil, errors.New("network error")
		},
	}
	d, _ := NewDiscoverer(stub)
	_, err := d.Discover(context.Background(), "svc-z")
	if err == nil {
		t.Fatal("expected error, got nil")
	}
}

// TestDiscoverer_DiscoverAll covers the DiscoverAll path.
func TestDiscoverer_DiscoverAll(t *testing.T) {
	stub := &stubNamingClient{
		selectAllInstancesFunc: func(_ vo.SelectAllInstancesParam) ([]model.Instance, error) {
			return []model.Instance{
				{Ip: "10.0.0.5", Port: 9000, Weight: 10},
			}, nil
		},
	}
	d, _ := NewDiscoverer(stub)
	got, err := d.DiscoverAll(context.Background(), "svc-all")
	if err != nil {
		t.Fatalf("DiscoverAll: %v", err)
	}
	if len(got) != 1 {
		t.Errorf("expected 1 instance, got %d", len(got))
	}
}

// TestDiscoverer_DiscoverAll_Error covers the DiscoverAll error path.
func TestDiscoverer_DiscoverAll_Error(t *testing.T) {
	stub := &stubNamingClient{
		selectAllInstancesFunc: func(_ vo.SelectAllInstancesParam) ([]model.Instance, error) {
			return nil, errors.New("select failed")
		},
	}
	d, _ := NewDiscoverer(stub)
	_, err := d.DiscoverAll(context.Background(), "svc-all")
	if err == nil {
		t.Fatal("expected error, got nil")
	}
}

// --- Subscriber tests ---

// TestSubscriber_NewWithOptions verifies WithSubscriberGroup.
func TestSubscriber_NewWithOptions(t *testing.T) {
	s, err := NewSubscriber(&stubNamingClient{}, WithSubscriberGroup("SG"))
	if err != nil {
		t.Fatalf("NewSubscriber: %v", err)
	}
	if s.group != "SG" {
		t.Errorf("expected group=SG, got %q", s.group)
	}
}

// TestSubscriber_Subscribe verifies Subscribe calls SDK.Subscribe.
func TestSubscriber_Subscribe(t *testing.T) {
	subscribeCalled := false
	stub := &stubNamingClient{
		subscribeFunc: func(p *vo.SubscribeParam) error {
			subscribeCalled = true
			if p.ServiceName != "svc-sub" {
				t.Errorf("expected ServiceName=svc-sub, got %q", p.ServiceName)
			}
			return nil
		},
	}
	s, _ := NewSubscriber(stub)
	err := s.Subscribe(context.Background(), "svc-sub", func(_ []registry.Instance) {})
	if err != nil {
		t.Errorf("Subscribe: %v", err)
	}
	if !subscribeCalled {
		t.Error("expected SDK Subscribe to be called")
	}
}

// TestSubscriber_Subscribe_Error covers the error path.
func TestSubscriber_Subscribe_Error(t *testing.T) {
	stub := &stubNamingClient{
		subscribeFunc: func(_ *vo.SubscribeParam) error {
			return errors.New("subscribe failed")
		},
	}
	s, _ := NewSubscriber(stub)
	err := s.Subscribe(context.Background(), "svc-sub", func(_ []registry.Instance) {})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
}

// TestSubscriber_Unsubscribe verifies Unsubscribe calls SDK.Unsubscribe.
func TestSubscriber_Unsubscribe(t *testing.T) {
	unsubscribeCalled := false
	stub := &stubNamingClient{
		unsubscribeFunc: func(_ *vo.SubscribeParam) error {
			unsubscribeCalled = true
			return nil
		},
	}
	s, _ := NewSubscriber(stub)
	if err := s.Unsubscribe(context.Background(), "svc-sub"); err != nil {
		t.Errorf("Unsubscribe: %v", err)
	}
	if !unsubscribeCalled {
		t.Error("expected SDK Unsubscribe to be called")
	}
}

// TestSubscriber_Unsubscribe_Error covers the error path.
func TestSubscriber_Unsubscribe_Error(t *testing.T) {
	stub := &stubNamingClient{
		unsubscribeFunc: func(_ *vo.SubscribeParam) error {
			return errors.New("unsubscribe failed")
		},
	}
	s, _ := NewSubscriber(stub)
	if err := s.Unsubscribe(context.Background(), "svc-sub"); err == nil {
		t.Fatal("expected error, got nil")
	}
}

// --- ConfigStore tests ---

// TestConfigStore_GetConfig_HappyPath covers the GetConfig happy path.
func TestConfigStore_GetConfig_HappyPath(t *testing.T) {
	stub := &stubConfigClient{
		getConfigFunc: func(p vo.ConfigParam) (string, error) {
			if p.DataId != "key" {
				t.Errorf("expected DataId=key, got %q", p.DataId)
			}
			return "value", nil
		},
	}
	cs, _ := NewConfigStore(stub)
	got, err := cs.GetConfig(context.Background(), "key", "G")
	if err != nil {
		t.Errorf("GetConfig: %v", err)
	}
	if got != "value" {
		t.Errorf("expected 'value', got %q", got)
	}
}

// TestConfigStore_GetConfig_Error covers the error path.
func TestConfigStore_GetConfig_Error(t *testing.T) {
	stub := &stubConfigClient{
		getConfigFunc: func(_ vo.ConfigParam) (string, error) {
			return "", errors.New("get config failed")
		},
	}
	cs, _ := NewConfigStore(stub)
	if _, err := cs.GetConfig(context.Background(), "key", "G"); err == nil {
		t.Fatal("expected error, got nil")
	}
}

// TestConfigStore_ListenConfig covers the ListenConfig path.
func TestConfigStore_ListenConfig(t *testing.T) {
	called := false
	stub := &stubConfigClient{
		listenConfigFunc: func(_ vo.ConfigParam) error {
			called = true
			return nil
		},
	}
	cs, _ := NewConfigStore(stub)
	if err := cs.ListenConfig(context.Background(), "k", "G", func(_ string) {}); err != nil {
		t.Errorf("ListenConfig: %v", err)
	}
	if !called {
		t.Error("expected SDK ListenConfig to be called")
	}
}

// TestConfigStore_StopListenConfig covers the StopListenConfig path
// (registry#177：按句柄栈摘除本封装订阅，最后一个订阅者离开才委托
// SDK CancelListenConfig；无订阅时幂等 no-op 不触底层)。
func TestConfigStore_StopListenConfig(t *testing.T) {
	called := false
	stub := &stubConfigClient{
		listenConfigFunc: func(_ vo.ConfigParam) error { return nil },
		cancelListenConfigFunc: func(_ vo.ConfigParam) error {
			called = true
			return nil
		},
	}
	cs, _ := NewConfigStore(stub)
	if err := cs.StopListenConfig(context.Background(), "k", "G"); err != nil {
		t.Errorf("StopListenConfig (no subscription, no-op): %v", err)
	}
	if called {
		t.Error("无订阅时 Stop 应幂等 no-op，不得触底层 Cancel（互杀源头）")
	}
	if err := cs.ListenConfig(context.Background(), "k", "G", func(string) {}); err != nil {
		t.Fatalf("ListenConfig: %v", err)
	}
	if err := cs.StopListenConfig(context.Background(), "k", "G"); err != nil {
		t.Errorf("StopListenConfig: %v", err)
	}
	if !called {
		t.Error("唯一订阅者离开应委托 SDK CancelListenConfig")
	}
}

// TestConfigStore_StopListenConfig_ErrorPathRetainsHandle 是第七轮审计
// Lane-4#1 的回归钉：StopListenConfig 先弹 LIFO 栈顶句柄再走
// invokeWithCtxErr——摘除失败（SDK Cancel 报错 / ctx 竞速胜出）时句柄必须
// 压回栈顶。此前出错直接 return：句柄已从栈里消失而订阅仍活着（桥侧
// Cancel 失败会回滚订阅表项），唯一持有者已忘掉它 ⇒ 无主活订阅永不摘除。
// 回栈后重试 StopListenConfig 必须能摘掉**同一**订阅：重试会再次弹栈并
// 触发 SDK Cancel（若句柄丢失，重试走「无订阅幂等 no-op」路径，SDK 侧
// 永远不会再被调用——本用例的调用序断言正是这条分界线）。
func TestConfigStore_StopListenConfig_ErrorPathRetainsHandle(t *testing.T) {
	var mu sync.Mutex
	var cancelSeq []vo.ConfigParam // fake client 记 Unsubscribe（SDK CancelListenConfig）调用序
	failCancel := true
	stub := &stubConfigClient{
		listenConfigFunc: func(_ vo.ConfigParam) error { return nil },
		cancelListenConfigFunc: func(p vo.ConfigParam) error {
			mu.Lock()
			cancelSeq = append(cancelSeq, p)
			mu.Unlock()
			if failCancel {
				return errors.New("nacos unavailable")
			}
			return nil
		},
	}
	cs, _ := NewConfigStore(stub)
	ctx := context.Background()
	if err := cs.ListenConfig(ctx, "k", "G", func(string) {}); err != nil {
		t.Fatalf("ListenConfig: %v", err)
	}

	// 第一次 Stop：SDK Cancel 失败 ⇒ 必须上抛错误，且句柄回栈（订阅仍活）。
	if err := cs.StopListenConfig(ctx, "k", "G"); err == nil {
		t.Fatal("SDK Cancel 失败时 StopListenConfig 必须上抛错误")
	}

	// 重试 Stop：必须摘掉同一订阅——再次弹出同一句柄并第二次调 SDK Cancel
	// （修复前句柄已丢，重试是幂等 no-op、SDK Cancel 不会再被调用）。
	failCancel = false
	if err := cs.StopListenConfig(ctx, "k", "G"); err != nil {
		t.Fatalf("错误路径回栈后重试 StopListenConfig 必须成功: %v", err)
	}

	// 第三次 Stop：订阅已摘空 ⇒ 幂等 no-op，不再触 SDK。
	if err := cs.StopListenConfig(ctx, "k", "G"); err != nil {
		t.Fatalf("摘空后 StopListenConfig 应幂等 no-op: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(cancelSeq) != 2 {
		t.Fatalf("SDK CancelListenConfig 调用次数 = %d, want 2（首次失败 + 重试成功；无多余 no-op 触达）", len(cancelSeq))
	}
	for i, p := range cancelSeq {
		if p.DataId != "k" || p.Group != "G" {
			t.Errorf("cancelSeq[%d] = %s/%s, want k/G（重试摘的是同一订阅）", i, p.Group, p.DataId)
		}
	}
}

// contains is a small strings.Contains shim.
func contains(s, sub string) bool {
	return len(s) >= len(sub) && (s == sub || (len(s) > 0 && len(sub) > 0 && indexOfSub(s, sub) >= 0))
}

// --- ctx 感知测试（#65）---
//
// SDK API 不接收 context，invokeWithCtx 以 goroutine+select 竞速兜底：
// ctx 已取消 → 快速失败且不触碰 SDK；SDK 阻塞中 ctx 取消 → 立即返回
// context.Canceled（关停期反注册的超时预算生效）。同步一律用 channel，
// 不 sleep。

// TestRegistrar_Register_PreCanceledCtx 预取消的 ctx 必须快速失败，
// 且不发起 SDK 调用（此前 ctx 被完全忽略，注册照常进行）。
func TestRegistrar_Register_PreCanceledCtx(t *testing.T) {
	called := make(chan vo.RegisterInstanceParam, 1)
	stub := &stubNamingClient{
		regInstanceFunc: func(p vo.RegisterInstanceParam) (bool, error) {
			called <- p
			return true, nil
		},
	}
	r, _ := NewRegistrar(stub)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := r.Register(ctx, registry.Instance{Service: "s", IP: "1.1.1.1", Port: 1})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Register with pre-canceled ctx: err = %v, want context.Canceled", err)
	}
	select {
	case p := <-called:
		t.Fatalf("SDK RegisterInstance must not be called, got call for %q", p.ServiceName)
	default:
	}
}

// TestRegistrar_Deregister_PreCanceledCtx 同上，覆盖 Deregister——
// 关停期 ctx 可能已先一步取消，此时必须立即返回而不是再撞一次 SDK。
func TestRegistrar_Deregister_PreCanceledCtx(t *testing.T) {
	called := make(chan vo.DeregisterInstanceParam, 1)
	stub := &stubNamingClient{
		deregInstanceFunc: func(p vo.DeregisterInstanceParam) (bool, error) {
			called <- p
			return true, nil
		},
	}
	r, _ := NewRegistrar(stub)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := r.Deregister(ctx, registry.Instance{Service: "s", IP: "1.1.1.1", Port: 1})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Deregister with pre-canceled ctx: err = %v, want context.Canceled", err)
	}
	select {
	case p := <-called:
		t.Fatalf("SDK DeregisterInstance must not be called, got call for %q", p.ServiceName)
	default:
	}
}

// TestRegistrar_Deregister_CancelDuringSDKCall 是 #65 的核心场景：
// 关停期 Nacos 不可达、SDK 内部阻塞重试时，closer 的超时预算必须生效——
// ctx 取消后 Deregister 立即返回 context.Canceled，而不是等 SDK 跑完。
func TestRegistrar_Deregister_CancelDuringSDKCall(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	stub := &stubNamingClient{
		deregInstanceFunc: func(_ vo.DeregisterInstanceParam) (bool, error) {
			close(entered)
			<-release // 模拟 SDK 内部阻塞（不可达重试）
			return true, nil
		},
	}
	r, _ := NewRegistrar(stub)
	ctx, cancel := context.WithCancel(context.Background())

	errCh := make(chan error, 1)
	go func() {
		errCh <- r.Deregister(ctx, registry.Instance{Service: "s", IP: "1.1.1.1", Port: 1})
	}()
	<-entered // SDK 调用已开始（channel 同步）
	cancel()

	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Deregister after cancel: err = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Deregister blocked on SDK call after ctx cancel — shutdown budget not enforced")
	}

	// 放行后台 SDK 调用（无法中断，只会在后台完成），goroutine 不泄漏。
	close(release)
}

// TestRegistrar_Register_CancelDuringSDKCall 同型覆盖 Register。
func TestRegistrar_Register_CancelDuringSDKCall(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	stub := &stubNamingClient{
		regInstanceFunc: func(_ vo.RegisterInstanceParam) (bool, error) {
			close(entered)
			<-release
			return true, nil
		},
	}
	r, _ := NewRegistrar(stub)
	ctx, cancel := context.WithCancel(context.Background())

	errCh := make(chan error, 1)
	go func() {
		errCh <- r.Register(ctx, registry.Instance{Service: "s", IP: "1.1.1.1", Port: 1})
	}()
	<-entered
	cancel()

	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Register after cancel: err = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Register blocked on SDK call after ctx cancel")
	}
	close(release)
}

// TestRegistrar_TimeoutCtxStillSucceeds 带超时预算但正常完成的调用不受影响
// （预算充足时返回 SDK 的真实结果）。
func TestRegistrar_TimeoutCtxStillSucceeds(t *testing.T) {
	stub := &stubNamingClient{
		regInstanceFunc: func(_ vo.RegisterInstanceParam) (bool, error) {
			return true, nil
		},
	}
	r, _ := NewRegistrar(stub)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := r.Register(ctx, registry.Instance{Service: "s", IP: "1.1.1.1", Port: 1}); err != nil {
		t.Errorf("Register with ample timeout: %v", err)
	}
}

// TestDiscoverer_Discover_PreCanceledCtx 发现路径的预取消快速失败。
func TestDiscoverer_Discover_PreCanceledCtx(t *testing.T) {
	called := make(chan vo.SelectInstancesParam, 1)
	stub := &stubNamingClient{
		selectInstancesFunc: func(p vo.SelectInstancesParam) ([]model.Instance, error) {
			called <- p
			return nil, nil
		},
	}
	d, _ := NewDiscoverer(stub)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := d.Discover(ctx, "svc-z")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Discover with pre-canceled ctx: err = %v, want context.Canceled", err)
	}
	select {
	case p := <-called:
		t.Fatalf("SDK SelectInstances must not be called, got call for %q", p.ServiceName)
	default:
	}

	// DiscoverAll 同型
	calledAll := make(chan vo.SelectAllInstancesParam, 1)
	stubAll := &stubNamingClient{
		selectAllInstancesFunc: func(p vo.SelectAllInstancesParam) ([]model.Instance, error) {
			calledAll <- p
			return nil, nil
		},
	}
	dAll, _ := NewDiscoverer(stubAll)
	if _, err := dAll.DiscoverAll(ctx, "svc-z"); !errors.Is(err, context.Canceled) {
		t.Fatalf("DiscoverAll with pre-canceled ctx: err = %v, want context.Canceled", err)
	}
	select {
	case p := <-calledAll:
		t.Fatalf("SDK SelectAllInstances must not be called, got call for %q", p.ServiceName)
	default:
	}
}

// TestDiscoverer_Discover_CancelDuringSDKCall 发现路径：SDK 阻塞中取消
// 必须立即返回。
func TestDiscoverer_Discover_CancelDuringSDKCall(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	stub := &stubNamingClient{
		selectInstancesFunc: func(_ vo.SelectInstancesParam) ([]model.Instance, error) {
			close(entered)
			<-release
			return nil, nil
		},
	}
	d, _ := NewDiscoverer(stub)
	ctx, cancel := context.WithCancel(context.Background())

	errCh := make(chan error, 1)
	go func() {
		_, err := d.Discover(ctx, "svc-z")
		errCh <- err
	}()
	<-entered
	cancel()

	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Discover after cancel: err = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Discover blocked on SDK call after ctx cancel")
	}
	close(release)
}

// TestInvokeWithCtx_PanicBecomesError SDK panic 必须转为 error 返回
// （不打死进程、不让 select 悬挂）。
func TestInvokeWithCtx_PanicBecomesError(t *testing.T) {
	_, err := invokeWithCtx(context.Background(), func() (bool, error) {
		panic("sdk exploded")
	})
	if err == nil {
		t.Fatal("expected error from panicked SDK call, got nil")
	}
	if !contains(err.Error(), "panicked") {
		t.Errorf("err = %v, want it to mention panic", err)
	}
}

// sdkPanicError 是 panic 身份测试用的自定义错误类型：指针可判同一，
// errors.As 取回的必须是 panic 出去的**同一个**值，而非等值新实例。
type sdkPanicError struct{ msg string }

func (e *sdkPanicError) Error() string { return e.msg }

// TestInvokeWithCtx_PanicIdentityPreserved panic 值为 error 时身份必须
// 透传（#231，core#136 单源口径）：收编走 pkg/errors.Recovered 后
// errors.As 能取回原 error 值、errors.Is 直达 sentinel——此前 Newf %v
// 拍平成纯文本，两者均不可达。
func TestInvokeWithCtx_PanicIdentityPreserved(t *testing.T) {
	boom := &sdkPanicError{msg: "sdk exploded"}
	_, err := invokeWithCtx(context.Background(), func() (bool, error) {
		panic(boom)
	})
	if err == nil {
		t.Fatal("expected error from panicked SDK call, got nil")
	}
	var got *sdkPanicError
	if !errors.As(err, &got) {
		t.Fatalf("errors.As cannot retrieve the original error value, err = %v", err)
	}
	if got != boom {
		t.Fatalf("errors.As retrieved %p, want the exact panicked value %p", got, boom)
	}
	if !errors.Is(err, boom) {
		t.Fatalf("errors.Is(err, panicked value) = false, err = %v", err)
	}
	if !contains(err.Error(), "panicked") {
		t.Errorf("err = %v, want panic semantic prefix preserved", err)
	}
}

// --- #240 回归钉（nil ctx 兜底）---
//
// invokeWithCtx 是 Discoverer/Registrar/ConfigStore SPI 入口的公共漏斗，
// nil ctx 进 ctx.Err()/ctx.Done() 直接 nil 解引用 panic（#231 修了 panic
// 收编半边，nil-ctx 半边漏了）。入口经 contextx.OrBackground 兜底为
// Background 后正常走 SDK 调用——对照 instancewatcher 的
// TestInstanceWatcher_StartNilCtx 形态。

// TestInvokeWithCtx_NilCtx_NoPanic 漏斗本体钉：nil ctx 归一为 Background
// 后正常执行 fn 并返回其结果（invokeWithCtxErr 经委托同享）。
func TestInvokeWithCtx_NilCtx_NoPanic(t *testing.T) {
	//nolint:staticcheck // SA1012 故意传 nil，验证 nil ctx 兜底不 panic（#240）
	got, err := invokeWithCtx(nil, func() (string, error) { return "ok", nil })
	if err != nil {
		t.Fatalf("invokeWithCtx(nil): %v", err)
	}
	if got != "ok" {
		t.Fatalf("invokeWithCtx(nil) = %q, want \"ok\"", got)
	}

	//nolint:staticcheck // SA1012 故意传 nil，验证 nil ctx 兜底不 panic（#240）
	if err := invokeWithCtxErr(nil, func() error { return nil }); err != nil {
		t.Fatalf("invokeWithCtxErr(nil): %v", err)
	}
}

// TestDiscoverer_Discover_NilCtx 发现面 nil ctx 不得 panic，且 SDK 调用
// 正常执行、结果正常返回。
func TestDiscoverer_Discover_NilCtx(t *testing.T) {
	stub := &stubNamingClient{
		selectInstancesFunc: func(_ vo.SelectInstancesParam) ([]model.Instance, error) {
			return []model.Instance{{Ip: "10.0.0.1", Port: 8080, Weight: 10}}, nil
		},
	}
	d, _ := NewDiscoverer(stub)

	//nolint:staticcheck // SA1012 故意传 nil，验证 nil ctx 兜底不 panic（#240）
	got, err := d.Discover(nil, "svc-a")
	if err != nil {
		t.Fatalf("Discover(nil): %v", err)
	}
	if len(got) != 1 || got[0].IP != "10.0.0.1" {
		t.Fatalf("Discover(nil) = %+v, want 1 instance 10.0.0.1", got)
	}
}

// TestRegistrar_Register_NilCtx 写入口 nil ctx 不得 panic，且 SDK 注册
// 正常执行（修复前 nil 进漏斗入口的 ctx.Err() 直接 panic）。
func TestRegistrar_Register_NilCtx(t *testing.T) {
	called := make(chan struct{}, 1)
	stub := &stubNamingClient{
		regInstanceFunc: func(_ vo.RegisterInstanceParam) (bool, error) {
			called <- struct{}{}
			return true, nil
		},
	}
	r, _ := NewRegistrar(stub)

	//nolint:staticcheck // SA1012 故意传 nil，验证 nil ctx 兜底不 panic（#240）
	if err := r.Register(nil, registry.Instance{Service: "s", IP: "1.1.1.1", Port: 1}); err != nil {
		t.Fatalf("Register(nil): %v", err)
	}
	select {
	case <-called:
	default:
		t.Fatal("nil ctx 应按 Background 正常发起 SDK RegisterInstance")
	}
}

// TestConfigStore_GetConfig_NilCtx config 读面 nil ctx 不得 panic。
func TestConfigStore_GetConfig_NilCtx(t *testing.T) {
	stub := &stubConfigClient{
		getConfigFunc: func(_ vo.ConfigParam) (string, error) {
			return "v", nil
		},
	}
	cs, _ := NewConfigStore(stub)

	//nolint:staticcheck // SA1012 故意传 nil，验证 nil ctx 兜底不 panic（#240）
	got, err := cs.GetConfig(nil, "k", "G")
	if err != nil {
		t.Fatalf("GetConfig(nil): %v", err)
	}
	if got != "v" {
		t.Fatalf("GetConfig(nil) = %q, want \"v\"", got)
	}
}

// TestConfigStore_ListenStop_NilCtx 监听面 nil ctx 不得 panic：ListenConfig/
// StopListenConfig 的 ctx.Err() 预检不在 invokeWithCtx 漏斗内（#143 本地
// 登记语义），需要各自的 OrBackground 兜底。
func TestConfigStore_ListenStop_NilCtx(t *testing.T) {
	canceled := make(chan struct{}, 1)
	stub := &stubConfigClient{
		listenConfigFunc: func(_ vo.ConfigParam) error { return nil },
		cancelListenConfigFunc: func(_ vo.ConfigParam) error {
			canceled <- struct{}{}
			return nil
		},
	}
	cs, _ := NewConfigStore(stub)

	//nolint:staticcheck // SA1012 故意传 nil，验证 nil ctx 兜底不 panic（#240）
	if err := cs.ListenConfig(nil, "k", "G", func(string) {}); err != nil {
		t.Fatalf("ListenConfig(nil): %v", err)
	}
	//nolint:staticcheck // SA1012 故意传 nil，验证 nil ctx 兜底不 panic（#240）
	if err := cs.StopListenConfig(nil, "k", "G"); err != nil {
		t.Fatalf("StopListenConfig(nil): %v", err)
	}
	select {
	case <-canceled:
	default:
		t.Fatal("nil ctx 应按 Background 正常委托 SDK CancelListenConfig")
	}
}

func indexOfSub(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}

// captureSubscribeCallbacks 从 stub 的 subscribeFunc 里按服务名收集注册的
// 推送回调，测试用 (*cb)(nil, err) 模拟 SDK 推送。
func captureSubscribeCallbacks(stub *stubNamingClient) func(service string) *func([]model.Instance, error) {
	var mu sync.Mutex
	cbs := make(map[string][]*func([]model.Instance, error))
	stub.subscribeFunc = func(p *vo.SubscribeParam) error {
		mu.Lock()
		defer mu.Unlock()
		cbs[p.ServiceName] = append(cbs[p.ServiceName], &p.SubscribeCallback)
		return nil
	}
	return func(service string) *func([]model.Instance, error) {
		mu.Lock()
		defer mu.Unlock()
		if got := cbs[service]; len(got) > 0 {
			return got[0]
		}
		return nil
	}
}

// --- #142 回归钉（LastErr 按服务分账）---

// TestSubscriber_LastErr_PerServiceIsolation 是 #142 的核心回归钉：服务 A
// 推送失败置位后，服务 B 的成功推送**不得**清掉 A 的账——此前 lastErr 是
// Subscriber 全局单值，A 的陈旧视图被 B 的一次成功推送伪装成「健康」。
//
// ⚠️ 覆盖面说明（#161）：本钉（与下一条聚合钉）用测试桩手动造非 nil err，
// 只覆盖**账本逻辑**（分账/聚合/清账），不覆盖**送达面**——钉死的
// nacos-sdk-go v2.3.6 生产路径对回调恒传 err=nil（唯一调用点 subscribe_
// callback_wrapper.go:59），账本在真实 SDK 上不会被置位；「视图过期」的
// 真实可达信号源见 TestSubscriber_LastPushFor_RealSignalSource。
func TestSubscriber_LastErr_PerServiceIsolation(t *testing.T) {
	stub := &stubNamingClient{}
	cbOf := captureSubscribeCallbacks(stub)
	s, err := NewSubscriber(stub)
	if err != nil {
		t.Fatalf("NewSubscriber: %v", err)
	}
	for _, svc := range []string{"svc-a", "svc-b"} {
		if err := s.Subscribe(context.Background(), svc, func([]registry.Instance) {}); err != nil {
			t.Fatalf("Subscribe %s: %v", svc, err)
		}
	}

	// A 推送失败、B 推送成功：A 必须仍报「视图可能过期」，B 必须新鲜。
	if cb := cbOf("svc-a"); cb == nil {
		t.Fatal("svc-a callback not captured")
	} else {
		(*cb)(nil, errors.New("push A failed"))
	}
	if cb := cbOf("svc-b"); cb == nil {
		t.Fatal("svc-b callback not captured")
	} else {
		(*cb)(nil, nil)
	}

	errA := s.LastErrFor("svc-a")
	if errA == nil || !strings.Contains(errA.Error(), "svc-a") || !strings.Contains(errA.Error(), "push A failed") {
		t.Fatalf("LastErrFor(svc-a) = %v, want error mentioning svc-a/push A failed", errA)
	}
	if errB := s.LastErrFor("svc-b"); errB != nil {
		t.Fatalf("LastErrFor(svc-b) = %v, want nil（B 的成功不得受 A 的失败影响）", errB)
	}
	agg := s.LastErr()
	if agg == nil || !strings.Contains(agg.Error(), "svc-a") {
		t.Fatalf("LastErr() = %v, want aggregate mentioning svc-a", agg)
	}

	// A 自己的下一次成功推送清 A 自己的账。
	if cb := cbOf("svc-a"); cb != nil {
		(*cb)(nil, nil)
	}
	if errA := s.LastErrFor("svc-a"); errA != nil {
		t.Fatalf("LastErrFor(svc-a) after own success = %v, want nil", errA)
	}
	if agg := s.LastErr(); agg != nil {
		t.Fatalf("LastErr() after all services fresh = %v, want nil", agg)
	}
}

// TestSubscriber_LastErr_AggregateJoinsServices 钉住聚合面：多个服务同时
// 失败时 LastErr() 聚合全部（errors.Join），且按服务名字典序确定输出。
func TestSubscriber_LastErr_AggregateJoinsServices(t *testing.T) {
	stub := &stubNamingClient{}
	cbOf := captureSubscribeCallbacks(stub)
	s, _ := NewSubscriber(stub)
	for _, svc := range []string{"svc-a", "svc-b"} {
		if err := s.Subscribe(context.Background(), svc, func([]registry.Instance) {}); err != nil {
			t.Fatalf("Subscribe %s: %v", svc, err)
		}
	}
	if cb := cbOf("svc-a"); cb != nil {
		(*cb)(nil, errors.New("boom-a"))
	}
	if cb := cbOf("svc-b"); cb != nil {
		(*cb)(nil, errors.New("boom-b"))
	}
	agg := s.LastErr()
	if agg == nil {
		t.Fatal("LastErr() = nil, want aggregate of both failures")
	}
	ia, ib := strings.Index(agg.Error(), "svc-a"), strings.Index(agg.Error(), "svc-b")
	if ia < 0 || ib < 0 {
		t.Fatalf("LastErr() = %v, want both svc-a and svc-b mentioned", agg)
	}
	if ia > ib {
		t.Errorf("LastErr() 输出顺序不稳定：want svc-a before svc-b（字典序）, got %v", agg)
	}
}

// TestSubscriber_LastPushFor_RealSignalSource 回归钉（#161）：LastPushFor 是
// 「视图过期」在钉死 SDK（v2.3.6）上唯一可达的真实信号源——成功回调记时刻、
// 错误回调不记（推送没成功，视图仍是旧的）、退订清账、从未推送报 false。
func TestSubscriber_LastPushFor_RealSignalSource(t *testing.T) {
	stub := &stubNamingClient{}
	cbOf := captureSubscribeCallbacks(stub)
	s, _ := NewSubscriber(stub)
	if err := s.Subscribe(context.Background(), "svc-a", func([]registry.Instance) {}); err != nil {
		t.Fatalf("Subscribe svc-a: %v", err)
	}

	// 从未成功推送：false。
	if _, ok := s.LastPushFor("svc-a"); ok {
		t.Fatal("★ 从未推送时 LastPushFor 必须报 false")
	}

	// 错误回调（测试桩造数）：err 账目置位，但推送时刻**不得**记录——
	// 推送没成功，视图仍是旧的（#161 语义：只记成功回调时刻）。
	if cb := cbOf("svc-a"); cb == nil {
		t.Fatal("svc-a callback not captured")
	} else {
		(*cb)(nil, errors.New("push failed"))
	}
	if errA := s.LastErrFor("svc-a"); errA == nil {
		t.Fatal("错误回调必须置 err 账目（账本逻辑面）")
	}
	if _, ok := s.LastPushFor("svc-a"); ok {
		t.Fatal("★ 错误回调不得记录推送时刻（视图仍是旧的，#161）")
	}

	// 成功回调：时刻记录（真实可达信号）。
	before := time.Now()
	if cb := cbOf("svc-a"); cb != nil {
		(*cb)(nil, nil)
	}
	ts, ok := s.LastPushFor("svc-a")
	if !ok {
		t.Fatal("★ 成功回调后 LastPushFor 必须报 true")
	}
	if ts.Before(before) || ts.After(time.Now()) {
		t.Fatalf("★ 记录的时刻必须落在本次回调附近: %v", ts)
	}
	// 成功推送同时清 err 账目（#142 原语义不回退）。
	if errA := s.LastErrFor("svc-a"); errA != nil {
		t.Fatalf("成功推送必须清 err 账目: %v", errA)
	}

	// 退订清账（与 lastErrs 同口径）：LastPushFor 不再报「曾经推送过」。
	if err := s.Unsubscribe(context.Background(), "svc-a"); err != nil {
		t.Fatalf("Unsubscribe: %v", err)
	}
	if _, ok := s.LastPushFor("svc-a"); ok {
		t.Fatal("★ 退订后 LastPushFor 必须报 false（#161 时刻账目同步清）")
	}
}

// TestSubscriber_LastErr_ClearedOnUnsubscribe 钉住退订清账：全部退订成功后
// 该服务的错误账目必须移除（否则 unclean 推送留下的错误在聚合面永久滞留，
// 健康检查对已退订服务误报「视图过期」，#142）；退订失败（订阅仍在）则保留。
func TestSubscriber_LastErr_ClearedOnUnsubscribe(t *testing.T) {
	stub := &stubNamingClient{}
	cbOf := captureSubscribeCallbacks(stub)
	s, _ := NewSubscriber(stub)
	if err := s.Subscribe(context.Background(), "svc-a", func([]registry.Instance) {}); err != nil {
		t.Fatalf("Subscribe svc-a: %v", err)
	}
	if err := s.Subscribe(context.Background(), "svc-b", func([]registry.Instance) {}); err != nil {
		t.Fatalf("Subscribe svc-b: %v", err)
	}
	if cb := cbOf("svc-a"); cb != nil {
		(*cb)(nil, errors.New("boom-a"))
	}
	if cb := cbOf("svc-b"); cb != nil {
		(*cb)(nil, errors.New("boom-b"))
	}

	// svc-a 退订成功 ⇒ 清账。
	if err := s.Unsubscribe(context.Background(), "svc-a"); err != nil {
		t.Fatalf("Unsubscribe svc-a: %v", err)
	}
	if err := s.LastErrFor("svc-a"); err != nil {
		t.Fatalf("LastErrFor(svc-a) after unsubscribe = %v, want nil", err)
	}
	// svc-b 退订失败（订阅仍在）⇒ 保留账目。
	stub.unsubscribeFunc = func(*vo.SubscribeParam) error { return errors.New("nacos unavailable") }
	if err := s.Unsubscribe(context.Background(), "svc-b"); err == nil {
		t.Fatal("expected Unsubscribe svc-b error, got nil")
	}
	if err := s.LastErrFor("svc-b"); err == nil {
		t.Fatal("LastErrFor(svc-b) after failed unsubscribe = nil, want retained error")
	}
}

// --- #143 回归钉（ConfigStore 的 ctx 纪律）---

// TestConfigStore_GetConfig_PreCanceledCtx：预取消的 ctx 必须快速失败且不
// 发起 SDK 调用——此前 ctx 被完全忽略，消费方（nns 逐服务串行拉配置）的
// 取消/超时预算对 config 路径无效（#143）。
func TestConfigStore_GetConfig_PreCanceledCtx(t *testing.T) {
	called := make(chan vo.ConfigParam, 1)
	stub := &stubConfigClient{
		getConfigFunc: func(p vo.ConfigParam) (string, error) {
			called <- p
			return "v", nil
		},
	}
	cs, _ := NewConfigStore(stub)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if _, err := cs.GetConfig(ctx, "k", "G"); !errors.Is(err, context.Canceled) {
		t.Fatalf("GetConfig with pre-canceled ctx: err = %v, want context.Canceled", err)
	}
	select {
	case p := <-called:
		t.Fatalf("SDK GetConfig must not be called, got call for %q", p.DataId)
	default:
	}
}

// TestConfigStore_GetConfig_CancelDuringSDKCall：SDK 调用进行中 ctx 取消必须
// 立即返回（与 Registrar/Discoverer 的 #65 竞速语义同款，#143）。
func TestConfigStore_GetConfig_CancelDuringSDKCall(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	stub := &stubConfigClient{
		getConfigFunc: func(_ vo.ConfigParam) (string, error) {
			close(entered)
			<-release // 模拟 SDK 内部阻塞
			return "v", nil
		},
	}
	cs, _ := NewConfigStore(stub)
	ctx, cancel := context.WithCancel(context.Background())

	errCh := make(chan error, 1)
	go func() {
		_, err := cs.GetConfig(ctx, "k", "G")
		errCh <- err
	}()
	<-entered
	cancel()

	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("GetConfig after cancel: err = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("GetConfig blocked on SDK call after ctx cancel")
	}
	close(release) // 放行后台 SDK 调用，goroutine 不泄漏
}

// TestConfigStore_StopListenConfig_PreCanceledCtx：同款覆盖 StopListenConfig。
func TestConfigStore_StopListenConfig_PreCanceledCtx(t *testing.T) {
	called := make(chan vo.ConfigParam, 1)
	stub := &stubConfigClient{
		cancelListenConfigFunc: func(p vo.ConfigParam) error {
			called <- p
			return nil
		},
	}
	cs, _ := NewConfigStore(stub)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := cs.StopListenConfig(ctx, "k", "G"); !errors.Is(err, context.Canceled) {
		t.Fatalf("StopListenConfig with pre-canceled ctx: err = %v, want context.Canceled", err)
	}
	select {
	case p := <-called:
		t.Fatalf("SDK CancelListenConfig must not be called, got call for %q", p.DataId)
	default:
	}
}

// TestConfigStore_ListenConfig_PreCanceledCtx：ListenConfig 整段登记走
// invokeWithCtx 漏斗（#143/#250）——ctx 已取消时不发起 SDK 注册；
// onChange 不受 ctx 管理（取消靠 StopListenConfig，godoc 钉明）。
func TestConfigStore_ListenConfig_PreCanceledCtx(t *testing.T) {
	called := make(chan vo.ConfigParam, 1)
	stub := &stubConfigClient{
		listenConfigFunc: func(p vo.ConfigParam) error {
			called <- p
			return nil
		},
	}
	cs, _ := NewConfigStore(stub)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := cs.ListenConfig(ctx, "k", "G", func(string) {}); !errors.Is(err, context.Canceled) {
		t.Fatalf("ListenConfig with pre-canceled ctx: err = %v, want context.Canceled", err)
	}
	select {
	case p := <-called:
		t.Fatalf("SDK ListenConfig must not be called, got call for %q", p.DataId)
	default:
	}
}

// --- #95/#96 回归钉（订阅指针身份 + 回调 panic 隔离）---
//
// sdkLikeNamingClient 单元级复刻 nacos-sdk-go v2 的回调注册/移除机制
// （naming_cache/subscribe_callback.go + naming_client.go）：
//   - Subscribe 登记 &param.SubscribeCallback 指针（NewSubscribeCallback-
//     FuncWrapper 的 CallbackFunc 字段）；
//   - Unsubscribe 仅移除 **指针完全相同** 的 wrapper（RemoveCallbackFunc
//     按 CallbackFunc 指针身份比较）——传新构造的 param 永远匹配不上；
//   - 剩余 wrapper 为空（IsSubscribed=false）才触发 gRPC 层退订
//     （serviceProxy.Unsubscribe）。
//
// 此前 stubNamingClient 只记录「Unsubscribe 被以什么参数调用」，
// 完全不走 SDK 的注册/移除机制，Unsubscribe 静默 no-op 的缺陷测不出来。
type sdkLikeNamingClient struct {
	stubNamingClient

	mu         sync.Mutex
	registered []*func([]model.Instance, error) // 已登记的回调指针（注册序）
	grpcUnsub  int                              // gRPC 层退订触发次数
}

func (c *sdkLikeNamingClient) Subscribe(p *vo.SubscribeParam) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.registered = append(c.registered, &p.SubscribeCallback)
	return nil
}

func (c *sdkLikeNamingClient) Unsubscribe(p *vo.SubscribeParam) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	cb := &p.SubscribeCallback
	var remain []*func([]model.Instance, error)
	for _, item := range c.registered {
		if item != cb {
			remain = append(remain, item)
		}
	}
	c.registered = remain
	if len(remain) == 0 {
		c.grpcUnsub++
	}
	return nil
}

// dispatch 模拟 SDK 推送：向全部未移除的回调派发一次实例变更。
func (c *sdkLikeNamingClient) dispatch() {
	c.mu.Lock()
	cbs := make([]*func([]model.Instance, error), len(c.registered))
	copy(cbs, c.registered)
	c.mu.Unlock()
	for _, cb := range cbs {
		(*cb)(nil, nil)
	}
}

// TestSubscriber_Unsubscribe_RemovesRegisteredCallback 是 #95 的回归钉：
// Unsubscribe 必须复用注册时的同一 param 指针——否则 SDK 按指针身份
// 移除永远匹配不上，回调 ghost 不死（每次推送仍被调用），且 IsSubscribed
// 恒 true 连 gRPC 层退订也被跳过。钉住三个断言：①退订后推送不再触达
// 回调；②SDK 侧 wrapper 清空；③gRPC 层退订被触发。
func TestSubscriber_Unsubscribe_RemovesRegisteredCallback(t *testing.T) {
	sdk := &sdkLikeNamingClient{}
	s, err := NewSubscriber(sdk)
	if err != nil {
		t.Fatalf("NewSubscriber: %v", err)
	}

	calls := 0
	if err := s.Subscribe(context.Background(), "order", func([]registry.Instance) {
		calls++
	}); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	sdk.dispatch()
	if calls != 1 {
		t.Fatalf("push before unsubscribe: calls = %d, want 1", calls)
	}

	if err := s.Unsubscribe(context.Background(), "order"); err != nil {
		t.Fatalf("Unsubscribe: %v", err)
	}

	sdk.dispatch() // ghost push：退订后的推送不得再触达回调
	if calls != 1 {
		t.Fatalf("push after unsubscribe: calls = %d, want 1 (callback deregistration is a silent no-op, #95)", calls)
	}
	sdk.mu.Lock()
	remaining, grpcUnsub := len(sdk.registered), sdk.grpcUnsub
	sdk.mu.Unlock()
	if remaining != 0 {
		t.Fatalf("SDK wrapper remaining after unsubscribe = %d, want 0 (param pointer identity broken, #95)", remaining)
	}
	if grpcUnsub != 1 {
		t.Fatalf("gRPC-level unsubscribe fired %d times, want 1 (IsSubscribed stuck true skips it, #95)", grpcUnsub)
	}
}

// TestSubscriber_Unsubscribe_DoubleSubscribeRemovesAll 钉住重复订阅场景：
// 同一服务 Subscribe 两次后 Unsubscribe 一次，两个 wrapper 都必须被移除。
func TestSubscriber_Unsubscribe_DoubleSubscribeRemovesAll(t *testing.T) {
	sdk := &sdkLikeNamingClient{}
	s, _ := NewSubscriber(sdk)
	cb := func([]registry.Instance) {}
	if err := s.Subscribe(context.Background(), "svc", cb); err != nil {
		t.Fatalf("Subscribe #1: %v", err)
	}
	if err := s.Subscribe(context.Background(), "svc", cb); err != nil {
		t.Fatalf("Subscribe #2: %v", err)
	}
	sdk.mu.Lock()
	registered := len(sdk.registered)
	sdk.mu.Unlock()
	if registered != 2 {
		t.Fatalf("registered wrappers after double Subscribe = %d, want 2", registered)
	}
	if err := s.Unsubscribe(context.Background(), "svc"); err != nil {
		t.Fatalf("Unsubscribe: %v", err)
	}
	sdk.mu.Lock()
	remaining, grpcUnsub := len(sdk.registered), sdk.grpcUnsub
	sdk.mu.Unlock()
	if remaining != 0 || grpcUnsub != 1 {
		t.Fatalf("after unsubscribe: remaining=%d grpcUnsub=%d, want 0/1", remaining, grpcUnsub)
	}
}

// TestSubscriber_Unsubscribe_FailureReusesParamPointer 钉住退订失败重试：
// 失败的 param 必须重新入账，重试时仍复用同一指针——换新指针将再次
// 变成静默 no-op（#95 的原始缺陷形态）。
func TestSubscriber_Unsubscribe_FailureReusesParamPointer(t *testing.T) {
	var seen []*vo.SubscribeParam
	fail := true
	stub := &stubNamingClient{
		unsubscribeFunc: func(p *vo.SubscribeParam) error {
			seen = append(seen, p)
			if fail {
				return errors.New("nacos unavailable")
			}
			return nil
		},
	}
	s, _ := NewSubscriber(stub)
	if err := s.Subscribe(context.Background(), "svc", func([]registry.Instance) {}); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	if err := s.Unsubscribe(context.Background(), "svc"); err == nil {
		t.Fatal("expected Unsubscribe error on first attempt, got nil")
	}
	fail = false
	if err := s.Unsubscribe(context.Background(), "svc"); err != nil {
		t.Fatalf("Unsubscribe retry: %v", err)
	}
	if len(seen) != 2 || seen[0] != seen[1] {
		t.Fatalf("retry must reuse the same param pointer (SDK removes by pointer identity, #95): got %d calls, same=%v",
			len(seen), len(seen) == 2 && seen[0] == seen[1])
	}
}

// TestSubscriber_Subscribe_CallbackPanicIsolated 是 #96 的回归钉：
// 消费方回调 panic 必须被就地隔离（SDK naming 推送沿 gRPC 收包
// goroutine 直通派发，全程无 recover，裸回调会打死整个进程）。
// 若未隔离，本测试 goroutine 直接炸穿、测试失败。
func TestSubscriber_Subscribe_CallbackPanicIsolated(t *testing.T) {
	var sdkCb *func([]model.Instance, error)
	stub := &stubNamingClient{
		subscribeFunc: func(p *vo.SubscribeParam) error {
			sdkCb = &p.SubscribeCallback
			return nil
		},
	}
	s, _ := NewSubscriber(stub)
	if err := s.Subscribe(context.Background(), "svc", func([]registry.Instance) {
		panic("consumer callback exploded")
	}); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	if sdkCb == nil {
		t.Fatal("SDK Subscribe was not called")
	}
	// 模拟 SDK 派发链直调回调（naming_cache notifyListener → cb）。
	(*sdkCb)(nil, nil)
}

// TestConfigStore_ListenConfig_CallbackPanicIsolated 是 #125 的回归钉：
// 消费方 onChange 的 panic 必须被就地隔离——SDK config 侧在独立 goroutine
// 上裸调 OnChange（config_client.go:103 go listener(...) 全程无 recover），
// 回调 panic 会沿该 goroutine 上抛打死宿主进程。
// 断言：回调 panic 后宿主（测试进程）仍存活，且后续回调仍继续投递。
func TestConfigStore_ListenConfig_CallbackPanicIsolated(t *testing.T) {
	var fired func(namespace, group, dataId, data string)
	stub := &stubConfigClient{
		listenConfigFunc: func(p vo.ConfigParam) error {
			fired = p.OnChange
			return nil
		},
	}
	cs, _ := NewConfigStore(stub)
	var got []string
	err := cs.ListenConfig(context.Background(), "k", "G", func(data string) {
		if data == "boom" {
			panic("consumer callback exploded")
		}
		got = append(got, data)
	})
	if err != nil {
		t.Fatalf("ListenConfig: %v", err)
	}
	if fired == nil {
		t.Fatal("SDK ListenConfig was not called")
	}

	// 模拟 SDK 派发 goroutine 直调 OnChange：panic 不得逃逸出闭包。
	var escaped any
	func() {
		defer func() { escaped = recover() }()
		fired("ns", "G", "k", "boom")
	}()
	if escaped != nil {
		t.Errorf("onChange 的 panic 逃逸出 SDK 派发闭包（未隔离，会沿派发 goroutine 打死宿主进程）: %v", escaped)
	}

	// 回调 panic 后宿主仍存活且后续回调仍继续投递。
	fired("ns", "G", "k", "after-panic")
	if len(got) != 1 || got[0] != "after-panic" {
		t.Errorf("panic 后续回调未继续投递: got=%v, want=[after-panic]", got)
	}
}

// TestConfigStore_ListenConfig_SerialDelivery 是 #127 的回归钉：SDK 对同一
// dataID 每次推送各起一个新 goroutine 裸调 OnChange（config_client.go:103
// `go listener(...)`），两次连更会并发、乱序进入消费方 onChange——与 etcdx
// ConfigStore「回调在监听专属 goroutine 中串行执行（不会并发调用 onChange）」
// 的承诺分裂，快速连更可能旧配置最后生效。
// 用可控同步原语造确定性复现：第一次投递（旧配置 v2）卡在闸门上时发起第二次
// 推送（新配置 v3）——串行实现下 v3 必须排队到 v2 完成之后，最终生效值为 v3。
func TestConfigStore_ListenConfig_SerialDelivery(t *testing.T) {
	var fired func(namespace, group, dataId, data string)
	stub := &stubConfigClient{
		listenConfigFunc: func(p vo.ConfigParam) error {
			fired = p.OnChange
			return nil
		},
	}
	cs, _ := NewConfigStore(stub)

	var seq, inFlight, overlap int32
	var applied string
	firstInside := make(chan struct{})
	releaseFirst := make(chan struct{})
	err := cs.ListenConfig(context.Background(), "k", "G", func(data string) {
		if atomic.AddInt32(&inFlight, 1) > 1 {
			atomic.StoreInt32(&overlap, 1)
		}
		if atomic.AddInt32(&seq, 1) == 1 {
			close(firstInside)
			<-releaseFirst
		}
		applied = data
		atomic.AddInt32(&inFlight, -1)
	})
	if err != nil {
		t.Fatalf("ListenConfig: %v", err)
	}
	if fired == nil {
		t.Fatal("SDK ListenConfig was not called")
	}

	// 第一次推送（旧配置 v2）：模拟 SDK 起 goroutine 派发，先进入回调并卡住。
	go fired("ns", "G", "k", "v2")
	<-firstInside

	// 第二次推送（新配置 v3）：SDK 语义 = 再起一个 goroutine 裸调 OnChange。
	p2Done := make(chan struct{})
	go func() {
		fired("ns", "G", "k", "v3")
		close(p2Done)
	}()
	select {
	case <-p2Done:
		t.Error("onChange 被并发/乱序投递：第一次回调未完成时第二次已投递（与 etcdx「串行投递」承诺分裂，#127）")
	case <-time.After(500 * time.Millisecond):
		// v3 排队到 v2 之后（串行）——符合预期
	}
	close(releaseFirst)
	<-p2Done

	if atomic.LoadInt32(&overlap) != 0 {
		t.Error("onChange 被并发调用（inFlight>1），必须串行投递（#127）")
	}
	if applied != "v3" {
		t.Errorf("最终生效配置 = %q, want %q（旧配置最后生效 = #127 复发）", applied, "v3")
	}
}

// —— registry#177：同 key 多订阅共存、停止不互杀 ——

// TestConfigStore_MulticastSameKeySameStore 钉住 #177 主诉：同封装同 key
// 两次 ListenConfig（两个组件各听同一配置）——此前 SDK 单槽第二次注册被
// 静默丢弃（只有首个回调收到）；桥接后两个回调全部收到，且 StopListenConfig
// 摘一个不影响另一个（此前 CancelListenConfig 按 key 整删互杀）。
func TestConfigStore_MulticastSameKeySameStore(t *testing.T) {
	var sdkOnChanges []func(namespace, group, dataId, data string)
	stub := &stubConfigClient{
		listenConfigFunc: func(p vo.ConfigParam) error {
			sdkOnChanges = append(sdkOnChanges, p.OnChange)
			return nil
		},
		cancelListenConfigFunc: func(_ vo.ConfigParam) error { return nil },
	}
	cs, _ := NewConfigStore(stub)

	var gotA, gotB []string
	if err := cs.ListenConfig(context.Background(), "k", "G", func(s string) { gotA = append(gotA, s) }); err != nil {
		t.Fatalf("Listen A: %v", err)
	}
	if err := cs.ListenConfig(context.Background(), "k", "G", func(s string) { gotB = append(gotB, s) }); err != nil {
		t.Fatalf("Listen B: %v", err)
	}
	if len(sdkOnChanges) != 1 {
		t.Fatalf("底层应只注册一次（多播桥）, got %d", len(sdkOnChanges))
	}

	sdkOnChanges[0]("ns", "G", "k", "v1")
	if len(gotA) != 1 || gotA[0] != "v1" || len(gotB) != 1 || gotB[0] != "v1" {
		t.Fatalf("★ 同 key 两订阅者都应收到（#177 静默丢回调回归）: A=%v B=%v", gotA, gotB)
	}

	// 摘一个不影响另一个（#177 互杀回归）：LIFO 弹最近的 B，A 幸存。
	if err := cs.StopListenConfig(context.Background(), "k", "G"); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	sdkOnChanges[0]("ns", "G", "k", "v2")
	if len(gotB) != 1 {
		t.Fatalf("★ Stop 应摘掉最近订阅者 B（LIFO）: B=%v", gotB)
	}
	if len(gotA) != 2 || gotA[1] != "v2" {
		t.Fatalf("★ 幸存订阅者 A 应继续收到推送（互杀回归）: A=%v", gotA)
	}
}

// --- registry#250：Subscribe/Unsubscribe/ListenConfig 走 invokeWithCtx 漏斗 ---

// TestSubscriber_Subscribe_PreCanceledCtx 预取消 ctx 必须快速失败且不触
// SDK（此前 Subscribe 直接调 SDK，ctx 被完全忽略）。
func TestSubscriber_Subscribe_PreCanceledCtx(t *testing.T) {
	called := make(chan struct{}, 1)
	stub := &stubNamingClient{
		subscribeFunc: func(_ *vo.SubscribeParam) error {
			called <- struct{}{}
			return nil
		},
	}
	s, _ := NewSubscriber(stub)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := s.Subscribe(ctx, "svc-250", func(_ []registry.Instance) {})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Subscribe with pre-canceled ctx: err = %v, want context.Canceled", err)
	}
	select {
	case <-called:
		t.Fatal("SDK Subscribe must not be called when ctx already canceled")
	default:
	}
}

// TestSubscriber_Subscribe_CancelDuringSDKCall #250 核心场景：Nacos 不可达/
// gRPC 建流卡住时，调用方的超时预算必须生效——ctx 取消后 Subscribe 立即
// 返回 context.Canceled，而不是随 SDK 无限挂起。
func TestSubscriber_Subscribe_CancelDuringSDKCall(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	stub := &stubNamingClient{
		subscribeFunc: func(_ *vo.SubscribeParam) error {
			close(entered)
			<-release
			return nil
		},
	}
	s, _ := NewSubscriber(stub)
	ctx, cancel := context.WithCancel(context.Background())

	errCh := make(chan error, 1)
	go func() { errCh <- s.Subscribe(ctx, "svc-250", func(_ []registry.Instance) {}) }()
	<-entered
	cancel()

	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Subscribe after cancel: err = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Subscribe blocked on SDK call after ctx cancel — shutdown budget not enforced")
	}
	close(release)
}

// TestSubscriber_Unsubscribe_PreCanceledCtx 预取消 ctx 快速失败且不触 SDK。
func TestSubscriber_Unsubscribe_PreCanceledCtx(t *testing.T) {
	called := make(chan struct{}, 1)
	stub := &stubNamingClient{
		unsubscribeFunc: func(_ *vo.SubscribeParam) error {
			called <- struct{}{}
			return nil
		},
	}
	s, _ := NewSubscriber(stub)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := s.Unsubscribe(ctx, "svc-250")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Unsubscribe with pre-canceled ctx: err = %v, want context.Canceled", err)
	}
	select {
	case <-called:
		t.Fatal("SDK Unsubscribe must not be called when ctx already canceled")
	default:
	}
}

// TestSubscriber_Unsubscribe_CancelDuringSDKCall #250 关停热路径：nns/client
// 以 closeCtx（5s 预算）调 Unsubscribe，Nacos 不可达时必须在预算内返回。
func TestSubscriber_Unsubscribe_CancelDuringSDKCall(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	stub := &stubNamingClient{
		unsubscribeFunc: func(_ *vo.SubscribeParam) error {
			close(entered)
			<-release
			return nil
		},
	}
	s, _ := NewSubscriber(stub)
	ctx, cancel := context.WithCancel(context.Background())

	errCh := make(chan error, 1)
	go func() { errCh <- s.Unsubscribe(ctx, "svc-250") }()
	<-entered
	cancel()

	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Unsubscribe after cancel: err = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Unsubscribe blocked on SDK call after ctx cancel — shutdown budget not enforced")
	}
	close(release)
}

// TestConfigStore_ListenConfig_CancelDuringSDKCall #250：首订阅同步触发
// hooks.Listen（含网络首拉），ctx 取消必须让 ListenConfig 在预算内返回；
// godoc 此前称「注册本身是本地登记」，与实现不符。
func TestConfigStore_ListenConfig_CancelDuringSDKCall(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	stub := &stubConfigClient{
		listenConfigFunc: func(_ vo.ConfigParam) error {
			close(entered)
			<-release // 模拟网络首拉挂住
			return nil
		},
	}
	cs, _ := NewConfigStore(stub)
	ctx, cancel := context.WithCancel(context.Background())

	errCh := make(chan error, 1)
	go func() { errCh <- cs.ListenConfig(ctx, "k250", "G", func(string) {}) }()
	<-entered
	cancel()

	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("ListenConfig after cancel: err = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("ListenConfig blocked on SDK ListenConfig — ctx budget not enforced (#250)")
	}
	close(release)
}

// --- 深挖修复（2026-12-23）：迟到订阅清理 / pending 指针 / option clone ---

// TestConfigStore_ListenConfig_TimeoutLateSuccessCleansUp 钉住：ctx 先于
// bridge.Subscribe 完成而超时后，后台迟到成功的监听必须立即退订清理——
// 此前句柄随超时丢弃，订阅与底层 SDK 监听永久泄漏，回调 ghost。
func TestConfigStore_ListenConfig_TimeoutLateSuccessCleansUp(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	cancelCalled := make(chan struct{}, 1)
	var mu sync.Mutex
	var sdkOnChange func(namespace, group, dataId, data string)
	stub := &stubConfigClient{
		listenConfigFunc: func(p vo.ConfigParam) error {
			mu.Lock()
			sdkOnChange = p.OnChange
			mu.Unlock()
			close(entered)
			<-release // 模拟首拉阻塞
			return nil
		},
		cancelListenConfigFunc: func(p vo.ConfigParam) error {
			if p.DataId != "k-late" || p.Group != "G" {
				return errors.New("unexpected cancel key")
			}
			select {
			case cancelCalled <- struct{}{}:
			default:
			}
			return nil
		},
	}
	cs, err := NewConfigStore(stub)
	if err != nil {
		t.Fatalf("NewConfigStore: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	errCh := make(chan error, 1)
	consumerCalled := make(chan struct{}, 1)
	go func() {
		errCh <- cs.ListenConfig(ctx, "k-late", "G", func(string) {
			select {
			case consumerCalled <- struct{}{}:
			default:
			}
		})
	}()
	<-entered

	select {
	case err := <-errCh:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("ListenConfig timeout err = %v, want context.DeadlineExceeded", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("ListenConfig blocked on SDK call past ctx deadline")
	}

	close(release) // 放行后台 Subscribe（迟到成功）

	select {
	case <-cancelCalled:
	case <-time.After(5 * time.Second):
		t.Fatal("迟到成功的订阅未被清理：SDK CancelListenConfig 未被调用（监听泄漏）")
	}

	// 清理后即使 SDK 迟到派发，消费者回调也不得 ghost 触发。
	mu.Lock()
	cb := sdkOnChange
	mu.Unlock()
	if cb == nil {
		t.Fatal("SDK ListenConfig was not called")
	}
	cb("ns", "G", "k-late", "v-after-timeout")
	select {
	case <-consumerCalled:
		t.Fatal("超时清理后的回调 ghost：消费者 onChange 仍被调用")
	default:
	}

	// 超时路径不得把句柄误记入本封装栈（否则后续 Stop 无从配对）。
	cs.hMu.Lock()
	handles := len(cs.handles)
	cs.hMu.Unlock()
	if handles != 0 {
		t.Fatalf("timeout path recorded %d handles, want 0", handles)
	}
}

// TestWithDiscovererClusters_ClonesInput 钉住 option 不持有调用方切片：
// 构造后改写入参底层数组不得改变运行中 Discoverer 的查询集群。
func TestWithDiscovererClusters_ClonesInput(t *testing.T) {
	clusters := []string{"DC1", "DC2"}
	d, err := NewDiscoverer(&stubNamingClient{}, WithDiscovererClusters(clusters...))
	if err != nil {
		t.Fatalf("NewDiscoverer: %v", err)
	}
	clusters[0] = "DC-HACKED"
	if d.clusters[0] != "DC1" || d.clusters[1] != "DC2" {
		t.Fatalf("WithDiscovererClusters aliases caller slice: got %v, want [DC1 DC2]", d.clusters)
	}
}

// blockingSDKLikeNamingClient 在 sdkLikeNamingClient（真实指针身份注册/移除
// 语义）之上让 Subscribe 卡在闸门上，供超时竞态测试确定性复现。
type blockingSDKLikeNamingClient struct {
	*sdkLikeNamingClient
	subscribeEntered chan struct{}
	subscribeRelease chan struct{}
	unsubSignal      chan struct{}
}

func (c *blockingSDKLikeNamingClient) Subscribe(p *vo.SubscribeParam) error {
	c.mu.Lock()
	c.registered = append(c.registered, &p.SubscribeCallback)
	c.mu.Unlock()
	close(c.subscribeEntered)
	<-c.subscribeRelease
	return nil
}

func (c *blockingSDKLikeNamingClient) Unsubscribe(p *vo.SubscribeParam) error {
	err := c.sdkLikeNamingClient.Unsubscribe(p)
	select {
	case c.unsubSignal <- struct{}{}:
	default:
	}
	return err
}

func newBlockingSDKLike() *blockingSDKLikeNamingClient {
	return &blockingSDKLikeNamingClient{
		sdkLikeNamingClient: &sdkLikeNamingClient{},
		subscribeEntered:    make(chan struct{}),
		subscribeRelease:    make(chan struct{}),
		unsubSignal:         make(chan struct{}, 8),
	}
}

// TestSubscriber_Subscribe_TimeoutLateSuccessNoGhost 钉住：Subscribe 超时
// 后后台 SDK 才成功挂上回调——param 指针必须先登记并按同一指针退订清理，
// 否则回调 ghost 不死（#95 指针身份缺陷在超时路径复发）。
func TestSubscriber_Subscribe_TimeoutLateSuccessNoGhost(t *testing.T) {
	sdk := newBlockingSDKLike()
	s, err := NewSubscriber(sdk)
	if err != nil {
		t.Fatalf("NewSubscriber: %v", err)
	}
	var calls atomic.Int32
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	errCh := make(chan error, 1)
	go func() {
		errCh <- s.Subscribe(ctx, "svc-late", func([]registry.Instance) { calls.Add(1) })
	}()
	<-sdk.subscribeEntered

	select {
	case err := <-errCh:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Subscribe timeout err = %v, want context.DeadlineExceeded", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Subscribe blocked on SDK call past ctx deadline")
	}

	close(sdk.subscribeRelease)
	select {
	case <-sdk.unsubSignal:
	case <-time.After(5 * time.Second):
		t.Fatal("迟到成功的 Subscribe 未被退订清理（SDK 回调 ghost 风险）")
	}

	sdk.mu.Lock()
	remaining, grpcUnsub := len(sdk.registered), sdk.grpcUnsub
	sdk.mu.Unlock()
	if remaining != 0 {
		t.Fatalf("SDK wrapper remaining after late cleanup = %d, want 0", remaining)
	}
	if grpcUnsub != 1 {
		t.Fatalf("gRPC-level unsubscribe fired %d times, want 1", grpcUnsub)
	}

	sdk.dispatch()
	if got := calls.Load(); got != 0 {
		t.Fatalf("超时清理后回调 ghost：dispatch 触发 %d 次", got)
	}
}

// TestSubscriber_Subscribe_TimeoutThenUnsubscribe 钉住：超时后调用方仍可
// 用 Unsubscribe 收尾（并发等待 pending 落定后复用同一指针移除），回调不
// ghost、SDK wrapper 清空。
func TestSubscriber_Subscribe_TimeoutThenUnsubscribe(t *testing.T) {
	sdk := newBlockingSDKLike()
	s, _ := NewSubscriber(sdk)
	var calls atomic.Int32
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	errCh := make(chan error, 1)
	go func() {
		errCh <- s.Subscribe(ctx, "svc-timeout-unsub", func([]registry.Instance) { calls.Add(1) })
	}()
	<-sdk.subscribeEntered
	if err := <-errCh; !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Subscribe timeout err = %v, want context.DeadlineExceeded", err)
	}

	unsubErr := make(chan error, 1)
	go func() { unsubErr <- s.Unsubscribe(context.Background(), "svc-timeout-unsub") }()
	close(sdk.subscribeRelease)

	select {
	case err := <-unsubErr:
		if err != nil {
			t.Fatalf("Unsubscribe: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Unsubscribe blocked waiting pending Subscribe result")
	}

	sdk.mu.Lock()
	remaining := len(sdk.registered)
	sdk.mu.Unlock()
	if remaining != 0 {
		t.Fatalf("SDK wrapper remaining = %d, want 0 (timeout param pointer lost?)", remaining)
	}
	sdk.dispatch()
	if got := calls.Load(); got != 0 {
		t.Fatalf("超时后 Unsubscribe 未清掉回调 ghost：dispatch 触发 %d 次", got)
	}
}

// TestSubscriber_Unsubscribe_ConcurrentSerialized 钉住并发 Unsubscribe 锁
// 串行：第一个 SDK 退订阻塞期间，第二个 Unsubscribe 不得同时进入 SDK。
func TestSubscriber_Unsubscribe_ConcurrentSerialized(t *testing.T) {
	firstEntered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	var inflight, maxInflight atomic.Int32
	stub := &stubNamingClient{
		unsubscribeFunc: func(p *vo.SubscribeParam) error {
			cur := inflight.Add(1)
			for {
				prev := maxInflight.Load()
				if cur <= prev || maxInflight.CompareAndSwap(prev, cur) {
					break
				}
			}
			if p.ServiceName == "svc-a" {
				once.Do(func() { close(firstEntered) })
				<-release
			}
			inflight.Add(-1)
			return nil
		},
	}
	s, _ := NewSubscriber(stub)
	for _, svc := range []string{"svc-a", "svc-b"} {
		if err := s.Subscribe(context.Background(), svc, func([]registry.Instance) {}); err != nil {
			t.Fatalf("Subscribe %s: %v", svc, err)
		}
	}

	errA := make(chan error, 1)
	errB := make(chan error, 1)
	go func() { errA <- s.Unsubscribe(context.Background(), "svc-a") }()
	<-firstEntered
	go func() { errB <- s.Unsubscribe(context.Background(), "svc-b") }()

	select {
	case err := <-errB:
		t.Fatalf("concurrent Unsubscribe returned before first released (not serialized): %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	if got := maxInflight.Load(); got != 1 {
		t.Fatalf("concurrent SDK Unsubscribe inflight max = %d, want 1", got)
	}
	close(release)
	select {
	case err := <-errA:
		if err != nil {
			t.Fatalf("Unsubscribe svc-a: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Unsubscribe svc-a did not return")
	}
	select {
	case err := <-errB:
		if err != nil {
			t.Fatalf("Unsubscribe svc-b: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Unsubscribe svc-b did not return")
	}
	if got := maxInflight.Load(); got != 1 {
		t.Fatalf("concurrent SDK Unsubscribe inflight max = %d, want 1", got)
	}
}

// TestSubscriber_Subscribe_CanceledCleanupHonorsCallerCtx 是 registry#416 的
// 回归钉：Subscribe 的 SDK 调用已被并发 Unsubscribe 认领（p.canceled=true）
// 后 SDK Subscribe 成功 ⇒ 走 canceled 清理分支。修复前该分支用裸
// context.Background() 在调用方 goroutine 上同步执行 SDK Unsubscribe：调用方
// 给 Subscribe 的 ctx 预算到期后仍随挂起的 SDK Unsubscribe 无限阻塞。修复后
// 清理走调用方 ctx 竞速，预算到点即返回，pending 保留给并发 Unsubscribe 以
// 同一指针重试收尾。
func TestSubscriber_Subscribe_CanceledCleanupHonorsCallerCtx(t *testing.T) {
	subEntered := make(chan struct{})
	subRelease := make(chan struct{})
	unsubEntered := make(chan struct{})
	unsubRelease := make(chan struct{})
	var unsubOnce sync.Once
	stub := &stubNamingClient{
		subscribeFunc: func(_ *vo.SubscribeParam) error {
			close(subEntered)
			<-subRelease
			return nil
		},
		unsubscribeFunc: func(_ *vo.SubscribeParam) error {
			unsubOnce.Do(func() { close(unsubEntered) })
			<-unsubRelease
			return nil
		},
	}
	s, err := NewSubscriber(stub)
	if err != nil {
		t.Fatalf("NewSubscriber: %v", err)
	}

	const budget = 150 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), budget)
	defer cancel()

	subDone := make(chan error, 1)
	go func() {
		subDone <- s.Subscribe(ctx, "svc-budget", func([]registry.Instance) {})
	}()
	<-subEntered

	// 并发 Unsubscribe 认领在途注册（p.canceled=true）后等 p.done。
	unsubDone := make(chan error, 1)
	go func() { unsubDone <- s.Unsubscribe(context.Background(), "svc-budget") }()
	deadline := time.Now().Add(2 * time.Second)
	for {
		s.mu.Lock()
		claimed := false
		for _, p := range s.pending["svc-budget"] {
			if p.canceled {
				claimed = true
			}
		}
		s.mu.Unlock()
		if claimed {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("setup: 并发 Unsubscribe 未认领在途注册")
		}
		time.Sleep(2 * time.Millisecond)
	}
	close(subRelease) // SDK Subscribe 返回成功 → 进入 canceled 清理分支
	select {
	case <-unsubEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("canceled 清理分支未调用 SDK Unsubscribe")
	}

	// 关键断言：清理中的 SDK Unsubscribe 仍挂起，但调用方 ctx 预算到期后
	// Subscribe 必须及时返回（不得被清理拖住）。
	select {
	case err := <-subDone:
		if err != nil {
			t.Fatalf("canceled 清理被 ctx 预算打断时 Subscribe 应返回 nil（清理留给 Unsubscribe 重试）: %v", err)
		}
	case <-time.After(budget + 2*time.Second):
		t.Fatal("#416: Subscribe 被 canceled 清理的 SDK Unsubscribe 拖住（裸 Background，调用方 ctx 预算失效）")
	}

	// 放行 SDK 退订：并发 Unsubscribe 复用同一指针重试并收尾。
	close(unsubRelease)
	select {
	case err := <-unsubDone:
		if err != nil {
			t.Fatalf("Unsubscribe: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Unsubscribe 未能在清理放行后收尾")
	}
	s.mu.Lock()
	pendingLeft := len(s.pending["svc-budget"])
	subsLeft := len(s.subs["svc-budget"])
	s.mu.Unlock()
	if pendingLeft != 0 || subsLeft != 0 {
		t.Fatalf("收尾后残留 pending=%d subs=%d, want 0/0", pendingLeft, subsLeft)
	}
}

// waitPendingCanceled 轮询等待服务名下出现被并发 Unsubscribe 认领
// （p.canceled=true）的在途注册——测试用确定性同步点（状态观测 + 期限保护，
// 不靠固定 sleep 碰运气）。
func waitPendingCanceled(t *testing.T, s *Subscriber, serviceName string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		s.mu.Lock()
		claimed := false
		for _, p := range s.pending[serviceName] {
			if p.canceled {
				claimed = true
			}
		}
		s.mu.Unlock()
		if claimed {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("setup: 并发 Unsubscribe 未认领在途注册")
		}
		time.Sleep(time.Millisecond)
	}
}

// TestSubscriber_Unsubscribe_TimeoutRollsBackCanceledClaim 是 registry#439 的
// 回归钉：Unsubscribe 认领在途 pending（p.canceled=true）后等待 p.done 期间
// ctx 到期退出——契约是「未发起任何 SDK 退订、当作什么都没发生」，必须回滚
// 尚未落定条目的 canceled 认领。修复前不回滚：并发的 Subscribe 在 SDK 成功
// 后读到 canceled=true，把刚建立的订阅退订掉却仍返回 nil（订阅静默丢失且谎报
// 成功）。修复后 Subscribe 正常登记活跃订阅并返回 nil。
func TestSubscriber_Unsubscribe_TimeoutRollsBackCanceledClaim(t *testing.T) {
	subEntered := make(chan struct{})
	subRelease := make(chan struct{})
	var unsubCalls atomic.Int32
	stub := &stubNamingClient{
		subscribeFunc: func(*vo.SubscribeParam) error {
			close(subEntered)
			<-subRelease
			return nil
		},
		unsubscribeFunc: func(*vo.SubscribeParam) error {
			unsubCalls.Add(1)
			return nil
		},
	}
	s, err := NewSubscriber(stub)
	if err != nil {
		t.Fatalf("NewSubscriber: %v", err)
	}

	subDone := make(chan error, 1)
	go func() {
		subDone <- s.Subscribe(context.Background(), "svc-rollback", func([]registry.Instance) {})
	}()
	<-subEntered // SDK Subscribe 在途

	uctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	unsubDone := make(chan error, 1)
	go func() { unsubDone <- s.Unsubscribe(uctx, "svc-rollback") }()
	waitPendingCanceled(t, s, "svc-rollback")

	// 认领已发生、Unsubscribe 在等 p.done：此时让 ctx 到期退出。
	cancel()
	select {
	case err := <-unsubDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Unsubscribe err = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Unsubscribe 未在 ctx 到期后返回")
	}

	// 放行 SDK Subscribe：取消认领已回滚，Subscribe 应登记活跃订阅并返回 nil。
	close(subRelease)
	var serr error
	select {
	case serr = <-subDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Subscribe 未返回")
	}

	s.mu.Lock()
	subsLeft := len(s.subs["svc-rollback"])
	pendingLeft := len(s.pending["svc-rollback"])
	s.mu.Unlock()
	if serr == nil && subsLeft == 0 {
		t.Fatalf("BUG: Subscribe 返回 nil 但无活跃订阅（subs=%d pending=%d unsubCalls=%d）",
			subsLeft, pendingLeft, unsubCalls.Load())
	}
	if subsLeft != 1 || pendingLeft != 0 {
		t.Fatalf("回滚后应保留 1 条活跃订阅且清空 pending：subs=%d pending=%d", subsLeft, pendingLeft)
	}
	if serr != nil {
		t.Fatalf("回滚后 Subscribe 应成功，实际 err=%v", serr)
	}
	if got := unsubCalls.Load(); got != 0 {
		t.Fatalf("Unsubscribe 超时退出未发起 SDK 退订，实际调用 %d 次", got)
	}
}

// TestSubscriber_Unsubscribe_TimeoutAfterCleanupCommitFailsSubscribe 钉住同一
// 竞态的另一交错（registry#439）：Subscribe 已在锁内确认 canceled 接手清理
// （SDK 退订挂起）后，认领方 Unsubscribe 的 ctx 才到期。此时认领无法回滚，
// 订阅最终被拆掉——Subscribe 必须返回非 nil 错误，不得谎报成功。满足不变式：
// 「活跃订阅 > 0」与「Subscribe 返回 nil」不可同时被违背。
func TestSubscriber_Unsubscribe_TimeoutAfterCleanupCommitFailsSubscribe(t *testing.T) {
	subEntered := make(chan struct{})
	subRelease := make(chan struct{})
	unsubEntered := make(chan struct{})
	unsubRelease := make(chan struct{})
	var unsubOnce sync.Once
	stub := &stubNamingClient{
		subscribeFunc: func(*vo.SubscribeParam) error {
			close(subEntered)
			<-subRelease
			return nil
		},
		unsubscribeFunc: func(*vo.SubscribeParam) error {
			unsubOnce.Do(func() { close(unsubEntered) })
			<-unsubRelease
			return nil
		},
	}
	s, err := NewSubscriber(stub)
	if err != nil {
		t.Fatalf("NewSubscriber: %v", err)
	}

	subDone := make(chan error, 1)
	go func() {
		subDone <- s.Subscribe(context.Background(), "svc-commit", func([]registry.Instance) {})
	}()
	<-subEntered

	uctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	unsubDone := make(chan error, 1)
	go func() { unsubDone <- s.Unsubscribe(uctx, "svc-commit") }()
	waitPendingCanceled(t, s, "svc-commit")

	// 放行 SDK Subscribe：Subscribe 读到 canceled=true 接手清理，SDK 退订挂起。
	close(subRelease)
	select {
	case <-unsubEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("Subscribe 未进入 canceled 清理分支")
	}

	// 清理已接手后退订仍挂起：此时 Unsubscribe 的 ctx 到期。
	cancel()
	select {
	case err := <-unsubDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Unsubscribe err = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Unsubscribe 未在 ctx 到期后返回")
	}

	close(unsubRelease)
	var serr error
	select {
	case serr = <-subDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Subscribe 未返回")
	}

	s.mu.Lock()
	subsLeft := len(s.subs["svc-commit"])
	pendingLeft := len(s.pending["svc-commit"])
	s.mu.Unlock()
	if subsLeft != 0 || pendingLeft != 0 {
		t.Fatalf("清理已接手后应完成拆除：subs=%d pending=%d", subsLeft, pendingLeft)
	}
	if serr == nil {
		t.Fatalf("BUG: 订阅已被拆除但 Subscribe 返回 nil（subs=%d pending=%d）", subsLeft, pendingLeft)
	}
}
