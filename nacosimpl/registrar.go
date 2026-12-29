package nacos

import (
	"context"
	"errors"

	"github.com/nacos-group/nacos-sdk-go/v2/clients/naming_client"
	"github.com/nacos-group/nacos-sdk-go/v2/vo"
	"github.com/oekit/registry"
	"github.com/oekit/registry/sdbridge"
)

// errRegisterReturnedFalse 表示 Nacos SDK 注册返回 false（非 error）。
var errRegisterReturnedFalse = errors.New("nacos returned false")

// errDeregisterReturnedFalse 表示 Nacos SDK 注销返回 false（非 error）。
var errDeregisterReturnedFalse = errors.New("nacos deregister returned false")

// ErrNilClient 表示构造时传入了 nil 的 SDK client。
var ErrNilClient = errors.New("registry/nacos: client must be non-nil")

// ErrInvalidPort 表示 Register/Deregister 传入的实例端口不在合法范围
// [1, 65535] 内。
//
// #215：Instance.Port 是 int，负端口经两道前置门（sdbridge 的 ParseAddr、
// nns 的 buildInstance）本可被拦，但直用 Registrar 的调用方绕过它们后，
// uint64(inst.Port) 会静默溢出成 18446744073709551615 注册进 Nacos——
// 本地防护必须存在，不能依赖上游调用链。
//
// #251：Deregister 此前只做 uint64 转换、没有同款校验——负端口溢出后的
// 反注册请求对不上真实实例，失败后残留幽灵实例；两个入口现共用
// validateInstance。
var ErrInvalidPort = errors.New("registry/nacos: port out of range [1, 65535]")

// Registrar 实现 [registry.Registrar] 接口，基于 Nacos naming client。
//
// 实例以临时模式（Ephemeral=true，心跳维持）注册，适合 AP 场景。
// Group 和 Cluster 在构造时指定，作为该 Registrar 所有注册操作的默认值。
type Registrar struct {
	client  naming_client.INamingClient
	group   string
	cluster string
}

var _ registry.Registrar = (*Registrar)(nil)

// RegistrarOption 是 Registrar 的配置选项函数类型。
type RegistrarOption func(*Registrar)

// WithRegistrarGroup 设置注册器使用的默认服务分组。
// 默认值 [registry.DefaultGroup]。
func WithRegistrarGroup(group string) RegistrarOption {
	return func(r *Registrar) { r.group = group }
}

// WithRegistrarCluster 设置注册器使用的默认集群名称。
// 默认值空字符串（Nacos SDK 内部使用 "DEFAULT"）。
func WithRegistrarCluster(cluster string) RegistrarOption {
	return func(r *Registrar) { r.cluster = cluster }
}

// NewRegistrar 创建基于 Nacos 的服务注册器。
//
// 必须传入非 nil 的 namingClient，否则返回 ErrNilClient（typed-nil 同拒，#429）。
func NewRegistrar(client naming_client.INamingClient, opts ...RegistrarOption) (*Registrar, error) {
	if isNilInterface(client) {
		return nil, ErrNilClient
	}
	r := &Registrar{
		client: client,
		group:  registry.DefaultGroup,
	}
	for _, opt := range opts {
		opt(r)
	}
	return r, nil
}

// resolveGroupCluster 解析本次注册/反注册生效的 Group 与 Cluster：
// inst.Group / inst.Cluster 非空时覆盖 Registrar 构造时指定的默认值
// （#140：Register/Deregister 曾各写一遍逐字相同的覆盖逻辑，收敛为单源）。
func (r *Registrar) resolveGroupCluster(inst registry.Instance) (string, string) {
	groupName := r.group
	if inst.Group != "" {
		groupName = inst.Group
	}
	clusterName := r.cluster
	if inst.Cluster != "" {
		clusterName = inst.Cluster
	}
	return groupName, clusterName
}

// validateInstance 是 Register/Deregister 共用的本地前置校验（#215/#251）：
// uint64(inst.Port) 对负端口会静默溢出成 18446744073709551615，两个方向的
// SDK 调用都必须在此拦下——Register 会注册进错误端口，Deregister 会注销
// 不到真实实例并残留幽灵实例。op 只用于错误文案（register/deregister）。
func validateInstance(op string, inst registry.Instance) error {
	if inst.Port <= 0 || inst.Port > 65535 {
		return wrapErr(op, inst.Service, ErrInvalidPort)
	}
	return nil
}

// Register 将服务实例注册到 Nacos。
//
// 从 inst 读取 Service、IP、Port、Weight、Metadata。
// inst.Group / inst.Cluster 非空时覆盖 Registrar 默认值。
//
// ctx 语义（#65）：SDK API 不接收 context，无法真正中断底层调用。这里以
// 竞速方式兜底——ctx 已取消/超时时快速失败返回 ctx.Err()（不发起或不再等待
// SDK 调用）；SDK 调用若已在进行会在后台自行完成（结果丢弃）。
func (r *Registrar) Register(ctx context.Context, inst registry.Instance) error {
	// #215：端口本地防护——uint64(inst.Port) 对负端口会静默溢出成
	// 18446744073709551615（ParseAddr/buildInstance 两道前置门可被直调
	// 绕过），入口处校验而非依赖上游调用链。
	if err := validateInstance("register", inst); err != nil {
		return err
	}

	// #230：权重兜底收编单源——此前这里是第三份手写钳制
	// （weight<=0→DefaultInstanceWeight），与 sdbridge.WeightOrDefault、
	// InfoFrom 各自为政。本 Registrar 无独立的二级默认权重，defaultWeight
	// 传 0（非法）直落全局默认，行为与原手写钳制一致。
	weight := sdbridge.WeightOrDefault(inst.Weight, 0)

	groupName, clusterName := r.resolveGroupCluster(inst)

	ok, err := invokeWithCtx(ctx, func() (bool, error) {
		return r.client.RegisterInstance(vo.RegisterInstanceParam{
			Ip:          inst.IP,
			Port:        uint64(inst.Port),
			ServiceName: inst.Service,
			GroupName:   groupName,
			ClusterName: clusterName,
			Weight:      weight,
			Enable:      true,
			Healthy:     true,
			Ephemeral:   true,
			Metadata:    inst.Metadata,
		})
	})
	if err != nil {
		return wrapErr("register", inst.Service, err)
	}
	if !ok {
		return wrapErr("register", inst.Service, errRegisterReturnedFalse)
	}
	log.Info("registered", "service", inst.Service, "ip", inst.IP, "port", inst.Port, "group", groupName)
	return nil
}

// Deregister 从 Nacos 注销服务实例。
//
// inst.Group / inst.Cluster 非空时覆盖 Registrar 默认值。
//
// 端口校验与 Register 同源（#251，validateInstance）：负端口/零/超界在入口
// 即返回 ErrInvalidPort，不把 uint64 溢出值发给 Nacos。
//
// ctx 语义（#65）：与 [Registrar.Register] 相同——关停期给本调用挂
// context.WithTimeout 的超时预算会生效（ctx 到点立即返回 ctx.Err()），
// 但底层 SDK 反注册无法被中断，会在后台自行完成。Nacos 临时实例
// （Ephemeral=true）心跳停止后也会被服务端摘除，反注册是加速手段。
func (r *Registrar) Deregister(ctx context.Context, inst registry.Instance) error {
	// #251：与 Register 同款本地端口防护——此前 Deregister 直接
	// uint64(inst.Port)，负端口溢出成 18446744073709551615 发往 Nacos，
	// 反注册必然失败并残留幽灵实例。
	if err := validateInstance("deregister", inst); err != nil {
		return err
	}

	groupName, clusterName := r.resolveGroupCluster(inst)

	ok, err := invokeWithCtx(ctx, func() (bool, error) {
		return r.client.DeregisterInstance(vo.DeregisterInstanceParam{
			Ip:          inst.IP,
			Port:        uint64(inst.Port),
			ServiceName: inst.Service,
			GroupName:   groupName,
			Cluster:     clusterName,
			Ephemeral:   true,
		})
	})
	if err != nil {
		return wrapErr("deregister", inst.Service, err)
	}
	if !ok {
		return wrapErr("deregister", inst.Service, errDeregisterReturnedFalse)
	}
	log.Info("deregistered", "service", inst.Service, "ip", inst.IP, "port", inst.Port, "group", groupName)
	return nil
}
