package nacos

import (
	"context"
	"slices"

	"github.com/nacos-group/nacos-sdk-go/v2/clients/naming_client"
	"github.com/nacos-group/nacos-sdk-go/v2/model"
	"github.com/nacos-group/nacos-sdk-go/v2/vo"
	"github.com/oekit/registry"
)

// Discoverer 实现 [registry.Discoverer] 接口，基于 Nacos naming client。
//
// 只返回健康实例（HealthyOnly=true）。
//
// 返回的 registry.Instance 会还原 Cluster（#94），但不带 Group：
// nacos-sdk-go v2 把 Group 放在 Service 层而不在 model.Instance 上，
// 拉取结果无法归属分组（Nacos provider 的 Discover 不返回 Group）。
type Discoverer struct {
	client   naming_client.INamingClient
	group    string
	clusters []string
}

var _ registry.Discoverer = (*Discoverer)(nil)

// DiscovererOption 是 Discoverer 的配置选项函数类型。
type DiscovererOption func(*Discoverer)

// WithDiscovererGroup 设置发现器使用的默认服务分组。
// 默认值 [registry.DefaultGroup]。
func WithDiscovererGroup(group string) DiscovererOption {
	return func(d *Discoverer) { d.group = group }
}

// WithDiscovererClusters 设置发现器查询的集群列表。
// 默认空（查询所有集群）。
//
// 入参深拷贝落库：持有调用方切片会被调用方后续复用/改写静默改变运行中
// 发现器的查询范围（与 WithWatchServices 同口径）。
func WithDiscovererClusters(clusters ...string) DiscovererOption {
	return func(d *Discoverer) { d.clusters = slices.Clone(clusters) }
}

// NewDiscoverer 创建基于 Nacos 的服务发现器。
//
// 必须传入非 nil 的 namingClient，否则返回 ErrNilClient（typed-nil 同拒，#429）。
func NewDiscoverer(client naming_client.INamingClient, opts ...DiscovererOption) (*Discoverer, error) {
	if isNilInterface(client) {
		return nil, ErrNilClient
	}
	d := &Discoverer{
		client: client,
		group:  registry.DefaultGroup,
	}
	for _, opt := range opts {
		opt(d)
	}
	return d, nil
}

// Discover 根据服务名称从 Nacos 拉取健康实例列表。
//
// Group 使用 Discoverer 的默认值，Clusters 使用 Discoverer 的默认值。
//
// ctx 语义（#65）：SDK API 不接收 context，无法真正中断底层调用。这里以
// 竞速方式兜底——ctx 已取消/超时时快速失败返回 ctx.Err()；SDK 调用若已在
// 进行会在后台自行完成（结果丢弃）。
func (d *Discoverer) Discover(ctx context.Context, serviceName string) ([]registry.Instance, error) {
	param := vo.SelectInstancesParam{
		ServiceName: serviceName,
		GroupName:   d.group,
		HealthyOnly: true,
	}
	if len(d.clusters) > 0 {
		param.Clusters = d.clusters
	}

	instances, err := invokeWithCtx(ctx, func() ([]model.Instance, error) {
		return d.client.SelectInstances(param)
	})
	if err != nil {
		return nil, wrapErr("discover", serviceName, err)
	}

	return toInstances(serviceName, instances), nil
}

// DiscoverAll 根据服务名称从 Nacos 拉取全部实例列表（包括不健康的实例）。
//
// Group 和 Clusters 使用 Discoverer 的默认值。
//
// ctx 语义（#65）：与 [Discoverer.Discover] 相同。
func (d *Discoverer) DiscoverAll(ctx context.Context, serviceName string) ([]registry.Instance, error) {
	param := vo.SelectAllInstancesParam{
		ServiceName: serviceName,
		GroupName:   d.group,
	}
	if len(d.clusters) > 0 {
		param.Clusters = d.clusters
	}

	instances, err := invokeWithCtx(ctx, func() ([]model.Instance, error) {
		return d.client.SelectAllInstances(param)
	})
	if err != nil {
		return nil, wrapErr("discover all", serviceName, err)
	}

	return toInstances(serviceName, instances), nil
}
