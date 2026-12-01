package registry

import (
	"context"
	"maps"
	"net"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/oekit/pkg/errors"
)

// ErrNoInstances 表示服务发现未找到任何实例。
var ErrNoInstances = errors.New("registry: no instances found")

// 默认值常量单源收口（#214）：此前 "DEFAULT_GROUP" 字面量散落 nacosimpl
// 三个构造器与 nacos.Bootstrap.GroupOrDefault（nns 仓另有两处），默认权重
// 10 散落 Apply 与 Nacos Register 的钳制——彼此靠注释互指对齐，改一处漏
// 一处的漂移风险长期存在。空分组曾两度静默失效：#51（ListenConfig 对空
// Group 直接报错且被门面吞掉，热更从未注册）、#209（同类问题在 nns 侧
// 复现）——默认值必须与 SDK 调用点同源，不靠文字对齐。
const (
	// DefaultGroup 是注册中心的默认分组名（Nacos 的 "DEFAULT_GROUP"）。
	// Nacos 实现与配置源对空 Group 的回填一律引用本常量。
	DefaultGroup = "DEFAULT_GROUP"

	// DefaultInstanceWeight 是实例权重的默认值。
	// [Apply] 的 RegisterOption 默认值与各实现对 Weight<=0 的钳制同源。
	DefaultInstanceWeight float64 = 10
)

// Instance 表示注册中心中的一个服务实例，与具体 provider 无关。
type Instance struct {
	// Service 是服务名称。
	Service string
	// IP 是实例的 IP 地址。
	IP string
	// Port 是实例的端口。
	Port int
	// Weight 是实例的权重，用于加权负载均衡。
	Weight float64
	// Metadata 是实例的元数据，可携带版本、颜色、区域等信息。
	Metadata map[string]string
	// Group 是分组名称。空值时使用 Registrar 的默认 Group。
	Group string
	// Cluster 是集群名称。空值时使用 Registrar 的默认 Cluster。
	Cluster string
}

// Addr 返回实例的地址字符串，格式为 "IP:Port"。
func (i Instance) Addr() string {
	return net.JoinHostPort(i.IP, strconv.Itoa(i.Port))
}

// Registrar 提供服务实例的注册和注销能力。
type Registrar interface {
	// Register 将服务实例注册到注册中心。
	Register(ctx context.Context, inst Instance) error
	// Deregister 从注册中心注销服务实例。
	Deregister(ctx context.Context, inst Instance) error
}

// Discoverer 提供服务实例的拉取发现能力。
type Discoverer interface {
	// Discover 根据服务名称返回健康实例列表。
	Discover(ctx context.Context, serviceName string) ([]Instance, error)

	// DiscoverAll 根据服务名称返回全部实例列表（包括不健康的实例）。
	// 用于调试、监控等场景；生产调用应优先使用 Discover。
	DiscoverAll(ctx context.Context, serviceName string) ([]Instance, error)
}

// Subscriber 提供服务实例变更的订阅推送能力。
//
// 实现契约：cb 由实现侧在 SDK 的推送 goroutine 上调用，实现必须就地
// 隔离 cb 的 panic（recover 后转错误日志/错误面），不得让消费方回调的
// 异常沿 SDK 内部派发链（通常全程无 recover）上抛打死宿主进程——一个
// 服务不稳定的消费代码不能拖崩同进程其他订阅（#96）。
type Subscriber interface {
	// Subscribe 订阅指定服务的实例变更，当实例列表变化时回调 cb。
	Subscribe(ctx context.Context, serviceName string, cb func([]Instance)) error
	// Unsubscribe 取消订阅指定服务的实例变更。
	Unsubscribe(ctx context.Context, serviceName string) error
}

// RegisterOption 是服务注册的可选配置，与具体 provider 无关。
//
// 各 provider 实现会将这些字段映射到自身 SDK 的参数。
// 如果某个字段在目标 provider 中不存在，实现应安全地忽略它。
type RegisterOption struct {
	// Weight 是实例权重，默认 [DefaultInstanceWeight]。
	Weight float64
	// Metadata 是实例元数据。
	Metadata map[string]string
	// Cluster 是集群名称（部分 provider 支持）。
	Cluster string
	// Group 是分组名称（部分 provider 支持）。
	Group string
}

// RegisterOptionFunc 是配置 RegisterOption 的函数选项类型。
type RegisterOptionFunc func(*RegisterOption)

// Apply 将多个选项函数应用到一个新的 RegisterOption 上，返回最终配置。
//
// 用法：
//
//	opt := Apply(registry.WithWeight(20), registry.WithMetadata(meta))
func Apply(opts ...RegisterOptionFunc) *RegisterOption {
	o := &RegisterOption{
		Weight: DefaultInstanceWeight,
	}
	for _, fn := range opts {
		if fn != nil {
			fn(o)
		}
	}
	return o
}

// WithWeight 设置服务实例的权重。
func WithWeight(weight float64) RegisterOptionFunc {
	return func(o *RegisterOption) { o.Weight = weight }
}

// WithMetadata 设置服务实例的元数据。
//
// 多次调用会合并而非覆盖。
func WithMetadata(metadata map[string]string) RegisterOptionFunc {
	return func(o *RegisterOption) {
		if o.Metadata == nil {
			o.Metadata = make(map[string]string)
		}
		for k, v := range metadata {
			o.Metadata[k] = v
		}
	}
}

// WithCluster 设置服务实例所属的集群名称。
func WithCluster(cluster string) RegisterOptionFunc {
	return func(o *RegisterOption) { o.Cluster = cluster }
}

// WithGroup 设置服务实例所属的分组名称。
func WithGroup(group string) RegisterOptionFunc {
	return func(o *RegisterOption) { o.Group = group }
}

// InfoFrom 从通用字段构造 [Instance]，内部调用 [ParseAddr] 解析地址。
//
// name 是服务名称，addr 是注册地址（如 *net.TCPAddr），
// weight 是实例权重（<=0 时使用 defaultWeight），tags 是元数据。
// defaultWeight 用于 weight<=0 的回退值。
//
// 权重兜底链三级恒正（#230）：weight<=0 → defaultWeight，defaultWeight 也
// 非法（<=0）时兜底 [DefaultInstanceWeight]——与读侧 sdbridge.WeightOrDefault
// 同口径（sdbridge 反向依赖本包，import 成环，此处同口径内联而非委托）。
// 此前第二级之后无兜底，defaultWeight 非法时会把 Weight<=0 的实例写出
// SPI，只有 Nacos 路径靠 nacosimpl 注册时的手写钳制救下，registrymocks/
// 未来 etcd 实现无此保证——防线不能靠副本互救。
func InfoFrom(name string, addr net.Addr, weight, defaultWeight int, tags map[string]string) (Instance, error) {
	if name == "" {
		return Instance{}, errors.New("registry: service name is empty")
	}
	ip, port, err := ParseAddr(addr)
	if err != nil {
		return Instance{}, err
	}
	w := weight
	if w <= 0 {
		w = defaultWeight
	}
	if w <= 0 {
		w = int(DefaultInstanceWeight)
	}
	return Instance{
		Service:  name,
		IP:       ip,
		Port:     port,
		Weight:   float64(w),
		Metadata: tags,
	}, nil
}

// EncodeTargetTags 将 host 和 tags 编码为确定性的缓存 key。
// tags 的 key 按字典序排序，确保相同 tags 产生相同结果（Go map 迭代顺序不确定）。
// 当 tags 为空时直接返回 host。
//
// tag 的 key 与 value 均经 [url.QueryEscape] 转义（#63）：此前值原样拼接，
// 值里含 ?/&/= 时两个不同的 (host, tags) 组合会编码出同一个 key——
// 如 ("h", {"a": "b?c=d"}) 与 ("h?a=b", {"c": "d"}) 都得到 "h?a=b?c=d"——
// 碰撞的两个目标共享缓存条目，服务发现路由错乱且无任何报错。
// 转义后分隔符只由编码器产生，key 对 (host, tags) 单射。
//
// 注意 host 本身不转义：消费方（如 sdbridge.ServiceNameFromDesc）按
// 「首个 ? 之前是服务名」的规则解码，host 含 ? 时该语义本就二义，
// 服务名不应包含 ?、&、=。
func EncodeTargetTags(host string, tags map[string]string) string {
	if len(tags) == 0 {
		return host
	}
	keys := slices.Sorted(maps.Keys(tags))

	var sb strings.Builder
	sb.WriteString(host)
	sb.WriteString("?")
	for i, k := range keys {
		if i > 0 {
			sb.WriteString("&")
		}
		sb.WriteString(url.QueryEscape(k))
		sb.WriteString("=")
		sb.WriteString(url.QueryEscape(tags[k]))
	}
	return sb.String()
}

// 说明：Kitex/Hertz 的实例类型转换函数（原 InstancesToKitex/InstancesToHertz）
// 已迁至 kitex 仓的 kitex/registry 与 hertz 仓的 hertz/registry 包——
// 本包是 provider 无关的 SPI，不得 import 任何具体框架（oekit 平台契约 github.com/oekit/oekit.github.io/blob/main/docs/PLATFORM_CONTRACT.md）。

// CloneInstances 深拷贝实例列表（含每项的 Metadata map）——实例快照契约的
// 对账基础：缓存/回调/扇出各消费方拿到的是互不共享的副本，改写一方不会
// 串味。nil 输入返回 nil；元素内 nil Metadata 保持 nil（不产生空 map）。
//
// 单源说明：nns/client（copyInstances）与 instancewatcher（deepCopyInstances）
// 曾各持一份逐字等价实现——同一 SPI 类型的深拷贝漂移会直接破坏快照契约的
// 对账口径（两仓同处「订阅方拿到一致实例视图」的职责面），收编到 SPI 所在仓
// 一处（消费方随各自地板波迁移）。
func CloneInstances(instances []Instance) []Instance {
	if instances == nil {
		return nil
	}
	out := make([]Instance, len(instances))
	copy(out, instances)
	for i := range out {
		if out[i].Metadata != nil {
			meta := make(map[string]string, len(out[i].Metadata))
			for k, v := range out[i].Metadata {
				meta[k] = v
			}
			out[i].Metadata = meta
		}
	}
	return out
}
