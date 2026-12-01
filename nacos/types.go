package nacos

import (
	"time"

	"github.com/oekit/registry"
)

// 首读重试的默认参数（registry/nacos）。
//
// **作用面**：配置**加载**面（[LoadAndMerge]）——启动期一次性读取并与本地
// 配置合并。**不作用于** [ConfigSource.Read]（按次读面，见该方法的说明）。
//
// 为什么默认开启：配置**首读**失败在「Nacos 开了鉴权 + ClusterIP 短暂没有
// ready 后端」时是常态而非异常——SDK 取配置前必须先 login，此刻 login
// connection refused ⇒ 拿不到 token ⇒ 后续读取一律 403「user not found」；
// 又因消费方普遍把 NotLoadCacheAtStart 设成 true（没有本地缓存兜底）⇒
// **首读失败即永久回落本地配置**：运行时真相源当场失效，而按回落配置建好的
// 客户端（S3/MinIO 等）不会随后重建。实测多个服务在启动窗口连续命中。
//
// 默认关闭等于把这个缺陷留给每一个消费方各自踩一遍——故默认重试。
const (
	// DefaultFirstReadAttempts 是配置首读的默认总尝试次数（首读失败后重试 2 次）。
	DefaultFirstReadAttempts = 3
	// DefaultFirstReadBackoff 是首读重试的默认退避基数：第 n 次尝试前睡 (n-1)×base。
	DefaultFirstReadBackoff = 2 * time.Second
)

// Bootstrap holds Nacos connection bootstrap configuration.
// Embed this in your service's config struct.
// 所有 yaml tag 统一使用 snake_case。
type Bootstrap struct {
	Addr        string `yaml:"addr"`         // host:port, e.g. nacos.enjoydream.svc.cluster.local:8848
	ContextPath string `yaml:"context_path"` // context path for reverse proxy, e.g. /nacos (default: /nacos)
	NamespaceId string `yaml:"namespace_id"` // dev / prod
	Group       string `yaml:"group"`        // DEFAULT_GROUP
	DataId      string `yaml:"data_id"`      // service config data id
	Username    string `yaml:"username"`
	Password    string `yaml:"password"`
	ServiceName string `yaml:"service_name"` // service registration name
	GrpcPort    uint64 `yaml:"grpc_port"`    // gRPC port override (for NodePort: set to container port 9848)

	// FirstReadAttempts 是配置**加载首读**（[LoadAndMerge]）的最大尝试次数。
	// 0 = 用 DefaultFirstReadAttempts（3）；负数 = 关闭重试（只读一次）。
	// ⚠️ **不作用于 [ConfigSource.Read]**——读面是按次读，失败语义归调用方
	// （见 ConfigSource.Read 的说明）。
	FirstReadAttempts int `yaml:"first_read_attempts"`
	// FirstReadBackoffSeconds 是首读重试的退避基数（秒）。
	// 0 = 用 DefaultFirstReadBackoff（2s）；第 n 次尝试前睡 (n-1)×base。
	//
	// 用秒级 int 而非 time.Duration：Bootstrap 由消费方的 yaml 直接反序列化，
	// yaml.v3 不解析 "2s" → time.Duration，秒级 int 零解析歧义。
	FirstReadBackoffSeconds int `yaml:"first_read_backoff_seconds"`
}

// FirstReadAttemptsOrDefault 返回**配置加载首读**的总尝试次数：
// 负数 = 关闭重试（1 次）；0 = 默认 DefaultFirstReadAttempts；正数 = 显式值。
func (b Bootstrap) FirstReadAttemptsOrDefault() int {
	switch {
	case b.FirstReadAttempts < 0:
		return 1
	case b.FirstReadAttempts == 0:
		return DefaultFirstReadAttempts
	default:
		return b.FirstReadAttempts
	}
}

// FirstReadBackoffOrDefault 返回**配置加载首读**重试的退避基数（非正值一律回默认）。
func (b Bootstrap) FirstReadBackoffOrDefault() time.Duration {
	if b.FirstReadBackoffSeconds <= 0 {
		return DefaultFirstReadBackoff
	}
	return time.Duration(b.FirstReadBackoffSeconds) * time.Second
}

// GroupOrDefault 返回配置分组（#51）：空值回填 [registry.DefaultGroup]——
// 文档与 yaml 注释宣称的默认此前从未被应用：GetConfig 对空 Group SDK 侧兜底
// （读路径侥幸工作），ListenConfig 则直接报错 "Group can not be empty" 且被
// 门面吞掉——热更从未注册。回填与 nacosimpl 各构造器默认同源常量（#214 收口）。
func (b Bootstrap) GroupOrDefault() string {
	if b.Group == "" {
		return registry.DefaultGroup
	}
	return b.Group
}
