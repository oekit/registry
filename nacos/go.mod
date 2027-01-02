module github.com/oekit/registry/nacos

go 1.26.0

// 嵌套模块：Nacos 配置源 / 客户端封装 + nacosimpl 子包（基于 nacos-sdk 的
// 注册发现实现：Discoverer / ConfigStore / Registrar / Subscriber）。
//
// 模块内包：根包 = Nacos 配置源 / 客户端门面；nacos/nacosimpl 子包 = SPI 实现
// （2027-01 自独立嵌套模块 github.com/oekit/registry/nacosimpl 并回，#456；
// 旧模块冻结在 v0.3.10，import 路径改为 github.com/oekit/registry/nacos/nacosimpl）。
//
// 为什么要独立成模块（实测）：nacos-sdk-go/v2 单独引入即拖进 63 个第三方模块。
// 留在 registry 根模块里时，**只想要注册发现接口**的消费方（不想用 Nacos 的
// 人）也会被连带拖进去——这与矩阵「按需取用」的承诺冲突。
//
// 嵌套模块的职责是**依赖隔离**，不是目录组织：父仓 registry 保持零 nacos-sdk。
// 隔离方向是「父←子」：只 import 父仓的消费者不会拉进本模块的重依赖。
require (
	github.com/nacos-group/nacos-sdk-go/v2 v2.3.6
	github.com/oekit/core v0.26.0
	github.com/oekit/logx v0.20.2
	github.com/oekit/pkg v0.95.2
	gopkg.in/yaml.v3 v3.0.1
)

require (
	github.com/oekit/concurrency v0.56.0
	github.com/oekit/registry v0.12.4
)

require (
	github.com/alibabacloud-go/alibabacloud-gateway-pop v0.1.8 // indirect
	github.com/alibabacloud-go/alibabacloud-gateway-spi v0.0.5 // indirect
	github.com/alibabacloud-go/darabonba-array v0.1.0 // indirect
	github.com/alibabacloud-go/darabonba-encode-util v0.0.2 // indirect
	github.com/alibabacloud-go/darabonba-map v0.0.2 // indirect
	github.com/alibabacloud-go/darabonba-openapi/v2 v2.2.7 // indirect
	github.com/alibabacloud-go/darabonba-string v1.0.2 // indirect
	github.com/alibabacloud-go/debug v1.0.1 // indirect
	github.com/alibabacloud-go/kms-20160120/v3 v3.4.0 // indirect
	github.com/alibabacloud-go/openapi-util v0.1.2 // indirect
	github.com/alibabacloud-go/tea v1.5.4 // indirect
	github.com/alibabacloud-go/tea-utils/v2 v2.0.10 // indirect
	github.com/aliyun/alibaba-cloud-sdk-go v1.63.107 // indirect
	github.com/aliyun/alibabacloud-dkms-gcs-go-sdk v0.5.1 // indirect
	github.com/aliyun/alibabacloud-dkms-transfer-go-sdk v0.1.9 // indirect
	github.com/aliyun/aliyun-secretsmanager-client-go v1.1.5 // indirect
	github.com/aliyun/credentials-go v1.4.15 // indirect
	github.com/beorn7/perks v1.0.1 // indirect
	github.com/buger/jsonparser v1.7.0 // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/clbanning/mxj/v2 v2.7.0 // indirect
	github.com/deckarep/golang-set v1.8.0 // indirect
	github.com/golang/mock v1.6.0 // indirect
	github.com/golang/protobuf v1.5.4 // indirect
	github.com/gorilla/websocket v1.5.3 // indirect
	github.com/jmespath/go-jmespath v0.4.0 // indirect
	github.com/json-iterator/go v1.1.12 // indirect
	github.com/modern-go/concurrent v0.0.0-20180306012644-bacd9c7ef1dd // indirect
	github.com/modern-go/reflect2 v1.0.2 // indirect
	github.com/munnerz/goautoneg v0.0.0-20191010083416-a7dc8b61c822 // indirect
	github.com/opentracing/opentracing-go v1.2.1-0.20220228012449-10b1cf09e00b // indirect
	github.com/orcaman/concurrent-map v1.0.0 // indirect
	github.com/pandatix/go-abnf v0.5.5 // indirect
	github.com/pkg/errors v0.9.1 // indirect
	github.com/prometheus/client_golang v1.25.0 // indirect
	github.com/prometheus/client_model v0.6.3 // indirect
	github.com/prometheus/common v0.74.0 // indirect
	github.com/prometheus/procfs v0.23.0 // indirect
	github.com/tjfoc/gmsm v1.4.1 // indirect
	go.uber.org/atomic v1.12.0 // indirect
	go.uber.org/multierr v1.11.0 // indirect
	go.uber.org/zap v1.28.0 // indirect
	golang.org/x/crypto v0.62.0 // indirect
	golang.org/x/net v0.65.0 // indirect
	golang.org/x/sync v0.25.0 // indirect
	golang.org/x/sys v0.51.0 // indirect
	golang.org/x/text v0.45.0 // indirect
	golang.org/x/time v0.16.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20261214173527-5f09e1c32006 // indirect
	google.golang.org/grpc v1.86.0 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
	gopkg.in/ini.v1 v1.68.0 // indirect
	gopkg.in/natefinch/lumberjack.v2 v2.2.1 // indirect
)

replace github.com/oekit/registry => ../
