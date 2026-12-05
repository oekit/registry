package registry

import (
	"net/netip"
	"testing"

	"github.com/oekit/pkg/urlguard"
)

// R8 审计差分表：nonRoutableHost（注册面）是 urlguard.IsBlockedIP（出站面）
// 的**子集**，差异是「注册必须放行私网」与「出站还要拦可路由但不该当目标
// 的段」。本测试钉两条：
//  1. 子集不变量：nonRoutableHost(ip) ⇒ urlguard.IsBlockedIP(ip)；
//  2. 差异白名单：urlguard 拦而注册放行的网段必须恰好落在下表（新增差异
//     未入表即红——提醒两侧一起评审，而不是单侧静默漂移）。
func TestNonRoutableHost_UrlguardSubsetAndDifferences(t *testing.T) {
	// diff=registry 放行但 urlguard 阻断（有意面差，逐段列举）。
	cases := []struct {
		ip      string
		nonRout bool // registry 预期
		blocked bool // urlguard 预期
		diff    bool // 是否属白名单差异（nonRout=false && blocked=true）
	}{
		// —— 两面对齐的「不可路由」——
		{"169.254.169.254", true, true, false}, // 云元数据
		{"169.254.1.1", true, true, false},
		{"fe80::1", true, true, false},
		{"224.0.0.1", true, true, false},
		{"ff02::1", true, true, false},
		{"255.255.255.255", true, true, false},
		{"0.1.2.3", true, true, false}, // this-network
		{"::ffff:169.254.169.254", true, true, false},
		{"::ffff:255.255.255.255", true, true, false},
		{"::1", true, true, false},
		{"127.0.0.1", true, true, false}, // loopback（R8 差分测试抓到的原漏判）
		{"127.10.20.30", true, true, false},
		{"::", true, true, false}, // IPv6 未指定

		// —— 白名单差异：注册放行 / 出站阻断 ——
		{"10.1.2.3", false, true, true},        // RFC1918（VPC 内必须可拨）
		{"172.16.5.4", false, true, true},      // RFC1918
		{"192.168.1.1", false, true, true},     // RFC1918
		{"fc00::1", false, true, true},         // IPv6 ULA
		{"100.64.0.1", false, true, true},      // CGNAT
		{"192.0.2.1", false, true, true},       // TEST-NET-1
		{"198.51.100.1", false, true, true},    // TEST-NET-2
		{"203.0.113.1", false, true, true},     // TEST-NET-3
		{"198.18.0.1", false, true, true},      // 基准测试段
		{"240.0.0.1", false, true, true},       // 240/4 保留
		{"192.0.0.8", false, true, true},       // IETF 协议指定
		{"2001:db8::1", false, true, true},     // 文档段
		{"::ffff:10.0.0.1", false, true, true}, // mapped 私网

		// —— 两面都放行的公网 ——
		{"8.8.8.8", false, false, false},
		{"1.1.1.1", false, false, false},
		{"2606:4700:4700::1111", false, false, false},
	}

	for _, c := range cases {
		addr, err := netip.ParseAddr(c.ip)
		if err != nil {
			t.Fatalf("解析 %q: %v", c.ip, err)
		}
		gotRout := nonRoutableHost(addr)
		gotBlocked := urlguard.IsBlockedIP(addr.AsSlice())

		if gotRout != c.nonRout {
			t.Errorf("%s: nonRoutableHost=%v, want %v", c.ip, gotRout, c.nonRout)
		}
		if gotBlocked != c.blocked {
			t.Errorf("%s: urlguard.IsBlockedIP=%v, want %v", c.ip, gotBlocked, c.blocked)
		}
		// 不变量：注册面判不可路由 ⇒ 出站面必拦。
		if gotRout && !gotBlocked {
			t.Errorf("%s: 子集不变量破坏——注册判不可路由但 urlguard 放行", c.ip)
		}
		// 差异必须恰在白名单（两函数结论不同即 diff）。
		gotDiff := !gotRout && gotBlocked
		if gotDiff != c.diff {
			t.Errorf("%s: 差异形态不在白名单（gotDiff=%v want %v）——新增面差请两侧一起评审后更新本表", c.ip, gotDiff, c.diff)
		}
	}
}
