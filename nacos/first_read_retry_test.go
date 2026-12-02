package nacos

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/nacos-group/nacos-sdk-go/v2/vo"
)

// TestBootstrap_FirstReadPolicyResolution 钉住首读重试参数的取值口径：
// 负数=关闭（1 次）、0=默认值、正数=显式值；退避基数非正一律回默认。
func TestBootstrap_FirstReadPolicyResolution(t *testing.T) {
	cases := []struct {
		name         string
		attempts     int
		backoffSecs  int
		wantAttempts int
		wantBackoff  time.Duration
	}{
		{"零值走默认", 0, 0, DefaultFirstReadAttempts, DefaultFirstReadBackoff},
		{"负数关闭重试", -1, 0, 1, DefaultFirstReadBackoff},
		{"显式次数", 5, 0, 5, DefaultFirstReadBackoff},
		{"显式退避", 0, 7, DefaultFirstReadAttempts, 7 * time.Second},
		{"负退避回默认", 0, -3, DefaultFirstReadAttempts, DefaultFirstReadBackoff},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			b := Bootstrap{FirstReadAttempts: c.attempts, FirstReadBackoffSeconds: c.backoffSecs}
			if got := b.FirstReadAttemptsOrDefault(); got != c.wantAttempts {
				t.Fatalf("attempts: got %d, want %d", got, c.wantAttempts)
			}
			if got := b.FirstReadBackoffOrDefault(); got != c.wantBackoff {
				t.Fatalf("backoff: got %v, want %v", got, c.wantBackoff)
			}
		})
	}
}

// TestLoadRemoteConfig_RetriesUntilSuccess：前两次失败、第三次成功 ⇒
// 拿到内容且无错误，调用次数 == 配置的尝试次数。
func TestLoadRemoteConfig_RetriesUntilSuccess(t *testing.T) {
	var calls int
	stub := &stubConfigClient{
		getConfigFunc: func(vo.ConfigParam) (string, error) {
			calls++
			if calls < 3 {
				return "", errors.New("connection refused")
			}
			return "n: 42\n", nil
		},
	}
	content, err := loadRemoteConfigWithBackoff(context.Background(), stub, Bootstrap{DataId: "app.yaml", Group: "G"}, 0)
	if err != nil {
		t.Fatalf("期望重试后成功，得到错误：%v", err)
	}
	if content != "n: 42\n" {
		t.Fatalf("内容不符：%q", content)
	}
	if calls != 3 {
		t.Fatalf("调用次数：got %d, want 3", calls)
	}
}

// TestLoadRemoteConfig_AllAttemptsFail：全部失败 ⇒ 返回最后一次的错误，
// 调用次数 == 尝试次数（不多不少）。
func TestLoadRemoteConfig_AllAttemptsFail(t *testing.T) {
	var calls int
	last := errors.New("boom-1")
	stub := &stubConfigClient{
		getConfigFunc: func(vo.ConfigParam) (string, error) {
			calls++
			last = errors.New("boom-" + string(rune('0'+calls)))
			return "", last
		},
	}
	_, err := loadRemoteConfigWithBackoff(context.Background(), stub, Bootstrap{DataId: "app.yaml", Group: "G", FirstReadAttempts: 2}, 0)
	if err == nil {
		t.Fatal("全部失败时必须上抛错误")
	}
	if calls != 2 {
		t.Fatalf("调用次数：got %d, want 2", calls)
	}
	if err.Error() != last.Error() {
		t.Fatalf("应返回最后一次的错误：got %q, want %q", err.Error(), last.Error())
	}
}

// TestLoadRemoteConfig_BackoffFormula 钉住退避公式「第 n 次尝试前睡
// (n-1)×base」：3 次尝试、base=20ms ⇒ 总等待 >= 0+20+40=60ms。
func TestLoadRemoteConfig_BackoffFormula(t *testing.T) {
	stub := &stubConfigClient{
		getConfigFunc: func(vo.ConfigParam) (string, error) { return "", errors.New("boom") },
	}
	base := 20 * time.Millisecond
	start := time.Now()
	_, _ = loadRemoteConfigWithBackoff(context.Background(), stub, Bootstrap{DataId: "app.yaml", Group: "G", FirstReadAttempts: 3}, base)
	elapsed := time.Since(start)
	if want := 3 * base; elapsed < want {
		t.Fatalf("总等待应 >= %v（(n-1)×base 之和），实际 %v", want, elapsed)
	}
}

// TestLoadRemoteConfig_BackoffInterruptedByCtx 是第七轮审计 Lane-4#3 的
// 回归钉：首读退避此前是裸 time.Sleep、无 ctx 中断面——调用方的取消/超时
// 预算要等睡满整段才被感知（矩阵口径 timex.SleepContext 收编，httpx#236/
// network sshx#244 先例）。首读失败后取消 ctx ⇒ 退避等待立即被打断：
// 上抛 context.Canceled、不再睡满剩余退避、也不得再发起下一次 GetConfig。
func TestLoadRemoteConfig_BackoffInterruptedByCtx(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var calls int
	stub := &stubConfigClient{
		getConfigFunc: func(vo.ConfigParam) (string, error) {
			calls++
			cancel() // 首次读失败即取消 ctx：第 2 次尝试前的退避必须被打断
			return "", errors.New("boom")
		},
	}
	base := 500 * time.Millisecond
	start := time.Now()
	_, err := loadRemoteConfigWithBackoff(ctx, stub, Bootstrap{DataId: "app.yaml", Group: "G", FirstReadAttempts: 3}, base)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("退避被 ctx 打断必须上抛 context.Canceled, got %v", err)
	}
	if elapsed := time.Since(start); elapsed >= base {
		t.Fatalf("取消后必须立即返回而非睡满退避（第 2 次尝试前应睡 %v）: elapsed=%v", base, elapsed)
	}
	if calls != 1 {
		t.Fatalf("ctx 取消后不得再发起 GetConfig, calls=%d, want 1", calls)
	}
}

// TestLoadAndMerge_FirstReadRetriesThenSucceeds：导出路径的接线断言——
// 首读失败一次后重试成功 ⇒ 远端配置合并生效。
func TestLoadAndMerge_FirstReadRetriesThenSucceeds(t *testing.T) {
	var calls int
	stub := &stubConfigClient{
		getConfigFunc: func(vo.ConfigParam) (string, error) {
			calls++
			if calls == 1 {
				return "", errors.New("login connection refused")
			}
			return "n: 7\n", nil
		},
	}
	cfg := Bootstrap{DataId: "app.yaml", Group: "G", FirstReadAttempts: 2, FirstReadBackoffSeconds: 1}
	var local hotCfg
	if err := LoadAndMerge(context.Background(), stub, cfg, &local); err != nil {
		t.Fatalf("重试后应成功，得到错误：%v", err)
	}
	if calls != 2 {
		t.Fatalf("调用次数：got %d, want 2", calls)
	}
	if local.N != 7 {
		t.Fatalf("远端配置未合并：N=%d, want 7", local.N)
	}
}

// TestLoadAndMerge_FirstReadRetryDisabled：负数 ⇒ 只读一次、不重试。
func TestLoadAndMerge_FirstReadRetryDisabled(t *testing.T) {
	var calls int
	stub := &stubConfigClient{
		getConfigFunc: func(vo.ConfigParam) (string, error) {
			calls++
			return "", errors.New("boom")
		},
	}
	cfg := Bootstrap{DataId: "app.yaml", Group: "G", FirstReadAttempts: -1}
	var local hotCfg
	if err := LoadAndMerge(context.Background(), stub, cfg, &local); err == nil {
		t.Fatal("首读失败必须上抛错误")
	}
	if calls != 1 {
		t.Fatalf("关闭重试时应只调用一次，got %d", calls)
	}
}

// TestConfigSource_Read_SingleShotNoRetry：读面是**按次读**，失败语义归调用方
// ——Read 只调一次 GetConfig，失败原样上抛（不被重试掩盖）。
//
// ⚠️ 这条用例是「读面不得隐式重试」的**判据有牙齿**的证明：若有人把读面
// 重新接回首读重试路径，本用例立即变红（calls 会变成 3、err 变成 nil）。
func TestConfigSource_Read_SingleShotNoRetry(t *testing.T) {
	var calls int
	stub := &stubConfigClient{
		getConfigFunc: func(vo.ConfigParam) (string, error) {
			calls++
			return "", errors.New("connection refused")
		},
	}
	src := NewConfigSource(stub, Bootstrap{DataId: "app.yaml", Group: "G", FirstReadAttempts: 3, FirstReadBackoffSeconds: 1})
	_, err := src.Read()
	if err == nil {
		t.Fatal("读面失败必须原样上抛（不得被重试掩盖）")
	}
	if calls != 1 {
		t.Fatalf("读面只调一次 GetConfig，got %d 次", calls)
	}
}

// TestConfigSource_Read_SuccessIsSingleShot：读成功时同样只调一次
// （读面不因「首读」概念而多发一次请求）。
func TestConfigSource_Read_SuccessIsSingleShot(t *testing.T) {
	var calls int
	stub := &stubConfigClient{
		getConfigFunc: func(vo.ConfigParam) (string, error) {
			calls++
			return "n: 9\n", nil
		},
	}
	src := NewConfigSource(stub, Bootstrap{DataId: "app.yaml", Group: "G"})
	content, err := src.Read()
	if err != nil {
		t.Fatalf("读取失败：%v", err)
	}
	if calls != 1 {
		t.Fatalf("读面只调一次 GetConfig，got %d 次", calls)
	}
	if string(content) != "n: 9\n" {
		t.Fatalf("内容不符：%q", content)
	}
}
