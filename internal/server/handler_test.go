package server

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rockswang/workbuddy-wild/internal/auth"
	"github.com/rockswang/workbuddy-wild/internal/pool"
	"github.com/rockswang/workbuddy-wild/internal/provider"
	"github.com/rockswang/workbuddy-wild/internal/traework"
	"github.com/rockswang/workbuddy-wild/internal/upstream"
)

const sseOK = "data: {\"id\":\"chatcmpl-1\",\"object\":\"chat.completion.chunk\",\"created\":1753600000,\"model\":\"glm-5.2\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"你好\"}}]}\n\n" +
	"data: {\"id\":\"chatcmpl-1\",\"object\":\"chat.completion.chunk\",\"created\":1753600000,\"model\":\"glm-5.2\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":1,\"total_tokens\":2}}\n\n" +
	"data: [DONE]\n\n"

// traeTestChatRequestModel 解出 traework 聊天请求的 model（兼容旧明文 / 新 agent-v3 加密体）。
func traeTestChatRequestModel(r *http.Request) string {
	b, _ := io.ReadAll(r.Body)
	var obj map[string]any
	if strings.HasSuffix(r.URL.Path, traework.EpAgentV3Task) {
		plain, err := traework.UnsealAgentV3(string(b), r.Header.Get("X-Request-Pin"), r.Header.Get("X-Requested-At"))
		if err == nil {
			_ = json.Unmarshal(plain, &obj)
		}
	} else {
		_ = json.Unmarshal(b, &obj)
	}
	m, _ := obj["model"].(string)
	if m == "" {
		m, _ = obj["model_name"].(string)
	}
	return m
}

// newFakeUpstream 返回一个 ChatStream 走 fake 的 upstream.Client。
// fake 依据 Authorization 头决定行为。
func newFakeUpstream(t *testing.T, behavior func(auth string) (status int, body string, isStream bool)) *upstream.Client {
	t.Helper()
	return &upstream.Client{
		HTTP: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			authz := r.Header.Get("Authorization")
			status, body, isStream := behavior(authz)
			ct := "application/json"
			if isStream {
				ct = "text/event-stream"
			}
			return &http.Response{
				StatusCode: status,
				Header:     http.Header{"Content-Type": []string{ct}},
				Body:       io.NopCloser(strings.NewReader(body)),
			}, nil
		})},
		ChatBaseCN:      "https://fake.example",
		BillingBaseCN:   "https://fake.example",
		ChatBaseGlobal:  "https://fake.example",
		BillingBaseGlob: "https://fake.example",
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func testPoolWith(auths ...*auth.Auth) *pool.Pool {
	p := pool.New("")
	for _, a := range auths {
		p.Add(a)
		p.SetCredits(a.UID, 1000)
	}
	return p
}

func TestChatNonStreamAggregates(t *testing.T) {
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		if authz != "Bearer at1" {
			t.Errorf("auth=%q", authz)
		}
		return 200, sseOK, true
	})
	h := NewHandler(Config{
		Pool:     testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999}),
		Upstream: up,
	})
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"workbuddy/glm-5.2","messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	var resp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("resp not json: %v body=%s", err, rec.Body)
	}
	if resp["object"] != "chat.completion" {
		t.Errorf("object=%v", resp["object"])
	}
	msg := resp["choices"].([]any)[0].(map[string]any)["message"].(map[string]any)
	if msg["content"] != "你好" {
		t.Errorf("content=%q", msg["content"])
	}
}

func TestChatStreamPassthrough(t *testing.T) {
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		return 200, sseOK, true
	})
	h := NewHandler(Config{
		Pool:     testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999}),
		Upstream: up,
	})
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"workbuddy/glm-5.2","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("code=%d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "text/event-stream") {
		t.Errorf("ct=%q", ct)
	}
	body := rec.Body.String()
	if !strings.Contains(body, "你好") || !strings.Contains(body, "data: [DONE]") {
		t.Errorf("body=%q", body)
	}
}

func TestChatRotatesOnHardCredit(t *testing.T) {
	calls := map[string]int{}
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		calls[authz]++
		if authz == "Bearer at-bad" {
			return 402, `{"code":1,"msg":"余额不足"}`, false
		}
		return 200, sseOK, true
	})
	p := testPoolWith(
		&auth.Auth{UID: "bad", AccessToken: "at-bad", ExpiresAt: 9999999999},
		&auth.Auth{UID: "good", AccessToken: "at-good", ExpiresAt: 9999999999},
	)
	// 让 bad 积分更高被先选中
	p.SetCredits("bad", 2000)
	p.SetCredits("good", 1000)
	h := NewHandler(Config{Pool: p, Upstream: up, HardCooldown: time.Hour, SoftCooldown: time.Minute, ErrThreshold: 3, ErrCooldown: 10 * time.Minute})
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"workbuddy/glm-5.2","messages":[]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	if calls["Bearer at-bad"] != 1 || calls["Bearer at-good"] != 1 {
		t.Errorf("calls=%v", calls)
	}
	st, _ := p.Status("bad")
	if !st.Cooling || st.Reason == "" {
		t.Errorf("bad account should be cooling: %+v", st)
	}
}

func TestChatAllUnavailableReturns503(t *testing.T) {
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		return 402, `{"code":1,"msg":"余额不足"}`, false
	})
	h := NewHandler(Config{
		Pool:     testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999}),
		Upstream: up,
	})
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"workbuddy/glm-5.2","messages":[]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 503 {
		t.Errorf("code=%d body=%s", rec.Code, rec.Body)
	}
	var e map[string]any
	json.Unmarshal(rec.Body.Bytes(), &e)
	if e["error"] == nil {
		t.Errorf("want error envelope: %s", rec.Body)
	}
}

func TestChatSessionDeadDisables(t *testing.T) {
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		return 401, `{"code":12153,"msg":"Offline user session not found"}`, false
	})
	p := testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999})
	h := NewHandler(Config{Pool: p, Upstream: up})
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"workbuddy/glm-5.2","messages":[]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 503 {
		t.Errorf("code=%d", rec.Code)
	}
	st, _ := p.Status("u1")
	if !st.Disabled {
		t.Errorf("account should be disabled: %+v", st)
	}
}

func TestModelsEndpoint(t *testing.T) {
	h := NewHandler(Config{Pool: testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at", ExpiresAt: 9999999999}), Upstream: upstream.New()})
	req := httptest.NewRequest("GET", "/v1/models", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("code=%d", rec.Code)
	}
	var resp map[string]any
	json.Unmarshal(rec.Body.Bytes(), &resp)
	if resp["object"] != "list" {
		t.Errorf("object=%v", resp["object"])
	}
	data := resp["data"].([]any)
	if len(data) < 5 {
		t.Errorf("models count=%d", len(data))
	}
	found := false
	for _, m := range data {
		if m.(map[string]any)["id"] == "workbuddy/glm-5.2" {
			found = true
		}
	}
	if !found {
		t.Error("workbuddy/glm-5.2 missing")
	}
}

func TestModelsDynamic(t *testing.T) {
	// 清缓存
	dynamicModelsCache.Lock()
	dynamicModelsCache.ids = nil
	dynamicModelsCache.fetched = time.Time{}
	dynamicModelsCache.lastFail = time.Time{}
	dynamicModelsCache.Unlock()

	// 假上游返回动态模型（含 agents + maxInputTokens/maxOutputTokens）
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		return 200, `{"code":0,"data":{"models":[{"id":"dyn-model-a","maxInputTokens":65536,"maxOutputTokens":8192},{"id":"dyn-model-b","maxInputTokens":131072,"maxOutputTokens":16384},{"id":"glm-9.9","maxInputTokens":262144,"maxOutputTokens":32768}],"agents":[{"name":"cli","models":["dyn-model-a","dyn-model-b","glm-9.9"]}]}}`, false
	})
	p := testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999})
	h := NewHandler(Config{Pool: p, Upstream: up})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/v1/models", nil))
	if rec.Code != 200 {
		t.Fatalf("code=%d", rec.Code)
	}
	var resp map[string]any
	json.Unmarshal(rec.Body.Bytes(), &resp)
	data := resp["data"].([]any)
	// 3 个动态模型 + 2 个合成模型（auto-free / auto-nofree）。
	if len(data) != 5 {
		t.Fatalf("want 3 dynamic + 2 synthetic models, got %d: %v", len(data), data)
	}
	ids := map[string]bool{}
	for _, m := range data {
		ids[m.(map[string]any)["id"].(string)] = true
	}
	if !ids["workbuddy/dyn-model-a"] || !ids["workbuddy/glm-9.9"] {
		t.Errorf("dynamic ids missing: %v", ids)
	}
	if !ids["auto-free"] || !ids["auto-nofree"] {
		t.Errorf("synthetic auto models missing: %v", ids)
	}

	// 断言字段映射：maxInputTokens → context_length，maxOutputTokens → max_output_tokens
	for _, m := range data {
		mm := m.(map[string]any)
		switch mm["id"] {
		case "workbuddy/dyn-model-a":
			if mm["context_length"].(float64) != 65536 {
				t.Errorf("dyn-model-a context_length=%v want 65536", mm["context_length"])
			}
			if mm["max_output_tokens"].(float64) != 8192 {
				t.Errorf("dyn-model-a max_output_tokens=%v want 8192", mm["max_output_tokens"])
			}
		case "workbuddy/glm-9.9":
			if mm["context_length"].(float64) != 262144 {
				t.Errorf("glm-9.9 context_length=%v want 262144", mm["context_length"])
			}
			if mm["max_output_tokens"].(float64) != 32768 {
				t.Errorf("glm-9.9 max_output_tokens=%v want 32768", mm["max_output_tokens"])
			}
		}
	}

	// 第二次调用走缓存（把上游关掉也成功）
	dynamicModelsCache.RLock()
	cached := len(dynamicModelsCache.ids)
	dynamicModelsCache.RUnlock()
	if cached != 3 {
		t.Errorf("cache not populated: %d", cached)
	}
}

// TestModelsExposesCreditMultiplier 锁定 /v1/models 对倍率三态的处理：
//   - 有明确倍率（含 0 = 免费）→ 输出 credit_multiplier
//   - 上游没给 / 解析失败（未知）→ 不输出该字段（与"免费 0"严格区分）
func TestModelsExposesCreditMultiplier(t *testing.T) {
	dynamicModelsCache.Lock()
	dynamicModelsCache.ids = nil
	dynamicModelsCache.fetched = time.Time{}
	dynamicModelsCache.lastFail = time.Time{}
	dynamicModelsCache.Unlock()

	body := `{"code":0,"data":{"models":[
		{"id":"glm-5.2","maxInputTokens":131072,"credits":"x0.79 credits"},
		{"id":"hy3","maxInputTokens":65536,"credits":"x0.00 credits"},
		{"id":"bogus","maxInputTokens":65536,"credits":"free"},
		{"id":"auto","maxInputTokens":256000}
	],"agents":[{"name":"cli","models":["glm-5.2","hy3","bogus","auto"]}]}}`
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		return 200, body, false
	})
	p := testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999})
	h := NewHandler(Config{Pool: p, Upstream: up})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/v1/models", nil))
	if rec.Code != 200 {
		t.Fatalf("code=%d", rec.Code)
	}
	var resp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("resp not json: %v", err)
	}
	data := resp["data"].([]any)
	byID := map[string]map[string]any{}
	for _, m := range data {
		mm := m.(map[string]any)
		byID[mm["id"].(string)] = mm
	}
	// 正常倍率
	cm, ok := byID["workbuddy/glm-5.2"]["credit_multiplier"].(float64)
	if !ok || cm != 0.79 {
		t.Errorf("glm-5.2 credit_multiplier=%v want 0.79", byID["workbuddy/glm-5.2"]["credit_multiplier"])
	}
	// ★ 真正的 0 倍率（免费）必须输出 0，不能被当成"未知"省略
	cm0, ok0 := byID["workbuddy/hy3"]["credit_multiplier"].(float64)
	if !ok0 || cm0 != 0 {
		t.Errorf("hy3(x0.00) 是真正免费 0 倍率，应输出 credit_multiplier=0，实际=%v", byID["workbuddy/hy3"]["credit_multiplier"])
	}
	// 解析失败 / 上游没给 → 未知，不输出该字段
	if _, ok := byID["workbuddy/bogus"]["credit_multiplier"]; ok {
		t.Errorf("credits 解析失败不应输出 credit_multiplier: %v", byID["workbuddy/bogus"])
	}
	if _, ok := byID["workbuddy/auto"]["credit_multiplier"]; ok {
		t.Errorf("无 credits 字段不应输出 credit_multiplier: %v", byID["workbuddy/auto"])
	}
}

func TestModelsDynamicFallsBackToStatic(t *testing.T) {
	// 清缓存
	dynamicModelsCache.Lock()
	dynamicModelsCache.ids = nil
	dynamicModelsCache.fetched = time.Time{}
	dynamicModelsCache.lastFail = time.Time{}
	dynamicModelsCache.Unlock()

	// 假上游 500
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		return 500, `boom`, false
	})
	p := testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999})
	h := NewHandler(Config{Pool: p, Upstream: up})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/v1/models", nil))
	if rec.Code != 200 {
		t.Fatalf("code=%d", rec.Code)
	}
	var resp map[string]any
	json.Unmarshal(rec.Body.Bytes(), &resp)
	data := resp["data"].([]any)
	// 回退静态表（≥5 个）
	if len(data) < 5 {
		t.Errorf("static fallback failed: %d", len(data))
	}
}

func TestModelsNegativeCacheOnFetchFailure(t *testing.T) {
	// 清缓存
	dynamicModelsCache.Lock()
	dynamicModelsCache.ids = nil
	dynamicModelsCache.fetched = time.Time{}
	dynamicModelsCache.lastFail = time.Time{}
	dynamicModelsCache.Unlock()

	var calls int
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		calls++
		return 500, `boom`, false
	})
	p := testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999})
	h := NewHandler(Config{Pool: p, Upstream: up})

	// 连续 3 次请求，上游持续 500 → 只应触发 1 次 fetch（负缓存生效），
	// 其余走静态 fallback（仍返回 200）。
	for i := 0; i < 3; i++ {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest("GET", "/v1/models", nil))
		if rec.Code != 200 {
			t.Fatalf("req %d: code=%d body=%s", i, rec.Code, rec.Body)
		}
	}
	if calls != 1 {
		t.Errorf("want 1 fetch, got %d", calls)
	}

	// 冷却期结束（把失败时间戳拨回 10 分钟前）→ 应重新 fetch。
	dynamicModelsCache.Lock()
	dynamicModelsCache.lastFail = time.Now().Add(-10 * time.Minute)
	dynamicModelsCache.Unlock()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/v1/models", nil))
	if rec.Code != 200 {
		t.Fatalf("after cooldown: code=%d", rec.Code)
	}
	if calls != 2 {
		t.Errorf("want 2 fetch after cooldown, got %d", calls)
	}
}

func TestAPIKeyAuth(t *testing.T) {
	h := NewHandler(Config{
		Pool:     testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at", ExpiresAt: 9999999999}),
		Upstream: upstream.New(),
		APIKey:   "secret",
	})
	// 无 key
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 401 {
		t.Errorf("no key: code=%d", rec.Code)
	}
	// 错 key
	req = httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("Authorization", "Bearer wrong")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 401 {
		t.Errorf("wrong key: code=%d", rec.Code)
	}
	// 对 key（请求会继续打到上游，但此处上游 client 会失败 —— 只要不是 401 就行）
	req = httptest.NewRequest("GET", "/v1/models", nil)
	req.Header.Set("Authorization", "Bearer secret")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Errorf("right key: code=%d", rec.Code)
	}
}

func TestStatusEndpoint(t *testing.T) {
	p := testPoolWith(&auth.Auth{UID: "u1", Nickname: "nick", AccessToken: "at", ExpiresAt: 9999999999})
	p.SetCredits("u1", 42)
	h := NewHandler(Config{Pool: p, Upstream: upstream.New()})
	req := httptest.NewRequest("GET", "/status", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("code=%d", rec.Code)
	}
	body := rec.Body.String()
	if !strings.Contains(body, `"uid":"u1"`) || !strings.Contains(body, `"credits":42`) {
		t.Errorf("body=%s", body)
	}
	if strings.Contains(body, "AccessToken") || strings.Contains(body, `"at"`) {
		t.Error("token leaked in status output")
	}
}

func TestHealthz(t *testing.T) {
	h := NewHandler(Config{Pool: pool.New(""), Upstream: upstream.New()})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/healthz", nil))
	if rec.Code != 200 {
		t.Errorf("code=%d", rec.Code)
	}
}

func TestStatusRequiresAuth(t *testing.T) {
	p := testPoolWith(&auth.Auth{UID: "u1", Nickname: "nick", AccessToken: "at", ExpiresAt: 9999999999})
	h := NewHandler(Config{Pool: p, Upstream: upstream.New(), APIKey: "secret"})

	// 无 token → 401
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/status", nil))
	if rec.Code != 401 {
		t.Errorf("no token: code=%d", rec.Code)
	}

	// 带 token → 200
	rec = httptest.NewRecorder()
	req := httptest.NewRequest("GET", "/status", nil)
	req.Header.Set("Authorization", "Bearer secret")
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Errorf("with token: code=%d", rec.Code)
	}

	// /healthz 无鉴权仍 200
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/healthz", nil))
	if rec.Code != 200 {
		t.Errorf("healthz: code=%d", rec.Code)
	}
}

// ---- 模型名备注（annotation）支持 ----
//
// 需求：允许在模型名后追加人类可读的备注，便于在客户端里区分同名模型，
// 例如 workbuddy/deepseek-v4-flash（倍率0.11x）。
// 备注必须在下发上游前被剥离，且不影响前缀路由。

func TestStripModelAnnotation(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		// 需求里举的例子
		{"deepseek-v4-flash（倍率0.11x）", "deepseek-v4-flash"},
		// 各种括号（全角/半角/方/引号）
		{"deepseek-v4-flash(rate 0.11x)", "deepseek-v4-flash"},
		{"glm-5.2【便宜】", "glm-5.2"},
		{"glm-5.2[cheap]", "glm-5.2"},
		{"glm-5.2「备用」", "glm-5.2"},
		// 多段备注一次剥净（取第一个起始符之前）
		{"glm-5.2（倍率0.11x）(备用)", "glm-5.2"},
		// 备注在中间也剥（从第一个起始符切开）
		{"kimi-k2.7（a）extra", "kimi-k2.7"},
		// 无备注：原样返回
		{"deepseek-v4-flash", "deepseek-v4-flash"},
		// 前后空白应清理
		{"  glm-5.2  ", "glm-5.2"},
		// 只有备注（没写模型名）：原样返回，交由上层报错，不能变空串
		{"（倍率0.11x）", "（倍率0.11x）"},
		// 模型名本身含连字符/点/数字，不受影响
		{"Doubao-Seed-2.1-Pro（贵）", "Doubao-Seed-2.1-Pro"},
		{"kimi-k2.7-code（code专用）", "kimi-k2.7-code"},
	}
	for _, c := range cases {
		if got := stripModelAnnotation(c.in); got != c.want {
			t.Errorf("stripModelAnnotation(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}

// 端到端：带备注的模型名必须能正确路由，且**发给上游的 model 字段不含备注**。
func TestChatCompletionsStripsModelAnnotation(t *testing.T) {
	var gotModel string
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		// 上游收到的请求体里应当是剥离备注后的干净模型名
		return 200, sseOK, true
	})
	// 用自定义 Transport 截获请求体里的 model
	up.HTTP = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		b, _ := io.ReadAll(r.Body)
		var obj map[string]any
		_ = json.Unmarshal(b, &obj)
		gotModel, _ = obj["model"].(string)
		return &http.Response{
			StatusCode: 200,
			Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
			Body:       io.NopCloser(strings.NewReader(sseOK)),
		}, nil
	})}

	h := NewHandler(Config{
		Pool:     testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999}),
		Upstream: up,
	})
	req := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"workbuddy/deepseek-v4-flash（倍率0.11x）","messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != 200 {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	if gotModel != "deepseek-v4-flash" {
		t.Fatalf("发给上游的 model = %q，备注未被剥离（want deepseek-v4-flash）", gotModel)
	}
}

// 各种括号形式都要能被端到端剥离。
func TestChatCompletionsAnnotationForms(t *testing.T) {
	cases := []struct{ in, want string }{
		{"workbuddy/glm-5.2【便宜】", "glm-5.2"},
		{"workbuddy/glm-5.2(cheap)", "glm-5.2"},
		{"workbuddy/kimi-k2.7「备用」", "kimi-k2.7"},
		{"traework/glm-5.2（倍率低）", "glm-5.2"},
	}
	for _, c := range cases {
		var gotModel string
		up := newFakeUpstream(t, func(authz string) (int, string, bool) { return 200, sseOK, true })
		up.HTTP = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			b, _ := io.ReadAll(r.Body)
			var obj map[string]any
			_ = json.Unmarshal(b, &obj)
			gotModel, _ = obj["model"].(string)
			return &http.Response{
				StatusCode: 200,
				Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
				Body:       io.NopCloser(strings.NewReader(sseOK)),
			}, nil
		})}
		kind := provider.WorkBuddy
		if strings.HasPrefix(c.in, "traework/") {
			kind = provider.TraeWork
		}
		h := NewHandler(Config{
			Runtimes: map[provider.Kind]*Runtime{
				kind: {Kind: kind, Pool: testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999}), Upstream: up},
			},
		})
		req := httptest.NewRequest("POST", "/v1/chat/completions",
			strings.NewReader(`{"model":"`+c.in+`","messages":[{"role":"user","content":"hi"}]}`))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if gotModel != c.want {
			t.Errorf("%s -> 上游 model=%q, want %q (code=%d)", c.in, gotModel, c.want, rec.Code)
		}
	}
}

// 回归：不带备注的模型名照常工作（不能因为新增注释逻辑而破坏原有路径）。
func TestChatCompletionsPlainModelStillWorks(t *testing.T) {
	var gotModel string
	up := newFakeUpstream(t, func(authz string) (int, string, bool) { return 200, sseOK, true })
	up.HTTP = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		b, _ := io.ReadAll(r.Body)
		var obj map[string]any
		_ = json.Unmarshal(b, &obj)
		gotModel, _ = obj["model"].(string)
		return &http.Response{
			StatusCode: 200,
			Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
			Body:       io.NopCloser(strings.NewReader(sseOK)),
		}, nil
	})}

	h := NewHandler(Config{
		Pool:     testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999}),
		Upstream: up,
	})
	req := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"workbuddy/glm-5.2","messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != 200 {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	if gotModel != "glm-5.2" {
		t.Fatalf("model=%q, want glm-5.2", gotModel)
	}
}

// ---- 合成模型 auto-free / auto-nofree：跨平台自动选最低费率模型 ----
//
// 决策（已与用户对齐）：
//   - auto-free   = 全平台选【费率最低】的模型，收费/免费（0 倍率）都算
//   - auto-nofree = 全平台【忽略免费模型】，只在收费（>0 倍率）里选费率最低
//   - 未知倍率（nil）排最后：仅当没有明确费率模型可选时才被选中
//   - 同费率 = 先到先得（不保证）
//   - auto-* 会出现在 /v1/models 里

// fptr 返回 float64 指针（auto-* 选路需要显式传倍率）。
func fptr64(v float64) *float64 { return &v }

// autoModelsTestUp 构造一个 fake upstream Client，/models 返回给定模型列表，
// chat 请求捕获发给上游的 model 名并返回 sseOK。
func autoModelsTestUp(t *testing.T, modelsBody string, gotModel *string) *upstream.Client {
	t.Helper()
	return &upstream.Client{
		HTTP: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if strings.HasSuffix(r.URL.Path, "/console/enterprises/personal/models") {
				return &http.Response{
					StatusCode: 200,
					Header:     http.Header{"Content-Type": []string{"application/json"}},
					Body:       io.NopCloser(strings.NewReader(modelsBody)),
				}, nil
			}
			b, _ := io.ReadAll(r.Body)
			var obj map[string]any
			_ = json.Unmarshal(b, &obj)
			*gotModel, _ = obj["model"].(string)
			return &http.Response{
				StatusCode: 200,
				Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
				Body:       io.NopCloser(strings.NewReader(sseOK)),
			}, nil
		})},
		ChatBaseCN:      "https://fake.example",
		BillingBaseCN:   "https://fake.example",
		ChatBaseGlobal:  "https://fake.example",
		BillingBaseGlob: "https://fake.example",
	}
}

// dualRuntimeHandler 构造 workbuddy + traework 双 Runtimes 的 Handler。
// workbuddy 侧用 fake upstream.Client（FetchModels 走 personal/models），
// traework 侧用 traework.Client（FetchModels 走 EpModels）。
// 任一平台 upstream 为 nil 时跳过该平台（等价于单平台）。
func dualRuntimeHandler(t *testing.T, wbUp *upstream.Client, trUp *traework.Client) *Handler {
	t.Helper()
	rts := map[provider.Kind]*Runtime{}
	if wbUp != nil {
		rts[provider.WorkBuddy] = &Runtime{
			Kind:         provider.WorkBuddy,
			Pool:         testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999}),
			Upstream:     wbUp,
			StaticModels: WorkBuddyStaticModels(),
		}
	}
	if trUp != nil {
		rts[provider.TraeWork] = &Runtime{
			Kind:         provider.TraeWork,
			Pool:         testPoolWith(&auth.Auth{UID: "tu1", AccessToken: "tat1", ExpiresAt: 9999999999}),
			Upstream:     trUp,
			StaticModels: TraeWorkStaticModels(),
		}
	}
	return NewHandler(Config{Runtimes: rts, MaxRotate: 1})
}

// TestAutoNofreePicksCheapestPaidAcrossPlatforms：auto-nofree 跨双平台忽略免费，
// 只取收费模型中费率最低者。workbuddy 有免费 hy3 和 0.79 的 glm-5.2；
// trae 有免费 free-model 和 0.2 的 Seed-2.1-Turbo。最低收费是 trae 的 0.2。
func TestAutoNofreePicksCheapestPaidAcrossPlatforms(t *testing.T) {
	wbBody := `{"code":0,"data":{"models":[
		{"id":"glm-5.2","maxInputTokens":131072,"credits":"x0.79 credits"},
		{"id":"hy3","maxInputTokens":65536,"credits":"x0.00 credits"},
		{"id":"auto","maxInputTokens":256000}
	],"agents":[{"name":"cli","models":["glm-5.2","hy3","auto"]}]}}`
	var gotModel string
	wbUp := autoModelsTestUp(t, wbBody, &gotModel)
	trHost := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, traework.EpModels) {
			_, _ = w.Write([]byte(`{"config_info_list":[
			{"config_name":"free-model","display_config":{"display_name":"free"},"display_contact_config":"{\"consumption_rate\":{\"data\":{\"rate\":0}}}"},
			{"config_name":"Seed-2.1-Turbo","display_config":{"display_name":"Seed"},"display_contact_config":"{\"consumption_rate\":{\"data\":{\"rate\":0.2}}}"}
		]}`))
			return
		}
		if strings.HasSuffix(r.URL.Path, traework.EpChat) || strings.HasSuffix(r.URL.Path, traework.EpAgentV3Task) {
			gotModel = traeTestChatRequestModel(r)
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"hi\"},\"index\":0}],\"object\":\"chat.completion.chunk\"}\n\ndata: [DONE]\n\n"))
			return
		}
		http.NotFound(w, r)
	}))
	defer trHost.Close()
	trup := traework.New()
	trup.HTTP = trHost.Client()
	trup.AgentHost = trHost.URL

	h := dualRuntimeHandler(t, wbUp, trup)

	req := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"auto-nofree","messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	if gotModel != "Seed-2.1-Turbo" {
		t.Fatalf("auto-nofree 应选 trae 收费最低 0.2 的 Seed-2.1-Turbo，实际发给上游=%q", gotModel)
	}
}

// TestAutoFreePicksCheapestIncludingFree：auto-free 跨双平台含免费模型选最低。
// workbuddy 有免费 hy3(0)；trae 有免费 free-model(0)。两者费率同为 0，
// 先到先得；但必须证明能选到免费模型（0 倍率），而非误排到最后或选收费。
func TestAutoFreePicksCheapestIncludingFree(t *testing.T) {
	// 清掉全局 workbuddy 动态模型缓存，避免被前面测试（TestModels*）的缓存污染。
	dynamicModelsCache.Lock()
	dynamicModelsCache.ids = nil
	dynamicModelsCache.fetched = time.Time{}
	dynamicModelsCache.lastFail = time.Time{}
	dynamicModelsCache.Unlock()

	wbBody := `{"code":0,"data":{"models":[
		{"id":"glm-5.2","maxInputTokens":131072,"credits":"x0.79 credits"},
		{"id":"hy3","maxInputTokens":65536,"credits":"x0.00 credits"}
	],"agents":[{"name":"cli","models":["glm-5.2","hy3"]}]}}`
	var gotModel string
	wbUp := autoModelsTestUp(t, wbBody, &gotModel)
	h := dualRuntimeHandler(t, wbUp, nil) // 只有 workbuddy，含免费 hy3 与收费 glm-5.2

	req := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"auto-free","messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	if gotModel != "hy3" {
		t.Fatalf("auto-free 应选免费 hy3(0 倍率)，实际发给上游=%q", gotModel)
	}
}

// TestAutoUnknownMultiplierLast：未知倍率（nil）排最后——只有当没有其他明确
// 费率模型可选时才会被选中。workbuddy 只有 auto(unknown) 与一个收费模型，
// 因此 auto-nofree 应选收费模型而非未知倍率的 auto。
func TestAutoUnknownMultiplierLast(t *testing.T) {
	// 清掉全局 workbuddy 动态模型缓存，避免被前面测试的缓存污染。
	dynamicModelsCache.Lock()
	dynamicModelsCache.ids = nil
	dynamicModelsCache.fetched = time.Time{}
	dynamicModelsCache.lastFail = time.Time{}
	dynamicModelsCache.Unlock()

	wbBody := `{"code":0,"data":{"models":[
		{"id":"glm-5.2","maxInputTokens":131072,"credits":"x0.5 credits"},
		{"id":"auto","maxInputTokens":256000}
	],"agents":[{"name":"cli","models":["glm-5.2","auto"]}]}}`
	var gotModel string
	wbUp := autoModelsTestUp(t, wbBody, &gotModel)
	h := dualRuntimeHandler(t, wbUp, nil)

	req := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"auto-nofree","messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	if gotModel != "glm-5.2" {
		t.Fatalf("auto-nofree 有明确收费模型 glm-5.2 时应优先，未知倍率的 auto 排最后，实际发给上游=%q", gotModel)
	}
}

// TestAutoNofreeFailoverAcrossPlatforms：trae 最便宜但账号权益耗尽（HTTP 402
// code=1005），应自动切到下一个候选（workbuddy 的收费模型）而非直接 503。
// 这是用户报告的核心场景：「trae 都用完了没有自动切换到 workbuddy」。
func TestAutoNofreeFailoverAcrossPlatforms(t *testing.T) {
	dynamicModelsCache.Lock()
	dynamicModelsCache.ids = nil
	dynamicModelsCache.fetched = time.Time{}
	dynamicModelsCache.lastFail = time.Time{}
	dynamicModelsCache.Unlock()

	wbBody := `{"code":0,"data":{"models":[
		{"id":"glm-5.2","maxInputTokens":131072,"credits":"x0.79 credits"}
	],"agents":[{"name":"cli","models":["glm-5.2"]}]}}`
	var wbModel string
	wbCalls := 0
	wbUp := autoModelsTestUpCounted(t, wbBody, &wbModel, &wbCalls)

	trCalls := 0
	var trModel string
	trHost := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, traework.EpModels) {
			_, _ = w.Write([]byte(`{"config_info_list":[
			{"config_name":"Seed-2.1-Turbo","display_config":{"display_name":"Seed"},"display_contact_config":"{\"consumption_rate\":{\"data\":{\"rate\":0.2}}}"}
		]}`))
			return
		}
		if strings.HasSuffix(r.URL.Path, traework.EpChat) || strings.HasSuffix(r.URL.Path, traework.EpAgentV3Task) {
			trCalls++
			trModel = traeTestChatRequestModel(r)
			// 权益耗尽：traework 用 code=1005 的 402（见 client.go Classify）。
			w.WriteHeader(http.StatusPaymentRequired)
			_, _ = w.Write([]byte(`{"code":1005,"message":"plan exhausted","data":null}`))
			return
		}
		http.NotFound(w, r)
	}))
	defer trHost.Close()
	trup := traework.New()
	trup.HTTP = trHost.Client()
	trup.AgentHost = trHost.URL

	h := dualRuntimeHandler(t, wbUp, trup)

	req := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"auto-nofree","messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("期望跨平台故障转移成功，实际 code=%d body=%s", rec.Code, rec.Body)
	}
	if trModel != "Seed-2.1-Turbo" || trCalls != 1 {
		t.Fatalf("应先尝试 trae 最便宜模型 1 次，实际 model=%q calls=%d", trModel, trCalls)
	}
	if wbModel != "glm-5.2" || wbCalls != 1 {
		t.Fatalf("应故障转移到 workbuddy glm-5.2 1 次，实际 model=%q calls=%d", wbModel, wbCalls)
	}
}

// TestAutoNofreeFailoverOnBadModel：auto 模型由服务端挑选，若某个候选平台的
// 动态模型清单已过期（上游返回"模型不存在"= ErrBadModel），不应终止整个请求，
// 而应继续尝试下一个候选平台（这与显式指定模型名时的 400 行为不同）。
func TestAutoNofreeFailoverOnBadModel(t *testing.T) {
	dynamicModelsCache.Lock()
	dynamicModelsCache.ids = nil
	dynamicModelsCache.fetched = time.Time{}
	dynamicModelsCache.lastFail = time.Time{}
	dynamicModelsCache.Unlock()

	wbBody := `{"code":0,"data":{"models":[
		{"id":"glm-5.2","credits":"x0.79 credits"}
	],"agents":[{"name":"cli","models":["glm-5.2"]}]}}`
	var wbModel string
	wbCalls := 0
	wbUp := autoModelsTestUpCounted(t, wbBody, &wbModel, &wbCalls)

	trHost := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, traework.EpModels) {
			_, _ = w.Write([]byte(`{"config_info_list":[
			{"config_name":"Stale-Model","display_config":{"display_name":"Stale"},"display_contact_config":"{\"consumption_rate\":{\"data\":{\"rate\":0.2}}}"}
		]}`))
			return
		}
		if strings.HasSuffix(r.URL.Path, traework.EpChat) || strings.HasSuffix(r.URL.Path, traework.EpAgentV3Task) {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`solo error code=100, the param is invalid`))
			return
		}
		http.NotFound(w, r)
	}))
	defer trHost.Close()
	trup := traework.New()
	trup.HTTP = trHost.Client()
	trup.AgentHost = trHost.URL

	h := dualRuntimeHandler(t, wbUp, trup)
	req := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"auto-nofree","messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("期望过期模型后故障转移成功，实际 code=%d body=%s", rec.Code, rec.Body)
	}
	if wbModel != "glm-5.2" || wbCalls != 1 {
		t.Fatalf("应由 workbuddy glm-5.2 服务，实际 model=%q calls=%d", wbModel, wbCalls)
	}
}

// TestAutoNofreeSkipsPreCooledPlatform：请求发起前 trae 账号就已被冷却
// （"已经用完了"），选路仍会选中 trae（费率最低），但轮询发现无健康账号后
// 直接跳到 workbuddy，不返回 503。
func TestAutoNofreeSkipsPreCooledPlatform(t *testing.T) {
	dynamicModelsCache.Lock()
	dynamicModelsCache.ids = nil
	dynamicModelsCache.fetched = time.Time{}
	dynamicModelsCache.lastFail = time.Time{}
	dynamicModelsCache.Unlock()

	wbBody := `{"code":0,"data":{"models":[
		{"id":"glm-5.2","credits":"x0.79 credits"}
	],"agents":[{"name":"cli","models":["glm-5.2"]}]}}`
	var wbModel string
	wbCalls := 0
	wbUp := autoModelsTestUpCounted(t, wbBody, &wbModel, &wbCalls)

	trHost := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, traework.EpModels) {
			_, _ = w.Write([]byte(`{"config_info_list":[
			{"config_name":"Seed-2.1-Turbo","display_config":{"display_name":"Seed"},"display_contact_config":"{\"consumption_rate\":{\"data\":{\"rate\":0.2}}}"}
		]}`))
			return
		}
		t.Errorf("trae 账号已冷却，不应收到 chat 请求")
		http.NotFound(w, r)
	}))
	defer trHost.Close()
	trup := traework.New()
	trup.HTTP = trHost.Client()
	trup.AgentHost = trHost.URL

	h := dualRuntimeHandler(t, wbUp, trup)
	// 请求前先把 trae 账号冷却掉（模拟"已经用完"）。
	h.cfg.Runtimes[provider.TraeWork].Pool.Cooldown("tu1", pool.CoolHard, time.Hour, "pre-cooled")

	req := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"auto-nofree","messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("期望跳过已冷却的 trae 转到 workbuddy，实际 code=%d body=%s", rec.Code, rec.Body)
	}
	if wbModel != "glm-5.2" || wbCalls != 1 {
		t.Fatalf("应由 workbuddy glm-5.2 服务，实际 model=%q calls=%d", wbModel, wbCalls)
	}
}

// TestAutoNofreeModelCooldownKeepsSameAccountForOtherModels：auto-* 某模型额度用尽时
// 只冷却该账号上的该模型（模型级冷却），同账号的下一候选模型应立刻接住请求；
// 后续请求也应直接跳过已冷却的模型。账号本身不进入整体冷却。
func TestAutoNofreeModelCooldownKeepsSameAccountForOtherModels(t *testing.T) {
	dynamicModelsCache.Lock()
	dynamicModelsCache.ids = nil
	dynamicModelsCache.fetched = time.Time{}
	dynamicModelsCache.lastFail = time.Time{}
	dynamicModelsCache.Unlock()

	wbBody := `{"code":0,"data":{"models":[
		{"id":"model-cheap","maxInputTokens":131072,"credits":"x0.1 credits"},
		{"id":"model-alt","maxInputTokens":131072,"credits":"x0.5 credits"}
	],"agents":[{"name":"cli","models":["model-cheap","model-alt"]}]}}`
	calls := map[string]int{}
	up := &upstream.Client{
		HTTP: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if strings.HasSuffix(r.URL.Path, "/console/enterprises/personal/models") {
				return &http.Response{
					StatusCode: 200,
					Header:     http.Header{"Content-Type": []string{"application/json"}},
					Body:       io.NopCloser(strings.NewReader(wbBody)),
				}, nil
			}
			b, _ := io.ReadAll(r.Body)
			var obj map[string]any
			_ = json.Unmarshal(b, &obj)
			m, _ := obj["model"].(string)
			calls[m]++
			if m == "model-cheap" {
				return &http.Response{
					StatusCode: http.StatusPaymentRequired,
					Header:     http.Header{"Content-Type": []string{"application/json"}},
					Body:       io.NopCloser(strings.NewReader(`{"code":1,"msg":"额度用尽"}`)),
				}, nil
			}
			return &http.Response{
				StatusCode: 200,
				Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
				Body:       io.NopCloser(strings.NewReader(sseOK)),
			}, nil
		})},
		ChatBaseCN:      "https://fake.example",
		BillingBaseCN:   "https://fake.example",
		ChatBaseGlobal:  "https://fake.example",
		BillingBaseGlob: "https://fake.example",
	}
	p := testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999})
	h := NewHandler(Config{Pool: p, Upstream: up})

	send := func() *httptest.ResponseRecorder {
		req := httptest.NewRequest("POST", "/v1/chat/completions",
			strings.NewReader(`{"model":"auto-nofree","messages":[{"role":"user","content":"hi"}]}`))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	if rec := send(); rec.Code != http.StatusOK {
		t.Fatalf("第一次请求应同账号切到 model-alt 成功，实际 code=%d body=%s", rec.Code, rec.Body)
	}
	if calls["model-cheap"] != 1 || calls["model-alt"] != 1 {
		t.Fatalf("第一次请求应先试 model-cheap 再同账号切 model-alt，实际 calls=%v", calls)
	}
	if st, _ := p.Status("u1"); st.Cooling {
		t.Fatalf("账号不应整体冷却（应只按模型冷却），实际 status=%+v", st)
	}
	if !p.ModelCooling("u1", "model-cheap") {
		t.Fatal("model-cheap 应在 u1 上处于模型级冷却")
	}
	if p.ModelCooling("u1", "model-alt") {
		t.Fatal("model-alt 不应被冷却")
	}

	if rec := send(); rec.Code != http.StatusOK {
		t.Fatalf("第二次请求应直接改用 model-alt，实际 code=%d body=%s", rec.Code, rec.Body)
	}
	if calls["model-cheap"] != 1 || calls["model-alt"] != 2 {
		t.Fatalf("第二次请求应跳过冷却中的 model-cheap，实际 calls=%v", calls)
	}
}

// traeModelCallsHost 构造只含 traework 平台的假上游：
// EpModels 返回给定 config_info_list 片段；chat 请求交给 onChat 决定响应，
// 返回的 map 记录每个模型被真实调用了几次。
func traeModelCallsHost(t *testing.T, modelsJSON string, onChat func(model string, w http.ResponseWriter, calls map[string]int)) (*traework.Client, map[string]int) {
	t.Helper()
	calls := map[string]int{}
	host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, traework.EpModels):
			_, _ = w.Write([]byte(modelsJSON))
		case strings.HasSuffix(r.URL.Path, traework.EpChat) || strings.HasSuffix(r.URL.Path, traework.EpAgentV3Task):
			m := traeTestChatRequestModel(r)
			calls[m]++
			onChat(m, w, calls)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(host.Close)
	tr := traework.New()
	tr.HTTP = host.Client()
	tr.AgentHost = host.URL
	return tr, calls
}

// traeOnlyHandler 构造只含 traework 平台的 Handler（单账号 tu1，MaxRotate=1）。
func traeOnlyHandler(t *testing.T, tr *traework.Client) (*Handler, *pool.Pool) {
	t.Helper()
	p := testPoolWith(&auth.Auth{UID: "tu1", AccessToken: "tat1", ExpiresAt: 9999999999})
	return NewHandler(Config{
		Runtimes: map[provider.Kind]*Runtime{provider.TraeWork: {
			Kind: provider.TraeWork, Pool: p, Upstream: tr, StaticModels: TraeWorkStaticModels(),
		}},
		MaxRotate: 1,
	}), p
}

// traeAcctCalls 记录「账号 × 模型」的上游调用次数（并发安全，按测试需要读）。
type traeAcctCalls struct {
	mu sync.Mutex
	m  map[string]int
}

func (c *traeAcctCalls) add(acct, model string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.m == nil {
		c.m = map[string]int{}
	}
	c.m[acct+" "+model]++
}

// get 返回某账号某模型的调用次数；model 为空表示该账号所有模型之和。
func (c *traeAcctCalls) get(acct, model string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	if model != "" {
		return c.m[acct+" "+model]
	}
	n := 0
	for k, v := range c.m {
		if strings.HasPrefix(k, acct+" ") {
			n += v
		}
	}
	return n
}

// traeMultiAccountHost 构造多账号的假 TraeWork 上游：onChat 拿到 (账号, 模型)。
// 账号取自请求头 Authorization（`Cloud-IDE-JWT <access_token>`），约定令牌为
// "tat-<uid>"，便于在断言里区分是哪个账号真的被调用了。
func traeMultiAccountHost(t *testing.T, modelsJSON string, calls *traeAcctCalls,
	onChat func(acct, model string, w http.ResponseWriter)) *traework.Client {
	t.Helper()
	host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, traework.EpModels):
			_, _ = w.Write([]byte(modelsJSON))
		case strings.HasSuffix(r.URL.Path, traework.EpChat) || strings.HasSuffix(r.URL.Path, traework.EpAgentV3Task):
			acct := strings.TrimPrefix(r.Header.Get("Authorization"), "Cloud-IDE-JWT ")
			m := traeTestChatRequestModel(r)
			calls.add(strings.TrimPrefix(acct, "tat-"), m)
			onChat(strings.TrimPrefix(acct, "tat-"), m, w)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(host.Close)
	tr := traework.New()
	tr.HTTP = host.Client()
	tr.AgentHost = host.URL
	return tr
}

// traeMultiAccountHandler 构造含 n 个 traework 账号的 Handler（uid=tu1..tun，
// access_token=tat-tuN），MaxRotate = n。
func traeMultiAccountHandler(t *testing.T, tr *traework.Client, n int) (*Handler, *pool.Pool) {
	t.Helper()
	auths := make([]*auth.Auth, 0, n)
	for i := 1; i <= n; i++ {
		uid := fmt.Sprintf("tu%d", i)
		auths = append(auths, &auth.Auth{UID: uid, AccessToken: "tat-" + uid, ExpiresAt: 9999999999})
	}
	p := testPoolWith(auths...)
	return NewHandler(Config{
		Runtimes: map[provider.Kind]*Runtime{provider.TraeWork: {
			Kind: provider.TraeWork, Pool: p, Upstream: tr, StaticModels: TraeWorkStaticModels(),
		}},
		MaxRotate: n,
	}), p
}

// testTraeTwoModels 是这两条限流用例共用的上游模型清单（model-a 费率更低，
// 因此会排在 auto-nofree 候选项前面，先被打）。
const testTraeTwoModels = `{"config_info_list":[
		{"config_name":"model-a","display_config":{"display_name":"A"},"display_contact_config":"{\"consumption_rate\":{\"data\":{\"rate\":0.1}}}"},
		{"config_name":"model-b","display_config":{"display_name":"B"},"display_contact_config":"{\"consumption_rate\":{\"data\":{\"rate\":0.2}}}"}
	]}`

const testTraeOKBody = "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"},\"index\":0}],\"object\":\"chat.completion.chunk\"}\n\ndata: [DONE]\n\n"

// TestRateLimitCoolsWholeAccount：TraeWork 的 4011 限流（HTTP 403
// `{"code":4011,"message":"access_rejected [U002]"}` 与流内 `code=4011` 是同一个）
// 作用于**整个账号**，不是单个模型。实测依据（2026-12-30）：
//   - 被拒账号换 glm-5.2 / kimi-k3 都照样 4011，同时刻另一个账号两个模型都 200；
//   - 静默 2 分钟后仍不解封。
//
// 因此正确行为是：一次 4011 就把该账号整体冷却并立刻转投健康账号；绝不能拿
// 同一个被限流账号把 21 个候选模型挨个试一遍（实测 4 个账号 5 分钟内被打了
// 340+ 次 403，越试越死，客户端表现就是「TraeWork 一直不可用」）。
func TestRateLimitCoolsWholeAccount(t *testing.T) {
	calls := &traeAcctCalls{}
	tr := traeMultiAccountHost(t, testTraeTwoModels, calls, func(acct, m string, w http.ResponseWriter) {
		if acct == "tu1" { // 被上游限流的账号：任何模型都拒
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"code":4011,"message":"access_rejected [U002]"}`))
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(testTraeOKBody))
	})
	h, p := traeMultiAccountHandler(t, tr, 2)
	p.SetCredits("tu1", 1000) // 优先积分策略下 tu1 先被选中（模拟"积分最多的账号先被打")
	p.SetCredits("tu2", 500)

	send := func() *httptest.ResponseRecorder {
		req := httptest.NewRequest("POST", "/v1/chat/completions",
			strings.NewReader(`{"model":"auto-nofree","messages":[{"role":"user","content":"hi"}]}`))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	if rec := send(); rec.Code != http.StatusOK {
		t.Fatalf("tu1 限流后应转投 tu2 成功，实际 code=%d body=%s", rec.Code, rec.Body)
	}
	if got := calls.get("tu1", ""); got != 1 {
		t.Fatalf("限流账号只应被打 1 次（不能换模型重试），实际 %d 次", got)
	}
	if got := calls.get("tu2", "model-a"); got != 1 {
		t.Fatalf("健康账号应接到 model-a，实际 %d 次", got)
	}
	if st, _ := p.Status("tu1"); !st.Cooling || !strings.Contains(st.Reason, "4011") {
		t.Fatalf("tu1 应整体冷却（原因含 4011），实际 %+v", st)
	}
	if st, _ := p.Status("tu2"); st.Cooling {
		t.Fatalf("tu2 不应被冷却，实际 %+v", st)
	}
	// 冷却粒度是账号：不再残留"模型级冷却"，否则下一轮还会去撞同一个账号。
	if p.ModelCooling("tu1", "model-a") || p.ModelCooling("tu1", "model-b") {
		t.Fatal("4011 不应留下模型级冷却（应为账号级）")
	}

	// 第二发请求：冷却中的 tu1 直接不参与选号，一次多余的上游调用都不该有。
	if rec := send(); rec.Code != http.StatusOK {
		t.Fatalf("第二次请求应直接走 tu2，实际 code=%d body=%s", rec.Code, rec.Body)
	}
	if got := calls.get("tu1", ""); got != 1 {
		t.Fatalf("冷却中的 tu1 不应再被调用，实际 %d 次", got)
	}
}

// TestMidStreamRateLimitCoolsAccount：4011 也可能在**流中途**才出现（超出
// ChatStream 嗅探预读窗口，由 Aggregate / StreamWithError 回调出来），此时错误
// 文案是 SOLOStreamError.Error() 的 `code=4011` 形态，而不是 JSON `"code":4011`。
// 这条路径之前一行日志都没有，账号却"凭空"进了冷却；现在它同样按账号级冷却处理，
// 并记录 chat aggregate in-band error 日志。
// 2026-12-30 起，v3 大前置（>12KB）后的晚到 4011 会被 ChatStream 嗅探直接拦成
// HTTP 400 并走上面的账号级冷却/换号路径；流中途（嗅探窗口之后）的错误仍由
// StreamWithError 回调处理（见下一条 stream 用例）。
func TestMidStreamRateLimitCoolsAccount(t *testing.T) {
	// 超过嗅探窗口后才发 event:error，强制走 Aggregate 的流内错误路径。
	pad := strings.Repeat("x", 4096)
	lateErr := ""
	for i := 0; i < 20; i++ {
		lateErr += "event:output\ndata:{\"content\":\"" + pad + "\",\"response\":\"" + pad + "\"}\n\n"
	}
	lateErr += "event:error\ndata:{\"code\":4011,\"message\":\"We're sorry, your requests have exceeded the rate limit.\"}\n\n"

	calls := &traeAcctCalls{}
	tr := traeMultiAccountHost(t, testTraeTwoModels, calls, func(acct, m string, w http.ResponseWriter) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		if acct == "tu1" {
			_, _ = w.Write([]byte(lateErr))
			return
		}
		_, _ = w.Write([]byte("event:output\ndata:{\"content\":\"hi\",\"response\":\"hi\"}\n\nevent:turn_completion\ndata:{\"task_completion\":true}\n\n"))
	})
	h, p := traeMultiAccountHandler(t, tr, 2)
	p.SetCredits("tu1", 1000)
	p.SetCredits("tu2", 500)

	req := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"auto-nofree","messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("流内 4011 后应换账号成功，实际 code=%d body=%s", rec.Code, rec.Body)
	}
	if st, _ := p.Status("tu1"); !st.Cooling {
		t.Fatalf("流内 4011 应冷却整个账号 tu1，实际 %+v", st)
	}
	if got := calls.get("tu1", ""); got != 1 {
		t.Fatalf("限流账号只应被打 1 次，实际 %d 次", got)
	}
	if got := calls.get("tu2", "model-a"); got != 1 {
		t.Fatalf("应由 tu2 接手 model-a，实际 %d 次", got)
	}
}

// TestNotAccountErrorDoesNotCoolAccount：turn_unfinished / trae_task_unavailable 这类
// agent 侧失败与账号无关，绝不能累计 errCount（否则 3 次就把好账号冷却 10 分钟，
// 实测 1642/2380 就是这么被冻住的）。期望：不冷却、不计错，换号重试成功。
func TestNotAccountErrorDoesNotCoolAccount(t *testing.T) {
	calls := &traeAcctCalls{}
	// 上游把 agent 侧失败作为错误返回（status>=400 + 原始正文），
	// traework.Classify 必须把它识别成 not_account 而不是 client。
	tr := traeMultiAccountHost(t, testTraeTwoModels, calls, func(acct, m string, w http.ResponseWriter) {
		if acct == "tu1" {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"code":"turn_unfinished","message":"Trae's agent task ended its turn unfinished, with nothing said"}`))
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(testTraeOKBody))
	})
	h, p := traeMultiAccountHandler(t, tr, 2)
	p.SetCredits("tu1", 1000)
	p.SetCredits("tu2", 500)

	req := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"auto-nofree","messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	start := time.Now()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("应换号成功，实际 code=%d body=%s", rec.Code, rec.Body)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("这是请求侧错误，不该等待/退避，实际耗时 %s", d)
	}
	for _, uid := range []string{"tu1", "tu2"} {
		st, _ := p.Status(uid)
		if st.Cooling || st.ErrCount != 0 {
			t.Fatalf("%s 不应被冷却/计错，实际 %+v", uid, st)
		}
	}
	if got := calls.get("tu1", ""); got != 1 {
		t.Fatalf("tu1 只应被打 1 次，实际 %d", got)
	}
}

// TestRateLimitedAccountDeprioritized：被上游限流的账号冷却到期后不能立刻又被选中。
// 否则每轮退避到期都先撞一次 4011（实测被限流账号恰好也是积分最多、优先策略最先
// 选中的那些），冷却被一次次拉长，客户端看到的就是「一直在被限流」。
// 期望：只要有没被限流过的账号，请求就只打它；被限流账号仅在别无选择时才试探。
func TestRateLimitedAccountDeprioritized(t *testing.T) {
	calls := &traeAcctCalls{}
	tr := traeMultiAccountHost(t, testTraeTwoModels, calls, func(acct, m string, w http.ResponseWriter) {
		if acct == "tu1" {
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"code":4011,"message":"access_rejected [U002]"}`))
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(testTraeOKBody))
	})
	p := testPoolWith(
		&auth.Auth{UID: "tu1", AccessToken: "tat-tu1", ExpiresAt: 9999999999},
		&auth.Auth{UID: "tu2", AccessToken: "tat-tu2", ExpiresAt: 9999999999},
	)
	h := NewHandler(Config{
		Runtimes: map[provider.Kind]*Runtime{provider.TraeWork: {
			Kind: provider.TraeWork, Pool: p, Upstream: tr, StaticModels: TraeWorkStaticModels(),
		}},
		MaxRotate:    2,
		RateCooldown: 20 * time.Millisecond, // 让 tu1 的冷却很快到期，模拟"冷却期满"
	})
	p.SetCredits("tu1", 1000) // 积分最多 → 优先策略会先选它（正是问题所在）
	p.SetCredits("tu2", 500)

	send := func() *httptest.ResponseRecorder {
		req := httptest.NewRequest("POST", "/v1/chat/completions",
			strings.NewReader(`{"model":"auto-nofree","messages":[{"role":"user","content":"hi"}]}`))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	if rec := send(); rec.Code != http.StatusOK {
		t.Fatalf("第一次请求应走 tu2 成功，实际 code=%d body=%s", rec.Code, rec.Body)
	}
	if got := calls.get("tu1", ""); got != 1 {
		t.Fatalf("tu1 只应被打 1 次，实际 %d 次", got)
	}
	time.Sleep(40 * time.Millisecond) // 冷却（20ms）到期
	if st, _ := p.Status("tu1"); st.Cooling {
		t.Fatalf("tu1 冷却应已到期，实际 %+v", st)
	}

	// 第二发：tu1 已可用且积分更多，但它最近被限流过 → 仍应优先 tu2。
	if rec := send(); rec.Code != http.StatusOK {
		t.Fatalf("第二次请求应走 tu2 成功，实际 code=%d body=%s", rec.Code, rec.Body)
	}
	if got := calls.get("tu1", ""); got != 1 {
		t.Fatalf("被限流过的 tu1 冷却到期后不应立刻被重新选中，实际 %d 次", got)
	}
	if got := calls.get("tu2", ""); got != 2 {
		t.Fatalf("tu2 应服务两次请求，实际 %d 次", got)
	}
}

// TestChatStreamRetriesWhenV3PreambleLate4011：真实 v3 形态 —— 200 响应先发
// >12KB 正常前置（含 task_id/raw_messages/agent_identity/task_created），随后
// 才发 event:error 4011。旧嗅探被前置标记提前放行，HTTP 200 直接把 4011 错误
// 事件吐给客户端；修复后 ChatStream 应识别为 400 ErrSoftRate，冷却该账号并
// 在同一个请求内换健康账号返回正常 SSE。
func TestChatStreamRetriesWhenV3PreambleLate4011(t *testing.T) {
	calls := &traeAcctCalls{}
	tr := traeMultiAccountHost(t, testTraeTwoModels, calls, func(acct, m string, w http.ResponseWriter) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		if acct == "tu1" {
			_, _ = w.Write([]byte(
				"id:1\nevent:agent_identity\ndata:{\"agent_type\":\"solo_agent\",\"agent_run_id\":\"run-1\"}\n\n" +
					"id:2\nevent:task_created\ndata:{\"task_id\":\"task-1\",\"agent_run_id\":\"run-1\"}\n\n" +
					"id:3\nevent:model_config\ndata:{\"config_name\":\"" + strings.Repeat("m", 8000) + "\"}\n\n" +
					"id:4\nevent:history\ndata:{\"history_data\":{\"messages\":{\"raw_messages\":[{\"role\":\"user\",\"content\":\"" + strings.Repeat("h", 3000) + "\"}]}}}\n\n" +
					"id:5\nevent:timing_cost\ndata:{\"cost\":1}\n\n" +
					"id:6\nevent:error\ndata:{\"code\":4011,\"message\":\"We're sorry, your requests have exceeded the rate limit.\",\"extra\":null}\n\n"))
			return
		}
		_, _ = w.Write([]byte(testTraeOKBody))
	})
	h, p := traeMultiAccountHandler(t, tr, 2)
	p.SetCredits("tu1", 1000)
	p.SetCredits("tu2", 500)

	req := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"auto-nofree","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("应换健康账号返回 200，实际 code=%d body=%s", rec.Code, rec.Body)
	}
	body := rec.Body.String()
	if strings.Contains(body, "event: error") || strings.Contains(body, "4011") {
		t.Fatalf("200 流里不应出现 4011 错误事件:\n%s", body)
	}
	if !strings.Contains(body, "data: [DONE]") {
		t.Fatalf("缺少正常结束标记:\n%s", body)
	}
	if st, _ := p.Status("tu1"); !st.Cooling || !strings.Contains(st.Reason, "4011") {
		t.Fatalf("tu1 应因 4011 整体冷却，实际 %+v", st)
	}
	if got := calls.get("tu1", ""); got != 1 {
		t.Fatalf("tu1 只应被打 1 次，实际 %d", got)
	}
	if got := calls.get("tu2", "model-a"); got != 1 {
		t.Fatalf("tu2 应接手 model-a，实际 %d", got)
	}
}

// TestStreamInBandErrorDoesNotResetRateHits：流中途 4011 不能让 rateHits 被
// NoteSuccess 提前清零 —— 否则连续 4011 的账号永远攒不到 RateHitSticky。
func TestStreamInBandErrorDoesNotResetRateHits(t *testing.T) {
	calls := &traeAcctCalls{}
	tr := traeMultiAccountHost(t, testTraeTwoModels, calls, func(acct, m string, w http.ResponseWriter) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		if acct == "tu1" {
			// 超过嗅探窗口（>64KB 且 wait 8s 内）之后才发错误，强制走 StreamWithError。
			pad := strings.Repeat("x", 4096)
			var b strings.Builder
			for i := 0; i < 20; i++ {
				b.WriteString("event:output\ndata:{\"content\":\"" + pad + "\",\"response\":\"" + pad + "\"}\n\n")
			}
			b.WriteString("event:error\ndata:{\"code\":4011,\"message\":\"We're sorry, your requests have exceeded the rate limit.\"}\n\n")
			_, _ = w.Write([]byte(b.String()))
			return
		}
		_, _ = w.Write([]byte(testTraeOKBody))
	})
	p := testPoolWith(&auth.Auth{UID: "tu1", AccessToken: "tat-tu1", ExpiresAt: 9999999999})
	h := NewHandler(Config{
		Runtimes: map[provider.Kind]*Runtime{provider.TraeWork: {
			Kind: provider.TraeWork, Pool: p, Upstream: tr, StaticModels: TraeWorkStaticModels(),
		}},
		MaxRotate:    1,
		RateCooldown: 5 * time.Millisecond,
	})
	// 连续多次请求都先选 tu1（唯一账号，冷却极短），验证 rateHits 只增不减。
	for i := 1; i <= 3; i++ {
		time.Sleep(15 * time.Millisecond)
		req := httptest.NewRequest("POST", "/v1/chat/completions",
			strings.NewReader(`{"model":"auto-nofree","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("第 %d 次 code=%d", i, rec.Code)
		}
		st, _ := p.Status("tu1")
		if st.RateHits != i {
			t.Fatalf("第 %d 次后 rateHits=%d，应连续累计（不能被 NoteSuccess 提前清零）", i, st.RateHits)
		}
	}
}

// TestPickForUserSkipsRecentlyLimitedBinding：会话绑定的账号即使冷却到期，
// 只要最近被限流过（仍在 RateHitDecay 窗口 / sticky 内），也不能因绑定而绕过
// 干净账号优先规则被复用。
func TestPickForUserSkipsRecentlyLimitedBinding(t *testing.T) {
	p := testPoolWith(
		&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999},
		&auth.Auth{UID: "u2", AccessToken: "at2", ExpiresAt: 9999999999},
	)
	p.SetCredits("u1", 1000)
	p.SetCredits("u2", 500)
	h := NewHandler(Config{Pool: p, Upstream: upstream.New(), MaxRotate: 1})
	h.bindAccount("sess-1", provider.WorkBuddy, "u1")
	p.CooldownRate("u1", 5*time.Millisecond, "上游限流(4011)")
	time.Sleep(20 * time.Millisecond)

	rt := h.cfg.Runtimes[provider.WorkBuddy]
	got := h.pickForUser(rt, "sess-1", "glm-5.2", map[string]bool{})
	if got == nil || got.UID != "u2" {
		t.Fatalf("绑定账号最近被限流过，应改选干净账号 u2，实际 %+v", got)
	}
}

// TestPickLeastSessionsConcurrentNewSessionsSpread：并发的新会话不得因看到同一份
// "绑定数最少"快照而全部选中同一个账号（实测 5 个并发全选了限流账号）。
func TestPickLeastSessionsConcurrentNewSessionsSpread(t *testing.T) {
	p := testPoolWith(
		&auth.Auth{UID: "a1", AccessToken: "t1", ExpiresAt: 9999999999},
		&auth.Auth{UID: "a2", AccessToken: "t2", ExpiresAt: 9999999999},
		&auth.Auth{UID: "a3", AccessToken: "t3", ExpiresAt: 9999999999},
	)
	h := NewHandler(Config{Pool: p, Upstream: upstream.New(), MaxRotate: 1})
	rt := h.cfg.Runtimes[provider.WorkBuddy]

	const n = 30
	var wg sync.WaitGroup
	var mu sync.Mutex
	picked := map[string]int{}
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			u := fmt.Sprintf("sess-%d", i)
			a := h.pickForUser(rt, u, "glm-5.2", map[string]bool{})
			if a == nil {
				return
			}
			mu.Lock()
			picked[a.UID]++
			mu.Unlock()
		}(i)
	}
	wg.Wait()
	for _, uid := range []string{"a1", "a2", "a3"} {
		if picked[uid] != n/3 {
			t.Fatalf("并发新会话未均匀分散：%v", picked)
		}
	}
}

// TestWaitForSoonestRecoveryInsteadOfFailing：整池都在冷却时，如果最近的一个账号
// 很快就能解冻，请求应该"等一会儿再试"，而不是立刻失败/换平台。网关级瞬时 4011
// 通常 1~3 分钟恢复，等待重试的成功率远高于立刻返回 503（后者会诱发客户端重试风暴，
// 反而把账号一直按在限流里）。
func TestWaitForSoonestRecoveryInsteadOfFailing(t *testing.T) {
	calls := &traeAcctCalls{}
	tr := traeMultiAccountHost(t, testTraeTwoModels, calls, func(acct, m string, w http.ResponseWriter) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(testTraeOKBody))
	})
	p := testPoolWith(&auth.Auth{UID: "tu1", AccessToken: "tat-tu1", ExpiresAt: 9999999999})
	h := NewHandler(Config{
		Runtimes: map[provider.Kind]*Runtime{provider.TraeWork: {
			Kind: provider.TraeWork, Pool: p, Upstream: tr, StaticModels: TraeWorkStaticModels(),
		}},
		MaxRotate:     1,
		RateCooldown:  300 * time.Millisecond,
		NoHealthyWait: 3 * time.Second,
	})
	// 模拟刚被上游限流：账号在 300ms 内不可用，且仍算"最近被限流"。
	p.CooldownRate("tu1", 300*time.Millisecond, "上游限流(4011)")

	send := func() (*httptest.ResponseRecorder, time.Duration) {
		req := httptest.NewRequest("POST", "/v1/chat/completions",
			strings.NewReader(`{"model":"auto-nofree","messages":[{"role":"user","content":"hi"}]}`))
		rec := httptest.NewRecorder()
		start := time.Now()
		h.ServeHTTP(rec, req)
		return rec, time.Since(start)
	}

	rec, elapsed := send()
	if rec.Code != http.StatusOK {
		t.Fatalf("应等待解冻后成功，实际 code=%d body=%s", rec.Code, rec.Body)
	}
	if elapsed < 250*time.Millisecond {
		t.Fatalf("应在冷却期内等待约 300ms，实际只用了 %s", elapsed)
	}
	if got := calls.get("tu1", ""); got != 1 {
		t.Fatalf("等待后只应成功调用 1 次，实际 %d 次", got)
	}
	// 账号已恢复：紧随其后的请求不该再等。
	rec, elapsed = send()
	if rec.Code != http.StatusOK || elapsed > 250*time.Millisecond {
		t.Fatalf("恢复后应立即成功，code=%d elapsed=%s", rec.Code, elapsed)
	}
}

// TestNoWaitWhenAnotherPlatformCanServe：别的平台还能立刻服务时，绝不能因为
// 当前平台整池冷却就白等。实测（2026-12-30）：WorkBuddy 四个账号额度用尽冷却 5 分钟，
// 每条 auto 请求都在 workbuddy 平台空等 ~30s 才轮到 traework，50 次请求耗费 313s。
func TestNoWaitWhenAnotherPlatformCanServe(t *testing.T) {
	// workbuddy 侧：0.1 倍率（比 trae 的 0.2 便宜）→ auto-nofree 会先尝试它。
	wbBody := `{"code":0,"data":{"models":[
		{"id":"wb-cheap","maxInputTokens":131072,"credits":"x0.10 credits"}
	],"agents":[{"name":"cli","models":["wb-cheap"]}]}}`
	var gotWB string
	wbUp := autoModelsTestUp(t, wbBody, &gotWB)
	var trCalls int
	trHost := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, traework.EpModels) {
			_, _ = w.Write([]byte(testTraeTwoModels))
			return
		}
		if strings.HasSuffix(r.URL.Path, traework.EpChat) || strings.HasSuffix(r.URL.Path, traework.EpAgentV3Task) {
			trCalls++
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(testTraeOKBody))
			return
		}
		http.NotFound(w, r)
	}))
	defer trHost.Close()
	trup := traework.New()
	trup.HTTP = trHost.Client()
	trup.AgentHost = trHost.URL

	wbPool := testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999})
	wbPool.SetCredits("u1", 100)
	// 模拟 WorkBuddy 额度用尽：冷 30s（在 NoHealthyWait 之内，若判断错误就会等满）。
	wbPool.Cooldown("u1", pool.CoolSoft, 30*time.Second, "429 rate limit")
	trPool := testPoolWith(&auth.Auth{UID: "tu1", AccessToken: "tat-tu1", ExpiresAt: 9999999999})
	trPool.SetCredits("tu1", 100)

	h := NewHandler(Config{
		Runtimes: map[provider.Kind]*Runtime{
			provider.WorkBuddy: {Kind: provider.WorkBuddy, Pool: wbPool, Upstream: wbUp, StaticModels: WorkBuddyStaticModels()},
			provider.TraeWork:  {Kind: provider.TraeWork, Pool: trPool, Upstream: trup, StaticModels: TraeWorkStaticModels()},
		},
		MaxRotate:     1,
		NoHealthyWait: 5 * time.Second,
	})

	req := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"auto-nofree","messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	start := time.Now()
	h.ServeHTTP(rec, req)
	elapsed := time.Since(start)
	if rec.Code != http.StatusOK {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("别的平台可用时不应空等，实际耗时 %s", elapsed)
	}
	if gotWB != "" {
		t.Fatalf("workbuddy 已全冷却，不该打到它；实际 upstream model=%q", gotWB)
	}
	if trCalls != 1 {
		t.Fatalf("应由 traework 服务，实际上游调用 %d 次", trCalls)
	}
}

// TestApplySoftRateCooldownByKind：限流冷却时长要按错误性质区分 ——
//   - TraeWork 4011（可能是瞬时网关限流）：短冷 30s，1~3 分钟恢复后立刻接回来；
//   - WorkBuddy 14018「额度已用尽」：额度耗尽，短冷却只会每 30s 白打一遍，
//     用较长的 ErrCooldown（10m）。
func TestApplySoftRateCooldownByKind(t *testing.T) {
	cases := []struct {
		name   string
		msg    string
		reason string
		min    time.Duration
	}{
		{"4011", `{"code":4011,"message":"access_rejected [U002]"}`, "上游限流(4011)", 30 * time.Second},
		{"solo-4011", `solo error code=4011 msg=requests have exceeded the rate limit`, "上游限流(4011)", 30 * time.Second},
		{"quota", `{"error":{"data":{"code":14018,"msg":"额度已用尽，请访问以下链接，购买加量包以获取更多额度"}}}`, "额度已用尽", 10 * time.Minute},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at", ExpiresAt: 9999999999})
			rt := &Runtime{Kind: provider.WorkBuddy, Pool: p}
			h := NewHandler(Config{Pool: p, Upstream: upstream.New()})
			h.applySoftRate(rt, "u1", "m", tc.msg)
			st, _ := p.Status("u1")
			if !st.Cooling || st.Reason != tc.reason {
				t.Fatalf("status=%+v want reason=%q", st, tc.reason)
			}
			if d := time.Until(st.Until); d < tc.min-time.Second || d > tc.min+2*time.Second {
				t.Fatalf("冷却时长≈%s，期望≈%s", d.Round(time.Second), tc.min)
			}
		})
	}
}

// TestModelUnavailableRemovedFromCandidatesAndList：TraeWork 对「summary」这类伪模型
// 恒回 HTTP 200 + event:error {"code":4023,"message":"model summary is unavailable for
// current mode"}（实测 2026-12-29 共 234 次）。该错误与账号无关、换号永远失败，
// 必须从 /v1/models 与 auto-* 候选清单里摘掉，否则每次请求都要先白试一遍
// （1 个候选 × 最多 N 个账号）。
func TestModelUnavailableRemovedFromCandidatesAndList(t *testing.T) {
	const models = `{"config_info_list":[
		{"config_name":"summary","display_config":{"display_name":"Summary"},"display_contact_config":"{\"consumption_rate\":{\"data\":{\"rate\":0.1}}}"},
		{"config_name":"model-b","display_config":{"display_name":"B"},"display_contact_config":"{\"consumption_rate\":{\"data\":{\"rate\":0.2}}}"}
	]}`
	var calls map[string]int
	tr, hostCalls := traeModelCallsHost(t, models, func(m string, w http.ResponseWriter, c map[string]int) {
		if m == "summary" {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("event:error\ndata:{\"code\":4023,\"message\":\"model summary is unavailable for current mode\",\"extra\":null}\n\n"))
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"hi\"},\"index\":0}],\"object\":\"chat.completion.chunk\"}\n\ndata: [DONE]\n\n"))
	})
	calls = hostCalls
	h, _ := traeOnlyHandler(t, tr)

	send := func() *httptest.ResponseRecorder {
		req := httptest.NewRequest("POST", "/v1/chat/completions",
			strings.NewReader(`{"model":"auto-nofree","messages":[{"role":"user","content":"hi"}]}`))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	if rec := send(); rec.Code != http.StatusOK {
		t.Fatalf("summary 不可用后应故障转移到 model-b，实际 code=%d body=%s", rec.Code, rec.Body)
	}
	if calls["summary"] != 1 || calls["model-b"] != 1 {
		t.Fatalf("应先试 summary（4023）再试 model-b，实际 calls=%v", calls)
	}

	// /v1/models 不再暴露这个调不通的模型。
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/v1/models", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("models code=%d body=%s", rec.Code, rec.Body)
	}
	if strings.Contains(rec.Body.String(), `"traework/summary"`) {
		t.Fatalf("不可用模型 summary 不应出现在 /v1/models: %s", rec.Body)
	}
	if !strings.Contains(rec.Body.String(), `"traework/model-b"`) {
		t.Fatalf("/v1/models 应仍列出 model-b: %s", rec.Body)
	}

	// 后续请求直接跳过 summary，不再白试。
	if rec := send(); rec.Code != http.StatusOK {
		t.Fatalf("第二次请求应直接走 model-b，实际 code=%d body=%s", rec.Code, rec.Body)
	}
	if calls["summary"] != 1 {
		t.Fatalf("第二次请求不应再试 summary，实际 calls=%v", calls)
	}
}

// TestUnavailableModelTriedOnceNotPerAccount：4023「当前模式不可用」与账号无关，
// 第一个账号发现后就必须换候选模型，不能再拿同一个模型去试其余账号
// （之前 switch 里写 break 只跳出 switch，结果每个账号都白打一次）。
func TestUnavailableModelTriedOnceNotPerAccount(t *testing.T) {
	calls := &traeAcctCalls{}
	tr := traeMultiAccountHost(t, testTraeTwoModels, calls, func(acct, m string, w http.ResponseWriter) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		if m == "model-a" {
			_, _ = w.Write([]byte("event:error\ndata:{\"code\":4023,\"message\":\"model model-a is unavailable for current mode\",\"extra\":null}\n\n"))
			return
		}
		_, _ = w.Write([]byte(testTraeOKBody))
	})
	h, p := traeMultiAccountHandler(t, tr, 3)
	p.SetCredits("tu1", 1000)
	p.SetCredits("tu2", 800)
	p.SetCredits("tu3", 600)

	req := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"auto-nofree","messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("model-a 不可用后应切到 model-b，实际 code=%d body=%s", rec.Code, rec.Body)
	}
	if got := calls.get("tu1", "model-a") + calls.get("tu2", "model-a") + calls.get("tu3", "model-a"); got != 1 {
		t.Fatalf("不可用模型只应被试探 1 次（不按账号重复），实际 %d 次", got)
	}
	if st, _ := p.Status("tu1"); st.Cooling {
		t.Fatalf("4023 与账号无关，不应冷却账号，实际 %+v", st)
	}
}

// autoModelsTestUpCounted 与 autoModelsTestUp 相同，但额外统计 chat 调用次数。
func autoModelsTestUpCounted(t *testing.T, modelsBody string, gotModel *string, calls *int) *upstream.Client {
	t.Helper()
	return &upstream.Client{
		HTTP: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if strings.HasSuffix(r.URL.Path, "/console/enterprises/personal/models") {
				return &http.Response{
					StatusCode: 200,
					Header:     http.Header{"Content-Type": []string{"application/json"}},
					Body:       io.NopCloser(strings.NewReader(modelsBody)),
				}, nil
			}
			b, _ := io.ReadAll(r.Body)
			var obj map[string]any
			_ = json.Unmarshal(b, &obj)
			*gotModel, _ = obj["model"].(string)
			(*calls)++
			return &http.Response{
				StatusCode: 200,
				Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
				Body:       io.NopCloser(strings.NewReader(sseOK)),
			}, nil
		})},
		ChatBaseCN:      "https://fake.example",
		BillingBaseCN:   "https://fake.example",
		ChatBaseGlobal:  "https://fake.example",
		BillingBaseGlob: "https://fake.example",
	}
}

// ---- 会话亲和：同一会话走同一账号，不同会话尽量分散 ----
//
// 决策（与用户对齐）：
//   - 会话身份 = 请求体 user 字段优先，其次 X-Session-Id 请求头，都没有则回退普通选号
//   - 同一会话的所有请求优先复用已绑定的健康账号
//   - 允许串用：绑定账号不可用（冷却/禁用）时回退普通选号
//   - 绑定仅存进程内存，重启后自动重新建立；绑定在成功服务后才固化

// TestSessionAffinitySameUserSticksToAccount：同一 user 连续请求在
// roundrobin 策略下仍复用同一账号（无亲和时轮换会转走）。
func TestSessionAffinitySameUserSticksToAccount(t *testing.T) {
	served := map[string]int{} // authz token -> count
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		served[authz]++
		return 200, sseOK, true
	})
	p := testPoolWith(
		&auth.Auth{UID: "a1", AccessToken: "ta1", ExpiresAt: 9999999999},
		&auth.Auth{UID: "a2", AccessToken: "ta2", ExpiresAt: 9999999999},
	)
	p.SetStrategy(pool.StrategyRoundRobin)
	h := NewHandler(Config{Pool: p, Upstream: up, MaxRotate: 1})

	do := func() {
		req := httptest.NewRequest("POST", "/v1/chat/completions",
			strings.NewReader(`{"model":"workbuddy/glm-5.2","user":"sess-1","messages":[{"role":"user","content":"hi"}]}`))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != 200 {
			t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
		}
	}
	do()
	do()
	// 两次都命中同一账号：同一 authz token 计数为 2，另一个为 0。
	if served["Bearer ta1"] != 2 && served["Bearer ta2"] != 2 {
		t.Fatalf("同一会话应复用同一账号，实际 served=%v", served)
	}
}

// TestSessionAffinityDifferentUsersSpread：两个不同 user 各绑定不同账号。
// roundrobin 下首请求 A→a1，B→a2，体现会话间分散。
func TestSessionAffinityDifferentUsersSpread(t *testing.T) {
	up := newFakeUpstream(t, func(authz string) (int, string, bool) { return 200, sseOK, true })
	p := testPoolWith(
		&auth.Auth{UID: "a1", AccessToken: "ta1", ExpiresAt: 9999999999},
		&auth.Auth{UID: "a2", AccessToken: "ta2", ExpiresAt: 9999999999},
	)
	p.SetStrategy(pool.StrategyRoundRobin)
	h := NewHandler(Config{Pool: p, Upstream: up, MaxRotate: 1})

	doFor := func(user, token string) {
		req := httptest.NewRequest("POST", "/v1/chat/completions",
			strings.NewReader(`{"model":"workbuddy/glm-5.2","user":"`+user+`","messages":[{"role":"user","content":"hi"}]}`))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != 200 {
			t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
		}
		// 该请求实际经 roundTripFunc 时捕获不到 user，改为在 fake 里按 token 数推断：
		// 这里直接验证两次调用后 a1、a2 各被用一次。
	}
	// 用 roundtrip 捕获"每次请求用的 token"
	recorded := []string{}
	up.HTTP = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		authz := r.Header.Get("Authorization")
		recorded = append(recorded, authz)
		return &http.Response{
			StatusCode: 200,
			Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
			Body:       io.NopCloser(strings.NewReader(sseOK)),
		}, nil
	})}
	doFor("sess-A", "ta1")
	doFor("sess-B", "ta2")
	if len(recorded) != 2 {
		t.Fatalf("want 2 calls, got %d", len(recorded))
	}
	if recorded[0] == recorded[1] {
		t.Fatalf("两个会话应分散到不同账号，实际=%v", recorded)
	}
}

// TestSessionAffinityHeaderFallback：请求体无 user 时，回退用 X-Session-Id 头
// 仍能绑定同一账号（兜底机制）。roundrobin 下同一会话应复用同一账号。
func TestSessionAffinityHeaderFallback(t *testing.T) {
	served := map[string]int{}
	hdrName := "X-Session-Id"
	up := &upstream.Client{
		HTTP: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			authz := r.Header.Get("Authorization")
			served[authz]++
			return &http.Response{
				StatusCode: 200,
				Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
				Body:       io.NopCloser(strings.NewReader(sseOK)),
			}, nil
		})},
		ChatBaseCN:      "https://fake.example",
		BillingBaseCN:   "https://fake.example",
		ChatBaseGlobal:  "https://fake.example",
		BillingBaseGlob: "https://fake.example",
	}
	p := testPoolWith(
		&auth.Auth{UID: "a1", AccessToken: "ta1", ExpiresAt: 9999999999},
		&auth.Auth{UID: "a2", AccessToken: "ta2", ExpiresAt: 9999999999},
	)
	p.SetStrategy(pool.StrategyRoundRobin)
	h := NewHandler(Config{Pool: p, Upstream: up, MaxRotate: 1})

	do := func() {
		req := httptest.NewRequest("POST", "/v1/chat/completions",
			strings.NewReader(`{"model":"workbuddy/glm-5.2","messages":[{"role":"user","content":"hi"}]}`))
		req.Header.Set(hdrName, "sess-hdr")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != 200 {
			t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
		}
	}
	do()
	do()
	if served["Bearer ta1"] != 2 && served["Bearer ta2"] != 2 {
		t.Fatalf("X-Session-Id 兜底应复用同一账号，实际 served=%v", served)
	}
}

// TestSessionLeastSessionsSpreadsAcrossAccounts：最少使用优先——3 个不同会话
// 首次选号应分散到 3 个不同账号（各账号当前绑定会话数最少者优先）。
func TestSessionLeastSessionsSpreadsAcrossAccounts(t *testing.T) {
	up := newFakeUpstream(t, func(authz string) (int, string, bool) { return 200, sseOK, true })
	p := testPoolWith(
		&auth.Auth{UID: "a1", AccessToken: "ta1", ExpiresAt: 9999999999},
		&auth.Auth{UID: "a2", AccessToken: "ta2", ExpiresAt: 9999999999},
		&auth.Auth{UID: "a3", AccessToken: "ta3", ExpiresAt: 9999999999},
	)
	p.SetStrategy(pool.StrategyRoundRobin)
	h := NewHandler(Config{Pool: p, Upstream: up, MaxRotate: 1})

	// roundtrip 记录每个会话实际用到的账号 token
	assigned := map[string]string{}
	up.HTTP = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		authz := r.Header.Get("Authorization")
		// 无法从 roundtrip 读到 session；改用 pick 日志不现实。改为在请求路径外记录：
		// 每个请求用 authz 标识账号即可——但 session 关联要区分。
		// 这里仅记录用了哪些账号（去重集合），配合 pick 日志确认分散。
		assigned[authz] = ""
		return &http.Response{
			StatusCode: 200,
			Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
			Body:       io.NopCloser(strings.NewReader(sseOK)),
		}, nil
	})}

	for _, u := range []string{"s-1", "s-2", "s-3"} {
		req := httptest.NewRequest("POST", "/v1/chat/completions",
			strings.NewReader(`{"model":"workbuddy/glm-5.2","user":"`+u+`","messages":[{"role":"user","content":"hi"}]}`))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != 200 {
			t.Fatalf("%s code=%d body=%s", u, rec.Code, rec.Body)
		}
	}
	if len(assigned) != 3 {
		t.Fatalf("3 个会话应分散到 3 个不同账号，实际用了 %d 个: %v", len(assigned), assigned)
	}
}

// ---- 调用者展示：SessionsFor / LastCaller ----

func TestCallerTrackingAndPausedSkip(t *testing.T) {
	up := newFakeUpstream(t, func(authz string) (int, string, bool) { return 200, sseOK, true })
	p := testPoolWith(
		&auth.Auth{UID: "a1", AccessToken: "ta1", ExpiresAt: 9999999999},
		&auth.Auth{UID: "a2", AccessToken: "ta2", ExpiresAt: 9999999999},
	)
	h := NewHandler(Config{Pool: p, Upstream: up, MaxRotate: 1})

	req := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"workbuddy/glm-5.2","user":"sess-xyz","messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	// 找出实际被选中的账号
	var used string
	for _, uid := range []string{"a1", "a2"} {
		if cs := h.SessionsFor(provider.WorkBuddy, uid); len(cs) == 1 && cs[0] == "sess-xyz" {
			used = uid
		}
	}
	if used == "" {
		t.Fatal("SessionsFor 应返回绑定的会话 sess-xyz")
	}
	st, _ := p.Status(used)
	if st.LastCaller != "sess-xyz" {
		t.Fatalf("LastCaller=%q want sess-xyz", st.LastCaller)
	}

	// 停用该账号后不得再选它（即使它是唯一有绑定的）
	p.SetPaused(used, true)
	other := "a1"
	if used == "a1" {
		other = "a2"
	}
	for i := 0; i < 3; i++ {
		req := httptest.NewRequest("POST", "/v1/chat/completions",
			strings.NewReader(`{"model":"workbuddy/glm-5.2","user":"sess-xyz","messages":[{"role":"user","content":"hi"}]}`))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != 200 {
			t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
		}
	}
	if st2, _ := p.Status(other); st2.LastCaller != "sess-xyz" {
		t.Fatalf("停用账号后应改用 %s，其 LastCaller=%q", other, st2.LastCaller)
	}
	if cs := h.SessionsFor(provider.WorkBuddy, other); len(cs) != 1 || cs[0] != "sess-xyz" {
		t.Fatalf("会话应改绑到 %s，实际 %v", other, cs)
	}
}

// ---- 模型 ID 不存在：不得拖累账号池 ----
//
// 回归背景（真实事故）：上游按「模型 ID」精确匹配且区分大小写。
// 用户在 models.json 里填了上游的**显示名**（如 Deepseek-V4.1-Flash），
// 而上游真实 ID 是 deepseek-v4.1-flash，于是每次请求都返回
//
//	400 {"code":11102,"msg":"model [Deepseek-V4.1-Flash] service info not found"}
//
// 旧实现把 11102 当"其他 4xx"，走 default 分支 -> NoteError。
// 每次请求轮换 3 个账号、各记 1 次错误，第 3 轮就把 5 个 workbuddy 账号
// 全部冷却 10 分钟（面板显示"冷却中（consecutive errors 至 …）"）。
//
// 正确行为：这是**请求方参数错误**，换任何账号都一样 ->
//  1. 不计 errCount、不冷却账号
//  2. 立即停止轮换（只试 1 次）
//  3. 以 400 + model_not_available 明确告知，而不是 503 "账号不可用"
func TestBadModelDoesNotCooldownAccounts(t *testing.T) {
	var calls int
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		calls++
		return 400, `{"code":11102,"msg":"model [Deepseek-V4.1-Flash] service info not found"}`, false
	})
	a1 := &auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999}
	a2 := &auth.Auth{UID: "u2", AccessToken: "at2", ExpiresAt: 9999999999}
	a3 := &auth.Auth{UID: "u3", AccessToken: "at3", ExpiresAt: 9999999999}
	p := testPoolWith(a1, a2, a3)
	// ErrThreshold=1：若仍会计数，第一次就能把账号冷却，问题立刻暴露。
	h := NewHandler(Config{Pool: p, Upstream: up, MaxRotate: 3, ErrThreshold: 1, ErrCooldown: time.Hour})

	req := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"workbuddy/Deepseek-V4.1-Flash","messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("模型不存在应返回 400，实际 %d body=%s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "model_not_available") {
		t.Errorf("错误码应为 model_not_available，实际 body=%s", rec.Body.String())
	}
	if calls != 1 {
		t.Errorf("应只试 1 次即停止（换号无用），实际调用上游 %d 次", calls)
	}
	for _, au := range []*auth.Auth{a1, a2, a3} {
		st, ok := p.Status(au.UID)
		if !ok {
			t.Fatalf("账号 %s 丢失", au.UID)
		}
		if st.Cooling {
			t.Errorf("账号 %s 被错误冷却（reason=%q until=%v）—— 模型名错误与账号无关",
				au.UID, st.Reason, st.Until)
		}
		if st.Disabled {
			t.Errorf("账号 %s 被错误禁用", au.UID)
		}
		if st.ErrCount != 0 {
			t.Errorf("账号 %s errCount=%d，应为 0", au.UID, st.ErrCount)
		}
	}
}

// 对照测试：**普通** 4xx（不是模型不存在）仍必须走 errCount -> 冷却。
// 防止上面的修复把账号保护机制一并改坏（"别的账号的错"仍要隔离）。
func TestGenericClientErrorStillCooldownsAccounts(t *testing.T) {
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		return 400, `{"code":9999,"msg":"some unrelated bad request"}`, false
	})
	a1 := &auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999}
	p := testPoolWith(a1)
	h := NewHandler(Config{Pool: p, Upstream: up, MaxRotate: 1, ErrThreshold: 1, ErrCooldown: time.Hour})

	req := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"workbuddy/glm-5.2","messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	st, _ := p.Status("u1")
	if !st.Cooling {
		t.Errorf("普通 4xx 达到阈值后应冷却账号，实际 cooling=%v reason=%q", st.Cooling, st.Reason)
	}
}

// ★ D1 回归：11103「后端不支持」与 11102 同族，也不得拖累账号池。
//
// 回归背景（真实事故，2026-10-02）：某模型 ID 存在但不支持当前调用方式
// （如非流式），上游返回
//
//	400 {"code":11103,"msg":"Backend [hunyuan-stream] is not supported"}
//
// 旧实现只按文案匹配（`service info not found` 等），`is not supported`
// 不在其中、业务码也没判 → 落到 default 分支 → NoteError，
// 一次调用就让 3 个账号各 +1 errCount。正确行为同 11102：
// 不计数、不冷却、只试 1 次、以 400 明确返回。
func TestBackendUnsupportedDoesNotCooldownAccounts(t *testing.T) {
	var calls int
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		calls++
		return 400, `{"code":11103,"msg":"Backend [hunyuan-stream] is not supported"}`, false
	})
	a1 := &auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999}
	a2 := &auth.Auth{UID: "u2", AccessToken: "at2", ExpiresAt: 9999999999}
	a3 := &auth.Auth{UID: "u3", AccessToken: "at3", ExpiresAt: 9999999999}
	p := testPoolWith(a1, a2, a3)
	h := NewHandler(Config{Pool: p, Upstream: up, MaxRotate: 3, ErrThreshold: 1, ErrCooldown: time.Hour})

	req := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"workbuddy/hunyuan-stream","messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("后端不支持应返回 400，实际 %d body=%s", rec.Code, rec.Body.String())
	}
	if calls != 1 {
		t.Errorf("应只试 1 次即停止（换号无用），实际调用上游 %d 次", calls)
	}
	for _, au := range []*auth.Auth{a1, a2, a3} {
		st, ok := p.Status(au.UID)
		if !ok {
			t.Fatalf("账号 %s 丢失", au.UID)
		}
		if st.Cooling {
			t.Errorf("账号 %s 被错误冷却（reason=%q）—— 11103 与账号无关",
				au.UID, st.Reason)
		}
		if st.ErrCount != 0 {
			t.Errorf("账号 %s errCount=%d，应为 0", au.UID, st.ErrCount)
		}
	}
}
