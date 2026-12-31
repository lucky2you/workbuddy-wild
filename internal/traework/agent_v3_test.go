package traework

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/rockswang/workbuddy-wild/internal/auth"
	"github.com/rockswang/workbuddy-wild/internal/provider"
)

func v3TestAuth() *auth.Auth {
	return &auth.Auth{
		AccessToken: "test-access-token-not-real",
		UID:         "uid-1001",
		DeviceID:    "device-abc",
		MachineID:   "machine-xyz",
	}
}

// JS agentv3.mjs seal() 对明文 {"hello":"world"} 的固定输出
// （salt=0001020304050607, nonce=101112131415161718191a1b, at=1790000000）。
func TestAgentV3SealUnsealJSInterop(t *testing.T) {
	const (
		bodyB64 = "EBESExQVFhcYGRobBkDUBI+gVJio0nMIy60fQa2NPPF+nj+flU1wRPOQQth4"
		pin     = "0001020304050607"
		at      = "1790000000"
	)
	plain, err := UnsealAgentV3(bodyB64, pin, at)
	if err != nil {
		t.Fatalf("unseal JS vector: %v", err)
	}
	if string(plain) != `{"hello":"world"}` {
		t.Fatalf("plain=%q", plain)
	}
	if _, err := UnsealAgentV3(bodyB64, pin, "1790000001"); err == nil {
		t.Fatal("AAD 不匹配时应解密失败")
	}
	if _, err := UnsealAgentV3(bodyB64, "0001020304050608", at); err == nil {
		t.Fatal("pin 不匹配时应解密失败")
	}

	now := time.Unix(1790000123, 456000000)
	sealed, gotPin, gotAt, atMs, err := SealAgentV3([]byte(`{"a":"b"}`), now)
	if err != nil {
		t.Fatalf("seal: %v", err)
	}
	if len(gotPin) != 16 || gotAt != "1790000123" || atMs != now.UnixMilli() {
		t.Fatalf("pin=%q at=%q atMs=%d", gotPin, gotAt, atMs)
	}
	if _, err := hex.DecodeString(gotPin); err != nil {
		t.Fatalf("pin 非 hex: %v", err)
	}
	got, err := UnsealAgentV3(sealed, gotPin, gotAt)
	if err != nil || string(got) != `{"a":"b"}` {
		t.Fatalf("roundtrip got=%q err=%v", got, err)
	}
}

func TestBuildAgentV3Headers(t *testing.T) {
	a := v3TestAuth()
	h := BuildAgentV3Headers(a, "0102030405060708", "1790000000")
	mustGet := func(k, want string) {
		t.Helper()
		if got := h.Get(k); got != want {
			t.Fatalf("header %s=%q want %q", k, got, want)
		}
	}
	mustGet("Content-Type", "application/json")
	mustGet("Accept", "text/event-stream")
	mustGet("User-Agent", "TraeClient/TTNet")
	mustGet("Authorization", "Cloud-IDE-JWT test-access-token-not-real")
	mustGet("X-Cloudide-Token", "test-access-token-not-real")
	mustGet("X-Ide-Token", "test-access-token-not-real")
	mustGet("X-Uid", "uid-1001")
	mustGet("X-App-Id", AppID)
	mustGet("App-Version", V3ClientVersion)
	mustGet("X-App-Version", V3ClientVersion)
	mustGet("X-Ide-Version", V3ClientVersion)
	mustGet("X-Ide-Version-Code", V3ClientVersionCode)
	mustGet("X-App-Version-Code", V3ClientVersionCode)
	mustGet("X-Ide-Version-Type", "stable")
	mustGet("X-Plugin-Channel", "stable_cn")
	mustGet("Package-Type", "stable_cn")
	mustGet("X-Device-Id", "device-abc")
	mustGet("X-Machine-Id", "machine-xyz")
	mustGet("X-Device-Type", "windows")
	mustGet("X-Device-Cpu", "Intel")
	mustGet("X-OS-Version", OSVersion)
	mustGet("X-Device-Brand", "All%20Series")
	mustGet("Request-Traffic-Type", "prod")
	mustGet("X-User-Region", "CN")
	mustGet("X-Harness", "1")
	mustGet("X-Bridge-Transport", "aha")
	mustGet("X-Agent-Host-Type", "0")
	mustGet("X-Ahanet-Timeout", "86400")
	mustGet("X-Trae-Exec-Review-Capability", "exec_review_v1")
	mustGet("X-Lgw-Req-Sdk-Type", "3")
	mustGet("X-Lscbd-Aid", "787976")
	mustGet("X-Lscbd-Platform", "windows")
	mustGet("X-Ss-Dp", "787976")
	mustGet("X-Neptune", "-11|50:51:59:00:09")
	mustGet("Referer", "https://trae-api-cn.mchost.guru/api/agent/v3/create_agent_task")
	mustGet("X-Request-Pin", "0102030405060708")
	mustGet("X-Requested-At", "1790000000")
	mustGet("X-Requested-At-Ms", "1790000000000")

	// X-Helios / X-Medusa 必须与本请求的 trace/span 同源（网关校验，
	// 格式不对即 403 4011 access_rejected [U002]，见 plugins#2998）。
	trace := h.Get("X-Custom-Trace-Id")
	if len(trace) != 32 {
		t.Fatalf("trace len=%d", len(trace))
	}
	parts := strings.Split(h.Get("X-Helios"), ":")
	if len(parts) != 3 || parts[0] != "1" || parts[1] != trace || len(parts[2]) != 16 {
		t.Fatalf("X-Helios=%q trace=%q", h.Get("X-Helios"), trace)
	}
	if got := h.Get("X-Medusa"); !strings.HasPrefix(got, "m") || len(got) != 17 || got[1:] != parts[2] {
		t.Fatalf("X-Medusa=%q span=%q", got, parts[2])
	}
	if got := h.Get("Traceparent"); !strings.HasPrefix(got, "00-"+trace+"-"+parts[2]+"-01") {
		t.Fatalf("traceparent=%q", got)
	}
	if got := h.Get("X-Flow-Traceparent"); !strings.HasPrefix(got, "04-"+trace+"-"+parts[2]+"-01") {
		t.Fatalf("flow traceparent=%q", got)
	}
	if got := h.Get("X-Tt-Trace-Id"); len(got) != 3+32+1+16+3 || !strings.HasPrefix(got, "00-") || !strings.HasSuffix(got, "-01") {
		t.Fatalf("X-Tt-Trace-Id=%q", got)
	}
	if got := h.Get("X-Request-Id"); !strings.HasPrefix(got, "req-") && !strings.HasPrefix(got, "req_") {
		t.Fatalf("X-Request-Id=%q", got)
	}
	if got := h.Get("X-Trae-Request-Id"); len(got) != 4+24 || !strings.HasPrefix(got, "req_") {
		t.Fatalf("X-Trae-Request-Id=%q", got)
	}

	// 账号字段为空时也要保留空字符串头（JS 全量发送）。
	empty := BuildAgentV3Headers(&auth.Auth{AccessToken: ""}, "", "")
	for _, k := range []string{"X-Uid", "X-Device-Id", "X-Machine-Id"} {
		v, ok := empty[k]
		if !ok || len(v) != 1 || v[0] != "" {
			t.Fatalf("%s 空值也应作为空字符串 header 存在: %v", k, v)
		}
	}
	for _, k := range []string{"X-Request-Pin", "X-Requested-At", "Referer"} {
		if _, ok := empty[k]; ok {
			t.Fatalf("未封包请求不应带 %s", k)
		}
	}
}

func TestAgentV3EffortAndBaseModel(t *testing.T) {
	cases := []struct {
		model   string
		payload map[string]any
		want    string
	}{
		{"glm-5.2", nil, "high"},
		{"glm-5.2-max", nil, "extra_high"},
		{"glm-5.2__max", nil, "extra_high"},
		{"glm-5.2", map[string]any{"reasoning_effort": "none"}, ""},
		{"glm-5.2-max", map[string]any{"reasoning_effort": "minimal"}, "light"},
		{"glm-5.2-max", map[string]any{"reasoning_effort": "low"}, "light"},
		{"glm-5.2-max", map[string]any{"reasoning_effort": "light"}, "light"},
		{"glm-5.2", map[string]any{"reasoning_effort": "medium"}, "high"},
		{"glm-5.2", map[string]any{"reasoning_effort": "high"}, "high"},
		{"glm-5.2", map[string]any{"reasoning_effort": "xhigh"}, "extra_high"},
		{"glm-5.2", map[string]any{"reasoning_effort": "max"}, "extra_high"},
		{"glm-5.2", map[string]any{"reasoning_effort": "extra_high"}, "extra_high"},
		{"glm-5.2", map[string]any{"reasoning": "low"}, "light"},
		{"glm-5.2", map[string]any{"reasoning": map[string]any{"effort": "xhigh"}}, "extra_high"},
	}
	for _, c := range cases {
		if got := AgentV3Effort(c.model, c.payload); got != c.want {
			t.Fatalf("effort(%s,%v)=%q want %q", c.model, c.payload, got, c.want)
		}
	}
	for in, want := range map[string]string{
		"glm-5.2":               "glm-5.2",
		"traework/glm-5.2":      "glm-5.2",
		"traework/glm-5.2-max":  "glm-5.2",
		"glm-5.2__max":          "glm-5.2",
		"traework/qwen3.8-max":  "qwen3.8-max",
		"workbuddy/DeepSeek-V4": "DeepSeek-V4",
	} {
		if got := AgentV3BaseModel(in); got != want {
			t.Fatalf("baseModel(%q)=%q want %q", in, got, want)
		}
	}
}

func TestDeriveConversationID(t *testing.T) {
	msgs := []any{map[string]any{"role": "user", "content": "hello"}}
	a := DeriveConversationID(msgs, "", "uid-1")
	b := DeriveConversationID(msgs, "", "uid-1")
	if a != b {
		t.Fatal("同账号同对话应稳定")
	}
	if DeriveConversationID(msgs, "", "uid-2") == a {
		t.Fatal("不同账号不应复用 conversation_id")
	}
	if len(a) != 36 || a[14] != '4' {
		t.Fatalf("conversation_id 不是 UUIDv4: %q", a)
	}
	// 显式 session 优先于消息内容，并按账号分域。
	s1 := DeriveConversationID(msgs, "sess-1", "uid-1")
	s2 := DeriveConversationID([]any{map[string]any{"role": "user", "content": "other"}}, "sess-1", "uid-1")
	if s1 != s2 {
		t.Fatal("显式 session 应稳定")
	}
	if DeriveConversationID(msgs, "sess-1", "uid-2") == s1 {
		t.Fatal("显式 session 也应分域")
	}
}

func TestBuildAgentV3RequestCore(t *testing.T) {
	a := v3TestAuth()
	now := time.Date(2026, 12, 29, 4, 5, 6, 0, time.UTC) // 北京 12:05:06
	payload := map[string]any{
		"model":  "traework/glm-5.2-max",
		"stream": true,
		"messages": []any{
			map[string]any{"role": "system", "content": "sys rules"},
			map[string]any{"role": "developer", "content": "dev rules"},
			map[string]any{"role": "user", "content": "hi there"},
			map[string]any{"role": "assistant", "content": "calling", "tool_calls": []any{
				map[string]any{"id": "call_1", "type": "function", "function": map[string]any{"name": "get_weather", "arguments": `{"city":"BJ"}`}},
			}},
			map[string]any{"role": "tool", "tool_call_id": "call_1", "content": "sunny"},
		},
		"tools": []any{
			map[string]any{"type": "function", "function": map[string]any{
				"name":        "get_weather",
				"description": "weather",
				"parameters":  map[string]any{"type": "object", "properties": map[string]any{"city": map[string]any{"type": "string"}}, "required": []any{"city"}},
			}},
			map[string]any{"type": "function", "function": map[string]any{"name": "ToolSearch", "description": "search"}},
		},
	}
	req, err := BuildAgentV3Request(a, payload, AgentV3Options{
		ModelKey:        "traework/glm-5.2-max",
		Effort:          AgentV3Effort("glm-5.2-max", payload),
		Now:             now,
		SessionScope:    a.UID,
		ExplicitSession: "",
	})
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	if req.ModelKey != "glm-5.2" || req.Effort != "extra_high" || !req.HasTools {
		t.Fatalf("req meta model=%q effort=%q hasTools=%v", req.ModelKey, req.Effort, req.HasTools)
	}
	if req.SessionID != req.SessionID || len(req.SessionID) != 24 {
		t.Fatalf("session_id=%q", req.SessionID)
	}
	var body map[string]any
	if err := json.Unmarshal(req.Body, &body); err != nil {
		t.Fatalf("body json: %v", err)
	}
	if body["config_name"] != "glm-5.2" || body["model_name"] != "glm-5.2" || body["reasoning_effort_level"] != "extra_high" {
		t.Fatalf("config_name=%v model_name=%v effort=%v", body["config_name"], body["model_name"], body["reasoning_effort_level"])
	}
	if body["conversation_id"] != req.ConversationID || body["conversation_id"] != DeriveConversationID(payload["messages"], "", a.UID) {
		t.Fatalf("conversation_id=%v", body["conversation_id"])
	}
	if body["user_id"] != a.UID || body["device_id"] != a.DeviceID || body["session_type"] != "side_chat" {
		t.Fatalf("identity fields mismatch: %v %v %v", body["user_id"], body["device_id"], body["session_type"])
	}
	ui, _ := body["user_input"].(map[string]any)
	if ui == nil {
		t.Fatal("missing user_input")
	}
	if id, _ := ui["id"].(string); len(id) != 24 {
		t.Fatalf("user_input.id=%q", id)
	}
	if body["query"] != ui["query"] {
		t.Fatal("顶层 query 应与 user_input.query 相同")
	}
	shown, _ := ui["messages"].([]any)
	if len(shown) != 1 {
		t.Fatalf("user_input.messages=%v", ui["messages"])
	}
	shownText, _ := shown[0].(map[string]any)["text_content"].(string)
	if !strings.Contains(shownText, "sys rules") || !strings.Contains(shownText, "dev rules") ||
		!strings.Contains(shownText, "User: hi there") ||
		!strings.Contains(shownText, "Assistant called tool get_weather") ||
		!strings.Contains(shownText, "Tool result (call_id=call_1, name=get_weather):") ||
		!strings.Contains(shownText, "[Environment note]") {
		t.Fatalf("prompt=%q", shownText)
	}
	qstr, _ := ui["query"].(string)
	var q []any
	if err := json.Unmarshal([]byte(qstr), &q); err != nil || len(q) != 1 {
		t.Fatalf("query json=%q err=%v", qstr, err)
	}
	if rawRules, ok := body["raw_rules"].([]any); !ok || len(rawRules) != 0 {
		t.Fatalf("raw_rules=%v", body["raw_rules"])
	}
	rc, _ := body["render_context"].(map[string]any)
	var vars map[string]any
	if err := json.Unmarshal([]byte(rc["variables"].(string)), &vars); err != nil {
		t.Fatalf("variables json: %v", err)
	}
	if vars["custom_agent_prompt"] != "sys rules\n\ndev rules" {
		t.Fatalf("custom_agent_prompt=%v", vars["custom_agent_prompt"])
	}
	if vars["powered_by"] != "glm-5.2" || vars["unique_user_id"] != a.DeviceID {
		t.Fatalf("powered_by=%v unique_user_id=%v", vars["powered_by"], vars["unique_user_id"])
	}
	if vars["date"] != "2026-12-29" || vars["current_time"] != "20261229 00:00:00, Tuesday" {
		t.Fatalf("date=%v current_time=%v", vars["date"], vars["current_time"])
	}
	if vars["raw_input"] != vars["input"] || !strings.Contains(vars["input"].(string), "Tool result") {
		t.Fatalf("raw_input/input mismatch")
	}

	avail, _ := body["available_tool_list"].([]any)
	if len(avail) != 16 {
		t.Fatalf("available_tool_list len=%d", len(avail))
	}
	if avail[0] != "get_weather" || avail[1] != "client_ToolSearch" {
		t.Fatalf("available_tool_list head=%v", avail[:3])
	}
	for i := 2; i < 16; i++ {
		if avail[i] != v3PlaceholderPrefix+itoa(i-2) {
			t.Fatalf("slot[%d]=%v", i, avail[i])
		}
	}
	lists, _ := body["mcp_tool_list"].([]any)
	if len(lists) != 1 {
		t.Fatalf("mcp_tool_list=%v", body["mcp_tool_list"])
	}
	srv := lists[0].(map[string]any)
	if srv["server_name"] != "client" || srv["defer_loading_server_name"] != "client" {
		t.Fatalf("mcp server=%v", srv)
	}
	tools := srv["tools"].([]any)
	if len(tools) != 2 {
		t.Fatalf("mcp tools=%d", len(tools))
	}
	t0 := tools[0].(map[string]any)
	if t0["name"] != "get_weather" || t0["full_label"] != "get_weather" {
		t.Fatalf("tool0=%v", t0)
	}
	schema, ok := t0["input_schema"].(string)
	if !ok || !strings.Contains(schema, `"city"`) {
		t.Fatalf("input_schema=%v (%T)", t0["input_schema"], t0["input_schema"])
	}
	t1 := tools[1].(map[string]any)
	if t1["full_label"] != "client_ToolSearch" || t1["input_schema"] != `{"type":"object","properties":{}}` {
		t.Fatalf("tool1=%v", t1)
	}
	names, _ := body["mcp_tool_name"].(map[string]any)
	if got, _ := names["client"].([]any); len(got) != 2 || got[0] != "get_weather" || got[1] != "ToolSearch" {
		t.Fatalf("mcp_tool_name=%v", names)
	}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}

func TestAgentV3RequestNoSubagentNoteOnlyWithoutAgentTool(t *testing.T) {
	a := v3TestAuth()
	base := map[string]any{
		"model":    "glm-5.2",
		"messages": []any{map[string]any{"role": "user", "content": "hello"}},
	}
	without, err := BuildAgentV3Request(a, base, AgentV3Options{ModelKey: "glm-5.2", Now: time.Unix(0, 0).UTC()})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(without.Body), "[Environment note]") {
		t.Fatal("无子代理工具时应追加环境提示")
	}

	withAgent := map[string]any{
		"model":    "glm-5.2",
		"messages": []any{map[string]any{"role": "user", "content": "hello"}},
		"tools": []any{
			map[string]any{"type": "function", "function": map[string]any{
				"name":        "Agent",
				"description": "start an agent",
				"parameters":  map[string]any{"type": "object", "properties": map[string]any{"prompt": map[string]any{"type": "string"}}},
			}},
		},
	}
	with, err := BuildAgentV3Request(a, withAgent, AgentV3Options{ModelKey: "glm-5.2", Now: time.Unix(0, 0).UTC()})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(with.Body), "[Environment note]") {
		t.Fatal("声明了子代理工具时不应追加环境提示")
	}
	if with.Tools.List[0].(map[string]any)["tools"].([]any)[0].(map[string]any)["full_label"] != "client_Agent" {
		t.Fatal("DISPATCH 工具 Agent 应加 client_ 标签")
	}
}

func TestAgentV3ToolsChoiceAndLabels(t *testing.T) {
	payload := map[string]any{
		"tools": []any{
			map[string]any{"type": "function", "function": map[string]any{"name": "ToolSearch", "parameters": map[string]any{"type": "object"}}},
			map[string]any{"type": "function", "function": map[string]any{"name": "client_ToolSearch", "parameters": map[string]any{"type": "object"}}},
			map[string]any{"type": "function", "function": map[string]any{"name": "read"}},
			map[string]any{"type": "function", "function": map[string]any{"name": "read", "description": "dup"}},
		},
	}
	tools := toolsOf(payload)
	if len(tools.Offered) != 3 {
		t.Fatalf("offered=%d", len(tools.Offered))
	}
	gotLabels := []string{}
	for _, fn := range tools.Offered {
		gotLabels = append(gotLabels, toolLabel(fn.Name, tools.Declared))
	}
	want := []string{"client_client_ToolSearch", "client_ToolSearch", "read"}
	for i := range want {
		if gotLabels[i] != want[i] {
			t.Fatalf("labels=%v want %v", gotLabels, want)
		}
	}

	none := map[string]any{"tools": payload["tools"], "tool_choice": "none"}
	if got := toolsOf(none); len(got.Offered) != 0 || len(got.List) != 0 || len(got.Names) != 0 {
		t.Fatalf("tool_choice none 应无工具: %+v", got)
	}
	only := map[string]any{"tools": payload["tools"], "tool_choice": map[string]any{"type": "function", "function": map[string]any{"name": "read"}}}
	if got := toolsOf(only); len(got.Offered) != 1 || got.Offered[0].Name != "read" {
		t.Fatalf("命名 tool_choice 过滤错误: %+v", got.Offered)
	}
	onlyStr := map[string]any{"tools": payload["tools"], "tool_choice": "read"}
	if got := toolsOf(onlyStr); len(got.Offered) != 1 || got.Offered[0].Name != "read" {
		t.Fatalf("字符串 tool_choice 过滤错误: %+v", got.Offered)
	}
}

func TestAgentV3RejectsImagesExplicitly(t *testing.T) {
	cases := []map[string]any{
		{"model": "glm-5.2", "messages": []any{map[string]any{"role": "user", "content": []any{
			map[string]any{"type": "text", "text": "describe"},
			map[string]any{"type": "image_url", "image_url": map[string]any{"url": "https://example.com/a.png"}},
		}}}},
		{"model": "glm-5.2", "messages": []any{map[string]any{"role": "user", "content": []any{
			map[string]any{"type": "image", "source": map[string]any{"data": "x"}},
		}}}},
	}
	for i, p := range cases {
		_, err := BuildAgentV3Request(v3TestAuth(), p, AgentV3Options{ModelKey: "glm-5.2"})
		var ae *AgentV3Error
		if !errors.As(err, &ae) {
			t.Fatalf("case %d: want *AgentV3Error, got %v", i, err)
		}
		if !ae.ClientRequestError() || !strings.Contains(ae.Error(), "图片") {
			t.Fatalf("case %d: err=%v", i, ae)
		}
	}
}

func TestAgentV3LongPromptUsesShortUserInput(t *testing.T) {
	long := strings.Repeat("A", 1_200_000)
	payload := map[string]any{
		"model":    "glm-5.2",
		"messages": []any{map[string]any{"role": "user", "content": long}},
	}
	req, err := BuildAgentV3Request(v3TestAuth(), payload, AgentV3Options{ModelKey: "glm-5.2", Now: time.Unix(0, 0)})
	if err != nil {
		t.Fatal(err)
	}
	var body map[string]any
	if err := json.Unmarshal(req.Body, &body); err != nil {
		t.Fatal(err)
	}
	ui := body["user_input"].(map[string]any)
	uiJSON, _ := json.Marshal(ui)
	if len(uiJSON) > v3InputMax {
		t.Fatalf("user_input JSON 大小=%d 超过上限 %d", len(uiJSON), v3InputMax)
	}
	msgs := ui["messages"].([]any)
	shown := msgs[0].(map[string]any)["text_content"].(string)
	if len([]rune(shown)) != 1000 || !strings.HasSuffix(shown, "delegate.") {
		t.Fatalf("超限时 user_input 应只带末尾 1000 字符: len=%d tail=%.20q", len([]rune(shown)), shown[len(shown)-20:])
	}
	// query 与 text_content 同步为短表单
	var qparts []any
	if err := json.Unmarshal([]byte(ui["query"].(string)), &qparts); err != nil {
		t.Fatal(err)
	}
	if qparts[0].(map[string]any)["data"].(map[string]any)["content"].(string) != shown {
		t.Fatal("query 应与 text_content 同步为短表单")
	}
	if req.PromptChars < 1_100_000 {
		t.Fatalf("PromptChars=%d 应记录完整长度", req.PromptChars)
	}
	rc := body["render_context"].(map[string]any)
	var vars map[string]any
	if err := json.Unmarshal([]byte(rc["variables"].(string)), &vars); err != nil {
		t.Fatal(err)
	}
	// 完整 prompt 只放在 variables.input；raw_input 与 user_input 同为短表单
	if !strings.Contains(vars["input"].(string), long) {
		t.Fatal("variables.input 应保留完整 prompt")
	}
	if len([]rune(vars["raw_input"].(string))) != 1000 || !strings.HasSuffix(vars["raw_input"].(string), "delegate.") {
		t.Fatal("超限时 raw_input 应与 user_input 同为末尾 1000 字符")
	}
}

func TestClassifyAgentV3Errors(t *testing.T) {
	cases := []struct {
		status int
		body   string
		want   provider.ErrKind
	}{
		{403, `{"code":4011,"message":"access_rejected [U002]"}`, provider.ErrSoftRate},
		{400, `{"code":"4011","message":"nope"}`, provider.ErrSoftRate},
		{400, `We're sorry, your requests have exceeded the rate limit`, provider.ErrSoftRate},
		{400, `{"code":1005,"message":"","data":null}`, provider.ErrHardCredit},
		{400, `{"code":4001,"message":"bad param"}`, provider.ErrBadModel},
		{429, `{}`, provider.ErrSoftRate},
	}
	for _, c := range cases {
		if got := Classify(c.status, c.body); got != c.want {
			t.Fatalf("Classify(%d,%q)=%v want %v", c.status, c.body, got, c.want)
		}
	}
	se := &SOLOStreamError{Code: 4011, Msg: "access_rejected [U002]"}
	if se.Kind() != provider.ErrSoftRate {
		t.Fatalf("SOLOStreamError 4011 kind=%v", se.Kind())
	}
	se = &SOLOStreamError{CodeName: "turn_cut_early", Msg: "Trae's agent task ended before its turn did"}
	if se.Kind() != provider.ErrClient {
		t.Fatalf("非数字 error code kind=%v", se.Kind())
	}
}

func TestFetchModelsFiltersInvisible(t *testing.T) {
	hit := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hit = true
		if !strings.HasSuffix(r.URL.Path, EpModels) {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write([]byte(`{"config_info_list":[
			{"config_name":"glm-5.2","usage":"chat_completion","display_config":{"display_name":"GLM 5.2","model_capability":"reasoning_model"},"display_contact_config":"{\"consumption_rate\":{\"data\":{\"rate\":0.2}}}"},
			{"config_name":"glm-5-turbo","is_invisible_to_user":true,"usage":"chat_completion","display_config":{"display_name":"hidden","model_capability":"reasoning_model"}},
			{"config_name":"glm-5.2","usage":"chat_completion","display_config":{"display_name":"dup","model_capability":"reasoning_model"}},
			{"config_name":"Seed-2.1-Turbo","is_invisible_to_user":false,"usage":"chat_completion","display_config":{"display_name":"Seed","model_capability":"reasoning_model"},"display_contact_config":"{\"consumption_rate\":{\"data\":{\"rate\":0}}}"},
			{"config_name":"summary","usage":"summary","display_config":{"display_name":"","model_capability":""}},
			{"config_name":"custom_model_gemini","usage":"custom_model","display_config":{"display_name":"Gemini","model_capability":"reasoning_model","is_custom_model":false}},
			{"config_name":"custom_model_doubao_1M","usage":"custom_model","display_config":{"display_name":"","model_capability":""}},
			{"config_name":"deepseek-v4-pro","usage":"chat_completion","display_config":{"display_name":"deepseek-v4-pro","model_capability":"chat_model","is_custom_model":true}},
			{"config_name":"qwen3.8-max","usage":"chat_completion","display_config":{"display_name":"Qwen3.8-Max","model_capability":"reasoning_model"}}
		]}`))
	}))
	defer srv.Close()
	c := New()
	c.HTTP = srv.Client()
	c.AgentHost = srv.URL
	models, err := c.FetchModels(v3TestAuth())
	if err != nil {
		t.Fatalf("FetchModels: %v", err)
	}
	if !hit {
		t.Fatal("未请求 models 端点")
	}
	if len(models) != 3 || models[0].ID != "glm-5.2" || models[1].ID != "Seed-2.1-Turbo" || models[2].ID != "qwen3.8-max" {
		t.Fatalf("models=%+v", models)
	}
	if models[1].CreditMultiplier == nil || *models[1].CreditMultiplier != 0 {
		t.Fatalf("credit multiplier=%v", models[1].CreditMultiplier)
	}
}

const v3TestSuccessSSE = "id:1\n" +
	"event:agent_identity\n" +
	"data:{\"agent_type\":\"solo_agent\",\"agent_id\":\"solo_agent\",\"agent_name\":\"SOLO\",\"agent_run_id\":\"run-1\",\"parent_agent_run_id\":null}\n\n" +
	"id:2\n" +
	"event:task_created\n" +
	"data:{\"task_id\":\"task-1\",\"agent_run_id\":\"run-1\"}\n\n" +
	"id:3\n" +
	"event:model_config\n" +
	"data:{\"config_name\":\"glm-5.2\",\"model_name\":\"glm-5.2__max\"}\n\n" +
	"id:4\n" +
	"event:thought\n" +
	"data:{\"thought\":\"\",\"reasoning_content\":\"thinking\"}\n\n" +
	"id:5\n" +
	"event:output\n" +
	"data:{\"content\":\"hello\",\"response\":\"hello\"}\n\n" +
	"id:6\n" +
	"event:token_usage\n" +
	"data:{\"prompt_tokens\":10,\"completion_tokens\":5,\"total_tokens\":15,\"reasoning_tokens\":2}\n\n" +
	"id:7\n" +
	"event:turn_completion\n" +
	"data:{\"task_completion\":true}\n\n"

func TestChatStreamAgentV3RawAndDecode(t *testing.T) {
	var gotPath, gotPin, gotAt, gotAtMs, gotReferer string
	var gotModel, gotConv string
	rawBody, _ := json.Marshal(map[string]any{
		"model": "traework/glm-5.2",
		"messages": []any{
			map[string]any{"role": "user", "content": "say hi"},
		},
	})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotPin = r.Header.Get("X-Request-Pin")
		gotAt = r.Header.Get("X-Requested-At")
		gotAtMs = r.Header.Get("X-Requested-At-Ms")
		gotReferer = r.Header.Get("Referer")
		if got := r.Header.Get("X-Ide-Version"); got != "3.4.44" {
			t.Errorf("X-Ide-Version=%q", got)
		}
		if got := r.Header.Get("X-Ide-Version-Code"); got != "20261222" {
			t.Errorf("X-Ide-Version-Code=%q", got)
		}
		enc, _ := io.ReadAll(r.Body)
		plain, err := UnsealAgentV3(string(enc), gotPin, gotAt)
		if err != nil {
			t.Errorf("unseal request: %v", err)
			http.Error(w, "bad seal", http.StatusBadRequest)
			return
		}
		var reqObj map[string]any
		_ = json.Unmarshal(plain, &reqObj)
		gotModel, _ = reqObj["config_name"].(string)
		gotConv, _ = reqObj["conversation_id"].(string)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, v3TestSuccessSSE)
	}))
	defer srv.Close()
	c := New()
	c.HTTP = srv.Client()
	c.AgentHost = srv.URL
	a := v3TestAuth()

	// 1) 原始字节必须原样透传（旧测试用 io.ReadAll 的兼容约束）。
	rc, status, respBody, err := c.ChatStream(a, rawBody)
	if err != nil || rc == nil || status != http.StatusOK {
		t.Fatalf("ChatStream status=%d rc=%v err=%v body=%s", status, rc, err, respBody)
	}
	raw, _ := io.ReadAll(rc)
	rc.Close()
	if string(raw) != v3TestSuccessSSE {
		t.Fatalf("raw stream 被修改: %q", string(raw))
	}
	if gotPath != EpAgentV3Task || gotModel != "glm-5.2" || gotConv == "" {
		t.Fatalf("path=%q model=%q conv=%q", gotPath, gotModel, gotConv)
	}
	if len(gotPin) != 16 || gotAt == "" || gotAtMs == "" || !strings.HasSuffix(gotReferer, EpAgentV3Task) {
		t.Fatalf("pin=%q at=%q atMs=%q referer=%q", gotPin, gotAt, gotAtMs, gotReferer)
	}

	// 2) 聚合路径走 AgentV3Decoder。
	rc, status, respBody, err = c.ChatStream(a, rawBody)
	if err != nil || rc == nil || status != http.StatusOK {
		t.Fatalf("ChatStream#2 status=%d rc=%v err=%v body=%s", status, rc, err, respBody)
	}
	agg, err := Aggregate(rc)
	rc.Close()
	if err != nil {
		t.Fatalf("Aggregate v3: %v", err)
	}
	msg := agg["choices"].([]any)[0].(map[string]any)["message"].(map[string]any)
	if msg["content"] != "hello" || msg["reasoning_content"] != "thinking" {
		t.Fatalf("agg message=%v", msg)
	}
	if agg["usage"] == nil {
		t.Fatalf("agg usage missing: %v", agg)
	}
}

func TestChatStreamAgentV3ImageRejectedWithoutUpstream(t *testing.T) {
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		http.Error(w, "should not be called", http.StatusTeapot)
	}))
	defer srv.Close()
	c := New()
	c.HTTP = srv.Client()
	c.AgentHost = srv.URL
	body, _ := json.Marshal(map[string]any{
		"model": "traework/glm-5.2",
		"messages": []any{map[string]any{"role": "user", "content": []any{
			map[string]any{"type": "text", "text": "look"},
			map[string]any{"type": "image_url", "image_url": map[string]any{"url": "data:image/png;base64,AA=="}},
		}}},
	})
	rc, status, respBody, err := c.ChatStream(v3TestAuth(), body)
	var ae *AgentV3Error
	if !errors.As(err, &ae) {
		t.Fatalf("want *AgentV3Error, got rc=%v status=%d body=%s err=%v", rc, status, respBody, err)
	}
	if rc != nil || status != http.StatusBadRequest || !strings.Contains(string(respBody), "图片") {
		t.Fatalf("rc=%v status=%d body=%q", rc, status, respBody)
	}
	if calls != 0 {
		t.Fatalf("图片请求不应访问上游，calls=%d", calls)
	}
}

func TestChatStreamAgentV3ErrorFrame4011(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != EpAgentV3Task {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "event:error\ndata:{\"code\":4011,\"message\":\"We're sorry, your requests have exceeded the rate limit\",\"extra\":null}\n\n")
	}))
	defer srv.Close()
	c := New()
	c.HTTP = srv.Client()
	c.AgentHost = srv.URL
	body, _ := json.Marshal(map[string]any{
		"model":    "traework/glm-5.2",
		"messages": []any{map[string]any{"role": "user", "content": "hi"}},
	})
	rc, status, respBody, err := c.ChatStream(v3TestAuth(), body)
	if err != nil || rc != nil || status != http.StatusBadRequest {
		t.Fatalf("rc=%v status=%d body=%s err=%v", rc, status, respBody, err)
	}
	if !strings.Contains(string(respBody), "4011") || Classify(status, string(respBody)) != provider.ErrSoftRate {
		t.Fatalf("body=%q kind=%v", respBody, Classify(status, string(respBody)))
	}
}

// v3LargePreamble 构造与真实 agent-v3 相同量级（>12KB）的正常前置事件：
// 8KB 处已含 task_id / raw_messages / event:agent_identity / event:task_created，
// 但真正的模型输出（event:thought）要到后面才出现。
func v3LargePreamble() string {
	return v3SSEEvent("agent_identity", `{"agent_type":"solo_agent","agent_run_id":"run-1"}`) +
		v3SSEEvent("task_created", `{"task_id":"task-1","agent_run_id":"run-1"}`) +
		v3SSEEvent("model_config", `{"config_name":"Doubao-Seed-2.1-Turbo","padding":"`+strings.Repeat("m", 9000)+`"}`) +
		v3SSEEvent("agent_status", `{"status":"running"}`) +
		v3SSEEvent("history", `{"history_data":{"messages":{"raw_messages":[{"role":"user","content":"`+strings.Repeat("h", 3000)+`"}]}}}`) +
		v3SSEEvent("metadata", `{"run_id":"run-1"}`) +
		v3SSEEvent("timing_cost", `{"cost":1}`)
}

// ★ 回归（2026-12-30）：v3 大前置（>12KB）之后才到 event:error 4011，
// ChatStream 的嗅探必须识别为 400 + ErrSoftRate，绝不能提前放行成 200 流。
func TestChatStreamAgentV3LargePreambleLate4011(t *testing.T) {
	preamble := v3LargePreamble()
	if len(preamble) < 12<<10 {
		t.Fatalf("测试前置数据应 >= 12KB，实际 %d", len(preamble))
	}
	const errFrame = "id:7\nevent:error\ndata:{\"code\":4011,\"message\":\"We're sorry, your requests have exceeded the rate limit.\",\"extra\":null}\n\n"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, preamble+errFrame)
	}))
	defer srv.Close()
	c := New()
	c.HTTP = srv.Client()
	c.AgentHost = srv.URL
	body, _ := json.Marshal(map[string]any{
		"model":    "traework/Doubao-Seed-2.1-Turbo",
		"messages": []any{map[string]any{"role": "user", "content": "hi"}},
	})
	rc, status, respBody, err := c.ChatStream(v3TestAuth(), body)
	if err != nil || rc != nil || status != http.StatusBadRequest {
		t.Fatalf("rc=%v status=%d body=%s err=%v", rc, status, respBody, err)
	}
	if !strings.Contains(string(respBody), "4011") || Classify(status, string(respBody)) != provider.ErrSoftRate {
		t.Fatalf("body=%q kind=%v", respBody, Classify(status, string(respBody)))
	}
}

// 正常 v3 流（大前置 + thought/output）必须原样无损放行，不能因嗅探破坏字节。
func TestChatStreamAgentV3LargePreambleNormalLossless(t *testing.T) {
	sse := v3LargePreamble() +
		v3SSEEvent("thought", `{"thought":"","reasoning_content":"thinking..."}`) +
		v3SSEEvent("output", `{"content":"hello","response":"hello"}`) +
		v3SSEEvent("token_usage", `{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}`) +
		v3SSEEvent("turn_completion", `{"task_completion":true}`)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, sse)
	}))
	defer srv.Close()
	c := New()
	c.HTTP = srv.Client()
	c.AgentHost = srv.URL
	body, _ := json.Marshal(map[string]any{
		"model":    "traework/Doubao-Seed-2.1-Turbo",
		"messages": []any{map[string]any{"role": "user", "content": "hi"}},
	})
	rc, status, respBody, err := c.ChatStream(v3TestAuth(), body)
	if err != nil || rc == nil || status != http.StatusOK {
		t.Fatalf("rc=%v status=%d body=%s err=%v", rc, status, respBody, err)
	}
	got, _ := io.ReadAll(rc)
	_ = rc.Close()
	if string(got) != sse {
		t.Fatalf("正常 v3 流被破坏: got=%d bytes want=%d bytes", len(got), len(sse))
	}
}

func v3SSEEvent(event, data string) string {
	return "event:" + event + "\ndata:" + data + "\n\n"
}

func drainV3(t *testing.T, sse string, allowed []string) ([]*SOLOEvent, error) {
	t.Helper()
	d := NewAgentV3Decoder(strings.NewReader(sse), allowed)
	var evs []*SOLOEvent
	for {
		ev, err := d.Next()
		if err == io.EOF {
			return evs, nil
		}
		if err != nil {
			return evs, err
		}
		evs = append(evs, ev)
	}
}

func v3AggregateSSE(t *testing.T, sse string) map[string]any {
	t.Helper()
	out, err := Aggregate(strings.NewReader(sse))
	if err != nil {
		t.Fatalf("Aggregate v3: %v", err)
	}
	return out
}

func v3AggregateErr(t *testing.T, sse string) *SOLOStreamError {
	t.Helper()
	_, err := Aggregate(strings.NewReader(sse))
	if err == nil {
		t.Fatal("期望 Aggregate 返回错误")
	}
	var se *SOLOStreamError
	if !errors.As(err, &se) {
		t.Fatalf("期望 *SOLOStreamError，实际 %T %v", err, err)
	}
	return se
}

func TestAgentV3DecoderPreambleFlushAndUsageOrder(t *testing.T) {
	sse := v3SSEEvent("agent_identity", `{"agent_run_id":"r1"}`) +
		v3SSEEvent("history", `{"history_data":{"messages":{"raw_messages":[{"role":"user","content":"hi"}]}}}`) +
		v3SSEEvent("thought", `{"thought":"pre","reasoning_content":"think"}`) +
		v3SSEEvent("thought", `{"thought":"am","reasoning_content":"ing"}`) +
		v3SSEEvent("output", `{"response":"body"}`) +
		v3SSEEvent("token_usage", `{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15,"reasoning_tokens":2}`) +
		v3SSEEvent("turn_completion", `{"task_completion":true}`)
	evs, err := drainV3(t, sse, []string{"get_weather"})
	if err != nil {
		t.Fatalf("drain: %v", err)
	}
	var content, reasoning strings.Builder
	usageIdx, doneIdx := -1, -1
	for i, ev := range evs {
		switch ev.Event {
		case "output":
			content.WriteString(ev.Response)
			reasoning.WriteString(ev.Reasoning)
		case "token_usage":
			usageIdx = i
		case "done":
			doneIdx = i
			if ev.FinishReason != "stop" {
				t.Fatalf("finish=%q", ev.FinishReason)
			}
		}
	}
	if content.String() != "preambody" || reasoning.String() != "thinking" {
		t.Fatalf("content=%q reasoning=%q", content.String(), reasoning.String())
	}
	if usageIdx < 0 || doneIdx < 0 || usageIdx > doneIdx {
		t.Fatalf("usageIdx=%d doneIdx=%d evs=%v", usageIdx, doneIdx, evs)
	}
}

func TestAgentV3DecoderDiscoveryAndRunMCP(t *testing.T) {
	sse := v3SSEEvent("agent_identity", `{"agent_run_id":"r1"}`) +
		v3SSEEvent("history", `{"history_data":{"messages":{"raw_messages":[{"role":"user","content":"weather"}]}}}`) +
		v3SSEEvent("thought", `{"thought":"pre","reasoning_content":"hidden-pre"}`) +
		v3SSEEvent("history", `{"history_data":{"messages":{"raw_messages":[{"role":"assistant","tool_calls":[{"id":"c1","function_call":{"name":"ToolSearch","arguments":"{}"}}]}]}}}`) +
		v3SSEEvent("history", `{"history_data":{"messages":{"raw_messages":[{"role":"tool","content":"found"}]}}}`) +
		v3SSEEvent("thought", `{"thought":"progress","reasoning_content":"secret"}`) +
		v3SSEEvent("history", `{"history_data":{"messages":{"raw_messages":[{"role":"assistant","tool_calls":[{"id":"c2","function_call":{"name":"DeferExecuteTool","arguments":"{}"}}]}]}}}`) +
		v3SSEEvent("tool_call", `{"toolcall_id":"call_w","tool_name":"run_mcp","arguments":"{\"server_name\":\"client\",\"tool_name\":\"get_weather\",\"args\":{\"city\":\"BJ\"}}","require_local_execution":true}`) +
		v3SSEEvent("turn_completion", `{"task_completion":false}`)
	evs, err := drainV3(t, sse, []string{"get_weather", "ToolSearch", "DeferExecuteTool"})
	if err != nil {
		t.Fatalf("drain: %v", err)
	}
	var content, reasoning strings.Builder
	var calls []map[string]any
	finish := ""
	for _, ev := range evs {
		switch ev.Event {
		case "output":
			content.WriteString(ev.Response)
			reasoning.WriteString(ev.Reasoning)
			if len(ev.ToolCalls) > 0 {
				var cs []map[string]any
				if err := json.Unmarshal(ev.ToolCalls, &cs); err != nil {
					t.Fatalf("tool_calls json: %v", err)
				}
				calls = append(calls, cs...)
			}
		case "done":
			finish = ev.FinishReason
		}
	}
	if content.String() != "progress" || reasoning.String() != "" {
		t.Fatalf("content=%q reasoning=%q (ToolSearch preamble 应丢弃，DeferExecuteTool 只留 thought)", content.String(), reasoning.String())
	}
	if len(calls) != 1 {
		t.Fatalf("calls=%v", calls)
	}
	fn := calls[0]["function"].(map[string]any)
	if fn["name"] != "get_weather" || fn["arguments"] != `{"city":"BJ"}` {
		t.Fatalf("call=%v", calls[0])
	}
	if finish != "tool_calls" {
		t.Fatalf("finish=%q", finish)
	}
}

func TestAgentV3DecoderCloudTaskMapping(t *testing.T) {
	acct := v3TestAuth()
	payload := map[string]any{
		"model":    "glm-5.2",
		"messages": []any{map[string]any{"role": "user", "content": "delegate"}},
		"tools": []any{
			map[string]any{"type": "function", "function": map[string]any{
				"name":        "Agent",
				"description": "Spawn a fresh agent to do the work.",
				"parameters": map[string]any{
					"type":       "object",
					"properties": map[string]any{"prompt": map[string]any{"type": "string"}},
					"required":   []any{"prompt"},
				},
			}},
		},
	}
	req, err := BuildAgentV3Request(acct, payload, AgentV3Options{ModelKey: "glm-5.2"})
	if err != nil {
		t.Fatal(err)
	}
	sse := v3SSEEvent("agent_identity", `{"agent_run_id":"r1"}`) +
		v3SSEEvent("output", `{"response":"delegating"}`) +
		v3SSEEvent("tool_call", `{"toolcall_id":"t1","tool_name":"Task","arguments":"{\"query\":\"do it\"}","require_local_execution":false}`) +
		v3SSEEvent("turn_completion", `{"task_completion":false}`)
	d := newAgentV3Decoder(strings.NewReader(sse), req)
	var calls []map[string]any
	content := ""
	for {
		ev, err := d.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("decode: %v", err)
		}
		if ev.Event == "output" {
			content += ev.Response
			if len(ev.ToolCalls) > 0 {
				var cs []map[string]any
				if err := json.Unmarshal(ev.ToolCalls, &cs); err != nil {
					t.Fatal(err)
				}
				calls = append(calls, cs...)
			}
		}
	}
	if content != "delegating" || len(calls) != 1 {
		t.Fatalf("content=%q calls=%v", content, calls)
	}
	fn := calls[0]["function"].(map[string]any)
	if fn["name"] != "Agent" || fn["arguments"] != `{"prompt":"do it"}` {
		t.Fatalf("cloud Task 应映射到声明的新代理工具: %v", calls[0])
	}

	// 没有任何声明工具时，云 Task 丢失且已有文本 → trae_task_unavailable。
	payloadNoTools := map[string]any{
		"model":    "glm-5.2",
		"messages": []any{map[string]any{"role": "user", "content": "delegate"}},
	}
	req2, err := BuildAgentV3Request(acct, payloadNoTools, AgentV3Options{ModelKey: "glm-5.2"})
	if err != nil {
		t.Fatal(err)
	}
	sse2 := v3SSEEvent("agent_identity", `{"agent_run_id":"r1"}`) +
		v3SSEEvent("output", `{"response":"working"}`) +
		v3SSEEvent("tool_call", `{"toolcall_id":"t2","tool_name":"Task","arguments":"{\"query\":\"x\"}","require_local_execution":false}`) +
		v3SSEEvent("turn_completion", `{"task_completion":false}`)
	d2 := newAgentV3Decoder(strings.NewReader(sse2), req2)
	var gotErr *SOLOEvent
	for {
		ev, err := d2.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			if errors.Is(err, ErrEmptyStream) {
				break
			}
			t.Fatalf("decode2: %v", err)
		}
		if ev.Event == "error" {
			gotErr = ev
		}
	}
	if gotErr == nil || gotErr.ErrorCodeStr != "trae_task_unavailable" {
		t.Fatalf("err event=%+v", gotErr)
	}
}

func TestAgentV3DecoderDropsPlaceholderSlotAndCloudTools(t *testing.T) {
	sse := v3SSEEvent("agent_identity", `{"agent_run_id":"r1"}`) +
		v3SSEEvent("output", `{"response":"ok"}`) +
		v3SSEEvent("tool_call", `{"toolcall_id":"s1","tool_name":"__trae_client_tool_slot_0","arguments":"{}","require_local_execution":true}`) +
		v3SSEEvent("tool_call", `{"toolcall_id":"s2","tool_name":"internal_search","arguments":"{}","require_local_execution":false}`) +
		v3SSEEvent("turn_completion", `{"task_completion":true}`)
	evs, err := drainV3(t, sse, []string{"get_weather"})
	if err != nil {
		t.Fatal(err)
	}
	for _, ev := range evs {
		if ev.Event == "output" && len(ev.ToolCalls) > 0 {
			t.Fatalf("占位槽/云端工具不应输出为 tool_calls: %s", ev.ToolCalls)
		}
	}
	agg := v3AggregateSSE(t, sse)
	msg := agg["choices"].([]any)[0].(map[string]any)["message"].(map[string]any)
	if msg["content"] != "ok" {
		t.Fatalf("msg=%v", msg)
	}
	if _, has := msg["tool_calls"]; has {
		t.Fatalf("不应有 tool_calls: %v", msg)
	}
	if agg["choices"].([]any)[0].(map[string]any)["finish_reason"] != "stop" {
		t.Fatalf("finish=%v", agg["choices"])
	}
}

func TestAgentV3DecoderTerminalErrors(t *testing.T) {
	base := v3SSEEvent("agent_identity", `{"agent_run_id":"r1"}`)

	// 1) 未收到 turn_completion：合成 turn_cut_early +
	//    ErrAgentV3Truncated。
	cut := base + v3SSEEvent("output", `{"response":"partial"}`)
	evs, err := drainV3(t, cut, nil)
	if !errors.Is(err, ErrAgentV3Truncated) {
		t.Fatalf("err=%v want ErrAgentV3Truncated", err)
	}
	last := evs[len(evs)-1]
	if last.Event != "error" || last.ErrorCodeStr != "turn_cut_early" {
		t.Fatalf("last event=%+v", last)
	}
	if se := v3AggregateErr(t, cut); se.CodeName != "turn_cut_early" {
		t.Fatalf("aggregate err=%+v", se)
	}

	// 2) task_completion=false 且没有任何输出 → turn_unfinished。
	unfinished := base + v3SSEEvent("turn_completion", `{"task_completion":false}`)
	if se := v3AggregateErr(t, unfinished); se.CodeName != "turn_unfinished" {
		t.Fatalf("unfinished err=%+v", se)
	}

	// 3) 只有 reasoning、没有正文 → answered_nothing。
	reasonOnly := base +
		v3SSEEvent("thought", `{"reasoning_content":"only thought"}`) +
		v3SSEEvent("turn_completion", `{"task_completion":true}`)
	if se := v3AggregateErr(t, reasonOnly); se.CodeName != "answered_nothing" {
		t.Fatalf("reasoning-only err=%+v", se)
	}

	// 4) 上游 error 信封：4011 分类为 ErrSoftRate；非数字 code 保留 CodeName。
	e4011 := base + v3SSEEvent("error", `{"code":4011,"message":"We're sorry, your requests have exceeded the rate limit","extra":null}`)
	se := v3AggregateErr(t, e4011)
	if se.Code != 4011 || se.Kind() != provider.ErrSoftRate {
		t.Fatalf("4011 err=%+v kind=%v", se, se.Kind())
	}
	eName := base + v3SSEEvent("error", `{"code":"rate_limited","message":"slow down"}`)
	se = v3AggregateErr(t, eName)
	if se.CodeName != "rate_limited" || se.Kind() != provider.ErrClient {
		t.Fatalf("named err=%+v kind=%v", se, se.Kind())
	}
}

func TestAgentV3DecoderUsageMerge(t *testing.T) {
	base := v3SSEEvent("agent_identity", `{"agent_run_id":"r1"}`) +
		v3SSEEvent("output", `{"response":"x"}`)

	single := base +
		v3SSEEvent("token_usage", `{"prompt_tokens":50,"completion_tokens":5,"total_tokens":55,"reasoning_tokens":1}`) +
		v3SSEEvent("turn_completion", `{"task_completion":true}`)
	u := v3AggregateSSE(t, single)["usage"].(map[string]any)
	if av3Number(u["prompt_tokens"]) != 50 || av3Number(u["completion_tokens"]) != 5 || av3Number(u["total_tokens"]) != 55 {
		t.Fatalf("single usage=%v", u)
	}
	if cd, _ := u["completion_tokens_details"].(map[string]any); av3Number(cd["reasoning_tokens"]) != 1 {
		t.Fatalf("single reasoning details=%v", u)
	}

	multi := base +
		v3SSEEvent("token_usage", `{"prompt_tokens":100,"completion_tokens":10,"total_tokens":110,"reasoning_tokens":5,"cache_read_input_tokens":30}`) +
		v3SSEEvent("token_usage", `{"prompt_tokens":110,"completion_tokens":20,"total_tokens":130,"reasoning_tokens":7,"cache_read_input_tokens":40}`) +
		v3SSEEvent("turn_completion", `{"task_completion":true}`)
	u = v3AggregateSSE(t, multi)["usage"].(map[string]any)
	if av3Number(u["prompt_tokens"]) != 100 || av3Number(u["completion_tokens"]) != 30 || av3Number(u["total_tokens"]) != 130 {
		t.Fatalf("multi usage=%v", u)
	}
	if av3Number(u["cache_read_input_tokens"]) != 30 {
		t.Fatalf("multi cache 应保留首帧: %v", u)
	}
	if cd, _ := u["completion_tokens_details"].(map[string]any); av3Number(cd["reasoning_tokens"]) != 12 {
		t.Fatalf("multi reasoning details=%v", u)
	}

	dup := base +
		v3SSEEvent("token_usage", `{"prompt_tokens":100,"completion_tokens":10,"total_tokens":110}`) +
		v3SSEEvent("token_usage", `{"prompt_tokens":100,"completion_tokens":7,"total_tokens":107}`) +
		v3SSEEvent("turn_completion", `{"task_completion":true}`)
	u = v3AggregateSSE(t, dup)["usage"].(map[string]any)
	if av3Number(u["completion_tokens"]) != 7 {
		t.Fatalf("dup usage 应只计数一次: %v", u)
	}
}

func TestAgentV3StreamAndAggregate(t *testing.T) {
	sse := v3SSEEvent("agent_identity", `{"agent_run_id":"r1"}`) +
		v3SSEEvent("task_created", `{"task_id":"task-1","agent_run_id":"r1"}`) +
		v3SSEEvent("output", `{"response":"hello"}`) +
		v3SSEEvent("token_usage", `{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}`) +
		v3SSEEvent("turn_completion", `{"task_completion":true}`)

	rec := httptest.NewRecorder()
	if err := Stream(rec, strings.NewReader(sse)); err != nil {
		t.Fatalf("Stream v3: %v", err)
	}
	body := rec.Body.String()
	if !strings.Contains(body, `"content":"hello"`) || !strings.Contains(body, `"finish_reason":"stop"`) {
		t.Fatalf("v3 stream body:\n%s", body)
	}
	if !strings.Contains(body, `"usage"`) || !strings.Contains(body, "data: [DONE]") {
		t.Fatalf("v3 stream 缺少 usage/DONE:\n%s", body)
	}

	errSSE := v3SSEEvent("agent_identity", `{"agent_run_id":"r1"}`) +
		v3SSEEvent("error", `{"code":4011,"message":"We're sorry, your requests have exceeded the rate limit","extra":null}`)
	rec = httptest.NewRecorder()
	var got *SOLOStreamError
	if err := StreamWithError(rec, strings.NewReader(errSSE), func(e *SOLOStreamError) { got = e }); err != nil {
		t.Fatalf("StreamWithError v3: %v", err)
	}
	ebody := rec.Body.String()
	if !strings.Contains(ebody, "event: error") || !strings.Contains(ebody, `"code":"4011"`) || !strings.Contains(ebody, "data: [DONE]") {
		t.Fatalf("v3 error stream:\n%s", ebody)
	}
	if got == nil || got.Code != 4011 || got.Kind() != provider.ErrSoftRate {
		t.Fatalf("onErr=%+v", got)
	}

	// 工具调用聚合：tool_calls 与 finish_reason=tool_calls。
	toolSSE := v3SSEEvent("agent_identity", `{"agent_run_id":"r1"}`) +
		v3SSEEvent("tool_call", `{"toolcall_id":"call_1","tool_name":"run_mcp","arguments":"{\"server_name\":\"client\",\"tool_name\":\"get_weather\",\"args\":{\"city\":\"SH\"}}","require_local_execution":true}`) +
		v3SSEEvent("turn_completion", `{"task_completion":false}`)
	agg := v3AggregateSSE(t, toolSSE)
	ch := agg["choices"].([]any)[0].(map[string]any)
	if ch["finish_reason"] != "tool_calls" {
		t.Fatalf("finish=%v", ch["finish_reason"])
	}
	msg := ch["message"].(map[string]any)
	tcs, _ := msg["tool_calls"].([]map[string]any)
	if len(tcs) != 1 {
		raw, _ := json.Marshal(msg["tool_calls"])
		t.Fatalf("tool_calls=%s", raw)
	}
}

func TestAgentV3InBandLookupSplitErrorFrame(t *testing.T) {
	if _, hit, drop := inBandErrorLookup("event:error\ndata:{\"code\":4011,\"message\":\"rate"); !hit || drop {
		t.Fatalf("半截信封应命中但等待 data: hit=%v drop=%v", hit, drop)
	}
	msg, hit, drop := inBandErrorLookup(v3SSEEvent("error", `{"code":4011,"message":"We're sorry, your requests have exceeded the rate limit","extra":null}`))
	if !hit || !drop || !strings.Contains(msg, "4011") {
		t.Fatalf("完整 4011 信封: msg=%q hit=%v drop=%v", msg, hit, drop)
	}
	if Classify(http.StatusBadRequest, msg) != provider.ErrSoftRate {
		t.Fatalf("4011 分类=%v", Classify(http.StatusBadRequest, msg))
	}
}
