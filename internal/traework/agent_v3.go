// agent_v3.go Trae CN create_agent_task（agent-v3）传输协议。
//
// 协议主参考：mojingjing-git/TRAE-OAuth 的 agentv3.mjs（以 JS 版为准）。
// 请求体使用 AES-256-GCM 加密（BASE_KEY 前 8 字节与随机 salt XOR），
// 响应是 agent-v3 的 SSE 事件流，由 agent_v3_decode.go 解码成既有 SOLOEvent。
package traework

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	_ "embed"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/rockswang/workbuddy-wild/internal/auth"
)

const (
	V3ClientVersion     = "3.4.44"
	V3ClientVersionCode = "20261222"
	v3BaseKeyHex        = "6195f24ca4d430f8a4833de7db8dac37d148a084e7464a351ffa68585c16b955"
	EpAgentV3Interrupt  = "/api/agent/v3/interrupt"

	v3AvailableToolSlots = 16
	v3PlaceholderPrefix  = "__trae_client_tool_slot_"
	v3UIInputBudget      = 950_000
	v3UIShownChars       = 120_000
)

//go:embed agent_v3_profile.json
var agentV3ProfileDefault []byte

type agentV3ProfileData struct {
	Headers   map[string]string `json:"headers"`
	Variables map[string]any    `json:"variables"`
}

var agentV3Profile = mustParseAgentV3Profile(agentV3ProfileDefault)

func mustParseAgentV3Profile(raw []byte) agentV3ProfileData {
	var p agentV3ProfileData
	if err := json.Unmarshal(raw, &p); err != nil {
		panic("traework: invalid embedded agent_v3_profile.json: " + err.Error())
	}
	if p.Headers == nil || p.Variables == nil {
		panic("traework: agent_v3_profile.json missing headers/variables")
	}
	return p
}

// AgentV3Error 请求无法在 agent-v3 通道表达（客户端问题，不罚号）。
// 例如：一期不支持图片、messages 结构非法、account token 为空。
type AgentV3Error struct{ Msg string }

func (e *AgentV3Error) Error() string            { return e.Msg }
func (e *AgentV3Error) ClientRequestError() bool { return true }

func agentV3Err(format string, args ...any) error {
	return &AgentV3Error{Msg: fmt.Sprintf(format, args...)}
}

// marshalNoEscape 同 json.Marshal，但不做 HTML 转义，避免 <available_terminal>
// 等文本被转成 \u003c…，与 JS JSON.stringify 的文本保持一致。
func marshalNoEscape(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimRight(buf.Bytes(), "\n"), nil
}

func agentV3Str(v any) string {
	if v == nil {
		return ""
	}
	switch x := v.(type) {
	case string:
		return x
	case json.Number:
		return x.String()
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64)
	case bool:
		return strconv.FormatBool(x)
	default:
		return fmt.Sprint(v)
	}
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

// ---------------------------------------------------------------------------
// AES-256-GCM seal / unseal
// ---------------------------------------------------------------------------

// sealV3 生成加密请求体。pin 是 8 字节随机 salt 的 hex；at 是 unix 秒字符串（AAD），
// atMs 是随请求发送的毫秒时间戳（JS 用 Date.now()）。
func sealV3(plain []byte, now time.Time) (body, pin, at string, atMs int64, err error) {
	baseKey, err := hex.DecodeString(v3BaseKeyHex)
	if err != nil {
		return "", "", "", 0, err
	}
	salt := make([]byte, 8)
	nonce := make([]byte, 12)
	if _, err = io.ReadFull(rand.Reader, salt); err != nil {
		return "", "", "", 0, err
	}
	if _, err = io.ReadFull(rand.Reader, nonce); err != nil {
		return "", "", "", 0, err
	}
	key := append([]byte(nil), baseKey...)
	for i := 0; i < 8; i++ {
		key[i] ^= salt[i]
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return "", "", "", 0, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", "", "", 0, err
	}
	if now.IsZero() {
		now = time.Now()
	}
	atMs = now.UnixMilli()
	at = strconv.FormatInt(now.Unix(), 10)
	sealed := gcm.Seal(append([]byte(nil), nonce...), nonce, plain, []byte(at))
	return base64.StdEncoding.EncodeToString(sealed), hex.EncodeToString(salt), at, atMs, nil
}

func unsealV3(bodyB64, pin, at string) ([]byte, error) {
	baseKey, err := hex.DecodeString(v3BaseKeyHex)
	if err != nil {
		return nil, err
	}
	salt, err := hex.DecodeString(pin)
	if err != nil || len(salt) != 8 {
		return nil, errors.New("invalid pin")
	}
	raw, err := base64.StdEncoding.DecodeString(bodyB64)
	if err != nil || len(raw) < 12+16 {
		return nil, errors.New("invalid body")
	}
	key := append([]byte(nil), baseKey...)
	for i := 0; i < 8; i++ {
		key[i] ^= salt[i]
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	nonce := raw[:12]
	ct := raw[12:]
	return gcm.Open(nil, nonce, ct, []byte(at))
}

// ---------------------------------------------------------------------------
// headers
// ---------------------------------------------------------------------------

func randBytes(n int) []byte {
	b := make([]byte, n)
	_, _ = io.ReadFull(rand.Reader, b)
	return b
}

func randHex(n int) string { return hex.EncodeToString(randBytes(n)) }

func ugRandHex(n int) string { return randHex(n) }

func newUUIDv4() string {
	b := randBytes(16)
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	h := hex.EncodeToString(b)
	return h[:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:32]
}

func ugUUIDv4() string { return newUUIDv4() }

func heliosHeader() string {
	r := randBytes(2)
	v := uint32(r[0]&0x7f) | uint32(r[1])<<8
	head := make([]byte, 4)
	binary.LittleEndian.PutUint32(head, v)
	out := append(head, randBytes(32)...)
	return base64.StdEncoding.EncodeToString(out)
}

func medusaHeader() string { return base64.StdEncoding.EncodeToString(randBytes(596)) }

// applyV3Headers 设置 create_agent_task / interrupt 的完整客户端头集。
// pin/at 非空时附加 Referer 与加密体配对头（interrupt 明文请求不带）。
func applyV3Headers(req *http.Request, a *auth.Auth, pin, at string, atMs int64) {
	var token, uid, dev, mid string
	if a != nil {
		token = strings.TrimSpace(a.JWT())
		uid = a.UID
		dev = a.DeviceID
		mid = a.MachineID
	}
	h := req.Header
	trace := randHex(16)
	span := randHex(8)
	h.Set("Content-Type", "application/json")
	h.Set("Accept", "text/event-stream")
	h.Set("User-Agent", "TraeClient/TTNet")
	h.Set("Authorization", "Cloud-IDE-JWT "+token)
	h.Set("X-Cloudide-Token", token)
	h.Set("X-Ide-Token", token)
	h.Set("X-Uid", uid)
	h.Set("X-App-Id", AppID)
	h.Set("App-Version", V3ClientVersion)
	h.Set("X-App-Version", V3ClientVersion)
	h.Set("X-Ide-Version", V3ClientVersion)
	h.Set("X-Ide-Version-Code", V3ClientVersionCode)
	h.Set("X-App-Version-Code", V3ClientVersionCode)
	h.Set("X-Ide-Version-Type", "stable")
	h.Set("X-Plugin-Channel", "stable_cn")
	h.Set("Package-Type", "stable_cn")
	h.Set("X-Device-Id", dev)
	h.Set("X-Machine-Id", mid)
	h.Set("X-Device-Type", "windows")
	h.Set("X-Device-Cpu", "Intel")
	h.Set("X-OS-Version", OSVersion)
	h.Set("X-Device-Brand", url.PathEscape("All Series"))
	h.Set("Request-Traffic-Type", "prod")
	h.Set("X-User-Region", "CN")
	h.Set("X-Harness", "1")
	h.Set("X-Bridge-Transport", "aha")
	h.Set("X-Agent-Host-Type", "0")
	h.Set("X-Ahanet-Timeout", "86400")
	h.Set("X-Trae-Exec-Review-Capability", "exec_review_v1")
	h.Set("X-Lgw-Req-Sdk-Type", "3")
	h.Set("X-Lscbd-Aid", "787976")
	h.Set("X-Lscbd-Platform", "windows")
	h.Set("X-Ss-Dp", "787976")
	h.Set("X-Helios", heliosHeader())
	h.Set("X-Medusa", medusaHeader())
	h.Set("X-Neptune", "-11|50:51:59:00:09")
	h.Set("X-Custom-Trace-Id", trace)
	h.Set("Traceparent", "00-"+trace+"-"+span+"-01")
	h.Set("X-Flow-Traceparent", "04-"+trace+"-"+span+"-01")
	h.Set("X-Tt-Trace-Id", "00-"+randHex(16)+"-"+span+"-01")
	h.Set("X-Request-Id", "req_"+newUUIDv4())
	h.Set("X-Trae-Request-Id", "req_"+randHex(12))
	if pin != "" {
		if atMs <= 0 {
			if sec, err := strconv.ParseInt(at, 10, 64); err == nil && sec > 0 {
				atMs = sec * 1000
			} else {
				atMs = time.Now().UnixMilli()
			}
		}
		h.Set("Referer", "https://trae-api-cn.mchost.guru"+EpAgentV3Task)
		h.Set("X-Request-Pin", pin)
		h.Set("X-Requested-At", at)
		h.Set("X-Requested-At-Ms", strconv.FormatInt(atMs, 10))
	}
}

// BuildAgentV3Headers 返回 create_agent_task 头集（供测试/外部复用）。
func BuildAgentV3Headers(a *auth.Auth, pin, at string) http.Header {
	req, _ := http.NewRequest(http.MethodPost, AgentHost+EpAgentV3Task, nil)
	applyV3Headers(req, a, pin, at, 0)
	return req.Header
}

// ---------------------------------------------------------------------------
// flatten messages
// ---------------------------------------------------------------------------

func contentParts(content any) []any {
	switch v := content.(type) {
	case nil:
		return nil
	case string:
		return []any{v}
	case []any:
		return v
	case map[string]any:
		return []any{v}
	default:
		return []any{fmt.Sprint(v)}
	}
}

func isImagePart(part any) bool {
	m, ok := part.(map[string]any)
	if !ok {
		return false
	}
	if _, ok := m["image_url"]; ok {
		return true
	}
	switch strings.ToLower(agentV3Str(m["type"])) {
	case "image_url", "image", "input_image":
		return true
	}
	return false
}

func partText(part any) string {
	if s, ok := part.(string); ok {
		return s
	}
	m, ok := part.(map[string]any)
	if !ok {
		return ""
	}
	ptype := strings.ToLower(agentV3Str(m["type"]))
	if ptype == "text" || ptype == "input_text" || ptype == "output_text" || (ptype == "" && hasKey(m, "text")) {
		v := m["text"]
		if v == nil {
			v = m["content"]
		}
		if v == nil {
			return ""
		}
		if s, ok := v.(string); ok {
			return s
		}
		return agentV3Str(v)
	}
	return ""
}

func hasKey(m map[string]any, key string) bool {
	_, ok := m[key]
	return ok
}

// flattenMessages 将 OpenAI messages 压成单条 prompt + 合并后的 system。
// 一期不支持图片：任何位置的图片 part 都显式返回 *AgentV3Error（绝不静默丢图）。
func flattenMessages(messages []any) (prompt, system string, err error) {
	if messages == nil {
		return "", "", agentV3Err("messages must be an array")
	}
	render := func(content any) (string, error) {
		var pieces []string
		for _, part := range contentParts(content) {
			if isImagePart(part) {
				return "", &AgentV3Error{Msg: "agent-v3 暂不支持图片请求（仅支持纯文本），请去除图片后重试"}
			}
			t := partText(part)
			if t == "" {
				if m, ok := part.(map[string]any); ok && !hasKey(m, "text") {
					if b, merr := marshalNoEscape(m); merr == nil && len(b) > 0 && string(b) != "{}" {
						t = string(b)
					}
				}
			}
			if strings.TrimSpace(t) != "" || t != "" {
				pieces = append(pieces, t)
			}
		}
		return strings.TrimSpace(strings.Join(pieces, "\n")), nil
	}

	callNames := map[string]string{}
	for _, mi := range messages {
		msg, ok := mi.(map[string]any)
		if !ok {
			continue
		}
		calls, _ := msg["tool_calls"].([]any)
		for _, ci := range calls {
			c, ok := ci.(map[string]any)
			if !ok {
				continue
			}
			fn, _ := c["function"].(map[string]any)
			id := agentV3Str(c["id"])
			name := strings.TrimSpace(firstNonEmpty(agentV3Str(fn["name"]), agentV3Str(c["name"])))
			if id != "" && name != "" {
				callNames[id] = name
			}
		}
	}

	var blocks, systemTexts []string
	for _, mi := range messages {
		msg, ok := mi.(map[string]any)
		if !ok {
			continue
		}
		role := strings.ToLower(strings.TrimSpace(agentV3Str(msg["role"])))
		if role == "" {
			role = "user"
		}
		text, rerr := render(msg["content"])
		if rerr != nil {
			return "", "", rerr
		}
		if role == "system" || role == "developer" {
			if text != "" {
				systemTexts = append(systemTexts, text)
			}
			continue
		}
		switch role {
		case "user":
			blocks = append(blocks, "User: "+text)
		case "assistant":
			out := "Assistant:"
			if text != "" {
				out = "Assistant: " + text
			}
			calls, _ := msg["tool_calls"].([]any)
			for _, ci := range calls {
				c, ok := ci.(map[string]any)
				if !ok {
					continue
				}
				fn, _ := c["function"].(map[string]any)
				name := strings.TrimSpace(firstNonEmpty(agentV3Str(fn["name"]), agentV3Str(c["name"])))
				var argsStr string
				var args any
				if fn != nil {
					args = fn["arguments"]
				}
				if args == nil {
					args = c["arguments"]
				}
				switch a := args.(type) {
				case nil:
				case string:
					argsStr = a
				case map[string]any, []any:
					if b, merr := marshalNoEscape(a); merr == nil {
						argsStr = string(b)
					}
				default:
					argsStr = fmt.Sprint(a)
				}
				out += fmt.Sprintf("\n[Assistant called tool %s (call_id=%s) with arguments: %s]", name, agentV3Str(c["id"]), argsStr)
			}
			blocks = append(blocks, out)
		case "tool", "function":
			id := agentV3Str(msg["tool_call_id"])
			name := strings.TrimSpace(agentV3Str(msg["name"]))
			if name == "" {
				name = callNames[id]
			}
			label := fmt.Sprintf("Tool result (call_id=%s", id)
			if name != "" {
				label += ", name=" + name
			}
			label += "):"
			blocks = append(blocks, label+"\n"+text)
		default:
			blocks = append(blocks, role+": "+text)
		}
	}
	if len(blocks) == 0 {
		return "", "", agentV3Err("messages must contain a non-system message")
	}
	return strings.Join(blocks, "\n\n"), strings.Join(systemTexts, "\n\n"), nil
}

// FlattenAgentV3Messages 是 flattenMessages 的导出版本。
func FlattenAgentV3Messages(messages []any) (prompt, systemPrompt string, err error) {
	return flattenMessages(messages)
}

// ---------------------------------------------------------------------------
// tools
// ---------------------------------------------------------------------------

var dispatchTools = []string{"ToolSearch", "DeferExecuteTool", "Agent", "SendMessage", "new_context", "run_mcp"}

func isDispatchTool(name string) bool {
	for _, n := range dispatchTools {
		if n == name {
			return true
		}
	}
	return false
}

type agentV3Fn struct {
	Name        string
	Description string
	Parameters  any
}

type agentV3Tools struct {
	List     []any
	Names    map[string]any
	Offered  []agentV3Fn
	Declared map[string]bool
	Slots    map[string]bool
}

func toolChoiceFilter(payload map[string]any) (none bool, only string) {
	tc, present := payload["tool_choice"]
	if !present || tc == nil {
		return false, ""
	}
	switch v := tc.(type) {
	case string:
		low := strings.ToLower(strings.TrimSpace(v))
		if low == "none" {
			return true, ""
		}
		if low == "" || low == "auto" || low == "required" || low == "any" {
			return false, ""
		}
		return false, strings.TrimSpace(v)
	case map[string]any:
		if strings.EqualFold(strings.TrimSpace(agentV3Str(v["type"])), "none") {
			return true, ""
		}
		fn, _ := v["function"].(map[string]any)
		name := ""
		if fn != nil {
			name = agentV3Str(fn["name"])
		}
		if name == "" {
			name = agentV3Str(v["name"])
		}
		return false, strings.TrimSpace(name)
	}
	return false, ""
}

func offeredOf(payload map[string]any) []agentV3Fn {
	none, only := toolChoiceFilter(payload)
	if none {
		return nil
	}
	raw, ok := payload["tools"].([]any)
	if !ok {
		return nil
	}
	seen := map[string]bool{}
	out := make([]agentV3Fn, 0, len(raw))
	for _, ti := range raw {
		t, ok := ti.(map[string]any)
		if !ok {
			continue
		}
		fn := t
		if f, ok := t["function"].(map[string]any); ok {
			fn = f
		}
		name := strings.TrimSpace(agentV3Str(fn["name"]))
		if name == "" || seen[name] || (only != "" && name != only) {
			continue
		}
		seen[name] = true
		desc := ""
		if d, ok := fn["description"]; ok && d != nil {
			desc = agentV3Str(d)
		}
		out = append(out, agentV3Fn{Name: name, Description: desc, Parameters: fn["parameters"]})
	}
	return out
}

func toolLabel(name string, declared map[string]bool) string {
	label := name
	if isDispatchTool(name) {
		for declared[label] {
			label = "client_" + label
		}
	}
	return label
}

func slotNamesOf(names []string) (all, slots []string) {
	seen := map[string]bool{}
	for _, n := range names {
		if n != "" && !seen[n] {
			seen[n] = true
			all = append(all, n)
		}
	}
	for i := 0; len(seen) < v3AvailableToolSlots; i++ {
		name := fmt.Sprintf("%s%d", v3PlaceholderPrefix, i)
		if seen[name] {
			continue
		}
		seen[name] = true
		all = append(all, name)
		slots = append(slots, name)
	}
	return all, slots
}

func schemaString(v any) string {
	const def = `{"type":"object","properties":{}}`
	switch x := v.(type) {
	case nil:
		return def
	case string:
		s := strings.TrimSpace(x)
		if s == "" {
			return def
		}
		var m map[string]any
		if json.Unmarshal([]byte(s), &m) == nil && m != nil {
			return s
		}
		return def
	case map[string]any:
		if b, err := marshalNoEscape(x); err == nil {
			return string(b)
		}
	}
	return def
}

func toolsOf(payload map[string]any) agentV3Tools {
	offered := offeredOf(payload)
	declared := make(map[string]bool, len(offered))
	for _, fn := range offered {
		declared[fn.Name] = true
	}
	res := agentV3Tools{
		List:     []any{},
		Names:    map[string]any{},
		Offered:  offered,
		Declared: declared,
		Slots:    map[string]bool{},
	}
	if len(offered) == 0 {
		// 即使没有客户端工具，available_tool_list 也会补 16 个占位槽；
		// 解码器按同一份槽位清单丢弃占位槽调用。
		_, slots := slotNamesOf(nil)
		for _, s := range slots {
			res.Slots[s] = true
		}
		return res
	}
	tools := make([]any, 0, len(offered))
	names := make([]string, 0, len(offered))
	for _, fn := range offered {
		label := toolLabel(fn.Name, declared)
		tools = append(tools, map[string]any{
			"name":         fn.Name,
			"full_label":   label,
			"description":  fn.Description,
			"input_schema": schemaString(fn.Parameters),
		})
		names = append(names, fn.Name)
	}
	// available_tool_list 读的是代理名（full_label），不是声明名。
	listed := make([]string, 0, len(offered))
	for _, fn := range offered {
		listed = append(listed, toolLabel(fn.Name, declared))
	}
	_, slots := slotNamesOf(listed)
	for _, s := range slots {
		res.Slots[s] = true
	}
	res.List = []any{map[string]any{
		"server_name":               "client",
		"defer_loading_server_name": "client",
		"tools":                     tools,
	}}
	res.Names = map[string]any{"client": names}
	return res
}

func availableToolList(tools agentV3Tools) []any {
	names := make([]string, 0, len(tools.Offered))
	for _, fn := range tools.Offered {
		names = append(names, toolLabel(fn.Name, tools.Declared))
	}
	all, _ := slotNamesOf(names)
	out := make([]any, len(all))
	for i, n := range all {
		out[i] = n
	}
	return out
}

// ---------------------------------------------------------------------------
// variables / body
// ---------------------------------------------------------------------------

func renderAgentV3Variables(uid, deviceID, model, prompt, system string, now time.Time) map[string]any {
	vars := make(map[string]any, len(agentV3Profile.Variables)+8)
	for k, v := range agentV3Profile.Variables {
		vars[k] = v
	}
	beijing := time.FixedZone("Asia/Shanghai", 8*3600)
	t := now.In(beijing)
	vars["powered_by"] = model
	vars["date"] = t.Format("2006-01-02")
	vars["current_time"] = t.Format("20060102") + " 00:00:00, " + t.Weekday().String()
	if system != "" {
		vars["custom_agent_prompt"] = system
	} else {
		vars["custom_agent_prompt"] = nil
	}
	if deviceID != "" {
		vars["unique_user_id"] = deviceID
	} else {
		vars["unique_user_id"] = uid
	}
	vars["raw_input"] = prompt
	vars["input"] = prompt
	return vars
}

func clipHeadTail(text string, maxChars int) string {
	runes := []rune(text)
	if len(runes) <= maxChars {
		return text
	}
	room := maxChars - 12
	if room < 2 {
		room = 2
	}
	head := int(float64(room) * 0.35)
	tail := room - head
	if head < 0 {
		head = 0
	}
	if tail < 0 {
		tail = 0
	}
	from := len(runes) - tail
	if from < head {
		from = head
	}
	return string(runes[:head]) + "\n…\n" + string(runes[from:])
}

// DeriveConversationID 由对话首条 user 文本（或显式 session）派生的稳定 UUID。
// scope 用于按账号分域，避免不同账号复用同一 conversation_id 触发 4011。
func DeriveConversationID(messages any, explicitSession, scope string) string {
	basis := agentV3FirstUserBasis(messages, explicitSession, scope)
	sum := sha256.Sum256([]byte(basis))
	b := append([]byte(nil), sum[:16]...)
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	h := hex.EncodeToString(b)
	return h[:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:32]
}

func agentV3FirstUserBasis(messages any, explicitSession, scope string) string {
	if es := strings.TrimSpace(explicitSession); es != "" {
		return fmt.Sprintf("agent-v3-session|%s|%s", scope, es)
	}
	first := ""
	msgs, _ := messages.([]any)
	for _, mi := range msgs {
		msg, ok := mi.(map[string]any)
		if !ok {
			continue
		}
		role := strings.ToLower(strings.TrimSpace(agentV3Str(msg["role"])))
		if role == "" {
			role = "user"
		}
		if role != "user" {
			continue
		}
		switch content := msg["content"].(type) {
		case string:
			first = strings.TrimSpace(content)
		case []any:
			var parts []string
			for _, part := range content {
				if s, ok := part.(string); ok {
					parts = append(parts, s)
				} else if t := partText(part); t != "" {
					parts = append(parts, t)
				}
			}
			first = strings.TrimSpace(strings.Join(parts, "\n"))
		case map[string]any:
			first = strings.TrimSpace(partText(content))
			if first == "" {
				first = strings.TrimSpace(agentV3Str(content["content"]))
			}
		}
		if first != "" {
			break
		}
	}
	if first == "" {
		var head any = messages
		if len(msgs) > 0 {
			head = msgs[:1]
		}
		if b, err := json.Marshal(head); err == nil {
			first = string(b)
		} else {
			first = "null"
		}
	}
	return fmt.Sprintf("agent-v3-first|%s|%s", scope, first)
}

// AgentV3Effort 从请求体推导 reasoning_effort_level（同 JS sidecar effort_for）。
func AgentV3Effort(model string, payload map[string]any) string {
	req := ""
	if payload != nil {
		if s, ok := payload["reasoning_effort"].(string); ok && strings.TrimSpace(s) != "" {
			req = s
		} else if s, ok := payload["reasoning"].(string); ok && strings.TrimSpace(s) != "" {
			req = s
		} else if m, ok := payload["reasoning"].(map[string]any); ok {
			if s, ok := m["effort"].(string); ok && strings.TrimSpace(s) != "" {
				req = s
			}
		}
	}
	if req != "" {
		switch strings.ToLower(strings.TrimSpace(req)) {
		case "none":
			return ""
		case "minimal", "low", "light":
			return "light"
		case "medium", "high":
			return "high"
		case "xhigh", "max", "extra_high":
			return "extra_high"
		}
	}
	lm := strings.ToLower(strings.TrimSpace(model))
	if strings.HasSuffix(lm, "-max") || strings.HasSuffix(lm, "__max") {
		return "extra_high"
	}
	return "high"
}

// AgentV3BaseModel 去掉平台前缀与 -max/__max 后缀，得到上游 config_name/model_name。
func AgentV3BaseModel(model string) string {
	m := strings.TrimSpace(model)
	for _, p := range []string{"traework/", "workbuddy/"} {
		if strings.HasPrefix(strings.ToLower(m), p) {
			m = m[len(p):]
			break
		}
	}
	lm := strings.ToLower(m)
	if strings.HasSuffix(lm, "__max") {
		m = m[:len(m)-len("__max")]
	} else if strings.HasSuffix(lm, "-max") && lm != "qwen3.8-max" {
		// qwen3.8-max 是上游真实 config_name（结尾自带 -max），不能剥成 qwen3.8；
		// 其它 -max 是客户端请求 extra_high 推理档位的别名后缀。
		m = m[:len(m)-len("-max")]
	}
	return strings.TrimSpace(m)
}

// AgentV3Options BuildAgentV3Request 的决策输入。
type AgentV3Options struct {
	ModelKey        string
	Effort          string
	Now             time.Time
	SessionScope    string
	ExplicitSession string
	ConversationID  string
}

// AgentV3Request 构造好的 create_agent_task 请求。
type AgentV3Request struct {
	Body           []byte
	AllowedNames   []string
	ConversationID string
	SessionID      string
	ModelKey       string
	Effort         string
	PromptChars    int
	Tools          agentV3Tools
	HasTools       bool
}

// BuildAgentV3Request 以 OpenAI chat payload 构造 create_agent_task 明文 body。
func BuildAgentV3Request(acct *auth.Auth, payload map[string]any, opts AgentV3Options) (*AgentV3Request, error) {
	if acct == nil {
		return nil, agentV3Err("agent-v3: nil account")
	}
	token := strings.TrimSpace(acct.JWT())
	if token == "" {
		return nil, agentV3Err("account access token is empty")
	}
	if payload == nil {
		return nil, agentV3Err("payload must be an object")
	}
	baseModel := AgentV3BaseModel(opts.ModelKey)
	if baseModel == "" {
		return nil, agentV3Err("agent-v3: model key is empty")
	}
	rawMsgs, ok := payload["messages"]
	if !ok {
		return nil, agentV3Err("messages must be an array")
	}
	msgs, ok := rawMsgs.([]any)
	if !ok {
		return nil, agentV3Err("messages must be an array")
	}
	basePrompt, sysPrompt, err := flattenMessages(msgs)
	if err != nil {
		return nil, err
	}
	tools := toolsOf(payload)
	noSubagent := true
	for _, fn := range tools.Offered {
		if startsAgent(fn.Name) {
			noSubagent = false
			break
		}
	}
	prompt := basePrompt
	if sysPrompt != "" {
		prompt = sysPrompt + "\n\n" + basePrompt
	}
	if noSubagent {
		prompt += "\n\n[Environment note] No sub-agent tool is available in this session: Trae's built-in Task and Agent tools cannot run here and a call to them returns nothing. Do not call Task or Agent; do the work yourself with the tools you have, and say plainly if you cannot finish instead of promising to delegate."
	}
	convID := opts.ConversationID
	if convID == "" {
		convID = DeriveConversationID(msgs, opts.ExplicitSession, opts.SessionScope)
	}
	now := opts.Now
	if now.IsZero() {
		now = time.Now()
	}
	vars := renderAgentV3Variables(acct.UID, acct.DeviceID, baseModel, prompt, sysPrompt, now)
	varsJSON, err := marshalNoEscape(vars)
	if err != nil {
		return nil, err
	}
	makeUI := func(shown string) map[string]any {
		return map[string]any{
			"id": randHex(12),
			"messages": []any{
				map[string]any{"type": "text", "text_content": shown},
			},
			"query": func() string {
				q, _ := marshalNoEscape([]any{map[string]any{
					"type": "text",
					"data": map[string]any{"content": shown},
				}})
				return string(q)
			}(),
		}
	}
	ui := makeUI(prompt)
	sizeOf := func(v any) int {
		b, _ := marshalNoEscape(v)
		return len(b)
	}
	if sizeOf(ui) > v3UIInputBudget {
		totalChars := utf8.RuneCountInString(prompt)
		chars := totalChars
		if chars > v3UIShownChars {
			chars = v3UIShownChars
		}
		for ; chars >= 512; chars = int(float64(chars) * 0.6) {
			ui = makeUI(clipHeadTail(prompt, chars))
			if sizeOf(ui) <= v3UIInputBudget {
				break
			}
		}
	}
	query := agentV3Str(ui["query"])
	sessionID := randHex(12)
	body := map[string]any{
		"agent_id":              nil,
		"tunnel_id":             nil,
		"is_custom_model":       false,
		"provider":              "",
		"conversation_id":       convID,
		"session_id":            sessionID,
		"user_id":               acct.UID,
		"device_id":             acct.DeviceID,
		"ide_version":           V3ClientVersion,
		"plugin_channel":        "stable_cn",
		"agent_type":            "solo_agent",
		"function":              "solo_agent",
		"config_name":           baseModel,
		"model_name":            baseModel,
		"config_source":         1,
		"agent_version":         "v3",
		"mode_type":             2,
		"is_solo_mode":          true,
		"session_type":          "side_chat",
		"permission_profile_id": "auto_approval",
		"extra": map[string]any{
			"auth_token": token,
			"user_scope": "marscode",
		},
		"query":               query,
		"user_input":          ui,
		"history_id_list":     []any{},
		"missing_history":     nil,
		"available_tool_list": availableToolList(tools),
		"mcp_tool_list":       tools.List,
		"mcp_tool_name":       tools.Names,
		"render_context": map[string]any{
			"variables":  string(varsJSON),
			"references": map[string]any{},
		},
		"request_seq":          1,
		"queue_id":             nil,
		"custom_agent_list":    []any{},
		"custom_subagent_info": map[string]any{},
		"extra_config": map[string]any{
			"disable_parallel_agent":                    true,
			"enable_todo_list":                          true,
			"enable_core_memory":                        false,
			"enable_ask_user_question_tool_user_config": true,
			"enable_init_command_user_config":           false,
			"enable_chat_memory_user_config":            false,
			"enable_cloud_memory_client_config":         false,
			"disable_exit_plan_mode_tool":               true,
			"visible_session_ids":                       nil,
			"hooks_configured":                          false,
		},
		"skill_list":                         []any{},
		"skill_list_changed":                 false,
		"access_type":                        0,
		"is_remote_req":                      false,
		"mcp_folder_base_path":               "",
		"enable_decouple_model_extra_config": true,
		"history_message_limit":              600,
		"raw_rules":                          []any{},
	}
	if opts.Effort != "" {
		body["reasoning_effort_level"] = opts.Effort
	}
	raw, err := marshalNoEscape(body)
	if err != nil {
		return nil, err
	}
	allowed := make([]string, 0, len(tools.Offered))
	for _, fn := range tools.Offered {
		allowed = append(allowed, fn.Name)
	}
	return &AgentV3Request{
		Body:           raw,
		AllowedNames:   allowed,
		ConversationID: convID,
		SessionID:      sessionID,
		ModelKey:       baseModel,
		Effort:         opts.Effort,
		PromptChars:    utf8.RuneCountInString(prompt),
		Tools:          tools,
		HasTools:       len(tools.Offered) > 0,
	}, nil
}

// ---------------------------------------------------------------------------
// tool call helpers (shared with decoder)
// ---------------------------------------------------------------------------

type av3ArgAcc struct {
	s      string
	raw    any
	str    bool
	hasRaw bool
}

func mergeArgs(fragments []any) map[string]any {
	keys := map[string]*av3ArgAcc{}
	order := []string{}
	for _, p := range fragments {
		var o any = p
		if s, ok := o.(string); ok {
			var parsed any
			if json.Unmarshal([]byte(s), &parsed) != nil {
				continue
			}
			o = parsed
		}
		m, ok := o.(map[string]any)
		if !ok {
			continue
		}
		for k, v := range m {
			acc, seen := keys[k]
			if !seen {
				acc = &av3ArgAcc{}
				keys[k] = acc
				order = append(order, k)
			}
			if s, ok := v.(string); ok {
				if s == "" {
					continue
				}
				acc.str = true
				if acc.s != "" && strings.HasPrefix(s, acc.s) {
					acc.s = s
				} else {
					acc.s += s
				}
			} else {
				acc.raw = v
				acc.hasRaw = true
			}
		}
	}
	out := map[string]any{}
	for _, k := range order {
		acc := keys[k]
		if acc.str {
			out[k] = acc.s
		} else if acc.hasRaw {
			out[k] = acc.raw
		}
	}
	return out
}

func resolveName(name string, declared map[string]bool) string {
	if declared[name] {
		return name
	}
	for _, n := range dispatchTools {
		if declared[n] && name == toolLabel(n, declared) {
			return n
		}
	}
	if strings.HasPrefix(name, "client_") && declared[strings.TrimPrefix(name, "client_")] {
		return strings.TrimPrefix(name, "client_")
	}
	return name
}

func unwrapCall(name string, args map[string]any, declared map[string]bool) (string, map[string]any) {
	if name != "run_mcp" {
		if args == nil {
			args = map[string]any{}
		}
		return resolveName(name, declared), args
	}
	if args == nil {
		return "", map[string]any{}
	}
	if sn, has := args["server_name"]; has && sn != nil {
		s := agentV3Str(sn)
		if s != "" && s != "client" {
			return "", map[string]any{}
		}
	}
	inner := strings.TrimSpace(firstNonEmpty(agentV3Str(args["tool_name"]), agentV3Str(args["name"])))
	if inner == "" {
		return "", map[string]any{}
	}
	var a any
	if v, ok := args["args"]; ok {
		a = v
	} else {
		a = args["arguments"]
	}
	if s, ok := a.(string); ok {
		var parsed any
		if json.Unmarshal([]byte(s), &parsed) == nil {
			a = parsed
		} else {
			a = map[string]any{"arguments": s}
		}
	}
	am, _ := a.(map[string]any)
	if am == nil {
		am = map[string]any{}
	}
	return resolveName(inner, declared), am
}

func plainName(name string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(name) {
		if unicode.IsSpace(r) || r == '_' || r == '.' || r == '-' {
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

type toolShape struct {
	props    map[string]any
	required []string
}

func shapeOf(fn agentV3Fn) toolShape {
	var p any = fn.Parameters
	if s, ok := p.(string); ok {
		var parsed any
		if json.Unmarshal([]byte(s), &parsed) == nil {
			p = parsed
		} else {
			p = nil
		}
	}
	m, _ := p.(map[string]any)
	var props map[string]any
	if m != nil {
		props, _ = m["properties"].(map[string]any)
	}
	if props == nil {
		props = map[string]any{}
	}
	var req []string
	if m != nil {
		if arr, ok := m["required"].([]any); ok {
			for _, v := range arr {
				if s, ok := v.(string); ok {
					req = append(req, s)
				}
			}
		} else if arr, ok := m["required"].([]string); ok {
			req = append(req, arr...)
		}
	}
	return toolShape{props: props, required: req}
}

func jsonTypeName(v any) string {
	if v == nil {
		return "null"
	}
	switch v.(type) {
	case []any:
		return "array"
	case string:
		return "string"
	case bool:
		return "boolean"
	case float64, float32, int, int64, json.Number:
		return "number"
	case map[string]any:
		return "object"
	}
	return "unknown"
}

func takes(p any, v any) bool {
	pm, _ := p.(map[string]any)
	typ := jsonTypeName(v)
	if pm != nil {
		if tv, ok := pm["type"]; ok && tv != nil {
			var types []string
			switch t := tv.(type) {
			case string:
				types = []string{t}
			case []any:
				for _, x := range t {
					if s, ok := x.(string); ok {
						types = append(types, s)
					}
				}
			}
			if len(types) > 0 {
				allowed := false
				for _, t := range types {
					if t == typ {
						allowed = true
						break
					}
				}
				if !allowed && typ == "number" {
					if f, ok := v.(float64); ok && f == float64(int64(f)) {
						for _, t := range types {
							if t == "integer" {
								allowed = true
								break
							}
						}
					}
				}
				if !allowed {
					return false
				}
			}
		}
		if ev, ok := pm["enum"].([]any); ok {
			found := false
			for _, e := range ev {
				if reflect.DeepEqual(e, v) {
					found = true
					break
				}
			}
			if !found {
				return false
			}
		}
	}
	return true
}

func fits(args map[string]any, shape toolShape) bool {
	for _, k := range shape.required {
		if _, ok := args[k]; !ok {
			return false
		}
	}
	for k, v := range args {
		p, ok := shape.props[k]
		if !ok || !takes(p, v) {
			return false
		}
	}
	return true
}

var reStartsAgent = regexp.MustCompile(`(?i)(?:^|__)(?:task|(?:(?:spawn|run|start|launch)[_-]?)?(?:sub[_-]?)?agent)$`)

func startsAgent(name string) bool { return reStartsAgent.MatchString(name) }

func carriesConversation(about string) bool {
	low := strings.ToLower(about)
	for _, phrase := range []string{"fork", "inherit", "already sees"} {
		from := 0
		for {
			idx := strings.Index(low[from:], phrase)
			if idx < 0 {
				break
			}
			abs := from + idx
			pre := strings.TrimRight(low[:abs], " \t")
			negated := false
			for _, w := range []string{"not", "never", "without"} {
				if strings.HasSuffix(pre, w) {
					rest := strings.TrimRight(pre[:len(pre)-len(w)], " \t")
					if rest == "" || !isWordRune(lastRune(rest)) {
						negated = true
						break
					}
				}
			}
			if !negated && strings.HasSuffix(low[:abs], "n't ") {
				negated = true
			}
			if !negated {
				return true
			}
			from = abs + len(phrase)
		}
	}
	return false
}

func lastRune(s string) rune {
	r, _ := utf8.DecodeLastRuneInString(s)
	return r
}

func isWordRune(r rune) bool {
	return unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_'
}

var reOmitFork = regexp.MustCompile(`(?i:\bomit[^.\n]*\bfork)`)

func startsFresh(fn agentV3Fn) bool {
	if !startsAgent(fn.Name) {
		return false
	}
	shape := shapeOf(fn)
	prompt, ok := shape.props["prompt"]
	if !ok {
		return false
	}
	pm, _ := prompt.(map[string]any)
	if pm != nil {
		if _, has := pm["type"]; has && !takes(map[string]any{"type": pm["type"]}, "") {
			return false
		}
	}
	for k := range shape.props {
		if strings.Contains(strings.ToLower(k), "fork") {
			return false
		}
	}
	firstSentence := strings.SplitN(strings.SplitN(fn.Description, "\n", 2)[0], ".", 2)[0]
	if carriesConversation(firstSentence) {
		return false
	}
	if desc, ok := pm["description"]; ok && carriesConversation(agentV3Str(desc)) {
		return false
	}
	if reOmitFork.MatchString(fn.Description) {
		return false
	}
	return true
}

func isTraeAgent(kind string) bool {
	switch strings.ToLower(kind) {
	case "search", "generalpurposetask", "linuxoperationexpert":
		return true
	}
	return false
}

var agentTypeFields = []string{"subagent_type", "agent_type", "agent_preset", "agent"}

func freshAgent(args map[string]any, offered []agentV3Fn) (string, map[string]any, bool) {
	var matches []agentV3Fn
	for _, fn := range offered {
		if startsFresh(fn) {
			matches = append(matches, fn)
		}
	}
	if len(matches) != 1 || strings.Contains(matches[0].Name, "__") {
		return "", nil, false
	}
	shape := shapeOf(matches[0])
	query, hasQuery := args["query"]
	promptV, hasPrompt := args["prompt"]
	kind := agentV3Str(args["subagent_type"])
	language := agentV3Str(args["response_language"])
	out := map[string]any{}
	for k, v := range args {
		switch k {
		case "query", "prompt", "subagent_type", "response_language":
			continue
		}
		if v != nil && v != "" {
			out[k] = v
		}
	}
	var work []string
	seenWork := map[string]bool{}
	for _, pair := range []struct {
		ok bool
		v  any
	}{{hasQuery, query}, {hasPrompt, promptV}} {
		if !pair.ok || pair.v == nil || pair.v == "" {
			continue
		}
		s := agentV3Str(pair.v)
		if !seenWork[s] {
			seenWork[s] = true
			work = append(work, s)
		}
	}
	if len(work) != 1 {
		return "", nil, false
	}
	if s, ok := func() (string, bool) {
		if hasQuery && query != nil && query != "" {
			x, ok := query.(string)
			return x, ok
		}
		x, ok := promptV.(string)
		return x, ok
	}(); !ok || strings.TrimSpace(s) == "" {
		return "", nil, false
	}
	out["prompt"] = work[0]
	if language != "" && hasKey(shape.props, "response_language") {
		out["response_language"] = language
	}
	field := ""
	for _, k := range agentTypeFields {
		if hasKey(shape.props, k) {
			field = k
			break
		}
	}
	if kind != "" && field != "" {
		if _, exists := out[field]; !exists {
			allowed := false
			if pm, ok := shape.props[field].(map[string]any); ok {
				if arr, ok := pm["enum"].([]any); ok {
					for _, x := range arr {
						if agentV3Str(x) == kind {
							allowed = true
						}
					}
				}
			}
			if allowed || (field == "subagent_type" && !isTraeAgent(plainName(kind))) {
				out[field] = kind
			}
		}
	}
	if !fits(out, shape) {
		return "", nil, false
	}
	return matches[0].Name, out, true
}

func taskToAgent(args map[string]any, offered []agentV3Fn) (string, map[string]any, bool) {
	var matches []agentV3Fn
	for _, fn := range offered {
		if startsAgent(fn.Name) {
			matches = append(matches, fn)
		}
	}
	if len(matches) != 1 {
		return "", nil, false
	}
	fn := matches[0]
	shape := shapeOf(fn)
	description := agentV3Str(args["description"])
	query, hasQuery := args["query"]
	promptV, hasPrompt := args["prompt"]
	kind := agentV3Str(args["subagent_type"])
	language := agentV3Str(args["response_language"])
	out := map[string]any{}
	for k, v := range args {
		switch k {
		case "description", "query", "prompt", "subagent_type", "response_language":
			continue
		}
		if v != nil && v != "" {
			out[k] = v
		}
	}
	var work []string
	seenWork := map[string]bool{}
	for _, pair := range []struct {
		ok bool
		v  any
	}{{hasQuery, query}, {hasPrompt, promptV}} {
		if !pair.ok || pair.v == nil || pair.v == "" {
			continue
		}
		s := agentV3Str(pair.v)
		if !seenWork[s] {
			seenWork[s] = true
			work = append(work, s)
		}
	}
	if len(work) != 1 ||
		!(func() bool {
			if hasQuery && query != nil && query != "" {
				_, ok := query.(string)
				return ok
			}
			_, ok := promptV.(string)
			return ok
		}()) || strings.TrimSpace(work[0]) == "" {
		return "", nil, false
	}
	field := ""
	for _, k := range []string{"prompt", "message", "input", "query"} {
		if hasKey(shape.props, k) {
			field = k
			break
		}
	}
	if field == "" {
		return "", nil, false
	}
	out[field] = work[0]
	if description != "" && hasKey(shape.props, "description") {
		if _, exists := out["description"]; !exists {
			out["description"] = description
		}
	}
	if language != "" && hasKey(shape.props, "response_language") {
		out["response_language"] = language
	}
	typeField := ""
	for _, k := range agentTypeFields {
		if hasKey(shape.props, k) {
			typeField = k
			break
		}
	}
	if kind != "" && typeField != "" {
		if _, exists := out[typeField]; !exists {
			allowed := false
			if pm, ok := shape.props[typeField].(map[string]any); ok {
				if arr, ok := pm["enum"].([]any); ok {
					for _, x := range arr {
						if agentV3Str(x) == kind {
							allowed = true
						}
					}
				}
			}
			if allowed || (typeField == "subagent_type" && !isTraeAgent(plainName(kind))) {
				out[typeField] = kind
			}
		}
	}
	if !fits(out, shape) {
		return "", nil, false
	}
	return fn.Name, out, true
}

type av3Call struct {
	Name string
	Args map[string]any
}

func declaredCall(call av3Call, declared map[string]bool, offered []agentV3Fn) av3Call {
	if declared[call.Name] {
		return call
	}
	name := plainName(call.Name)
	var same []agentV3Fn
	for _, fn := range offered {
		if plainName(fn.Name) == name {
			same = append(same, fn)
		}
	}
	if len(same) == 1 && fits(call.Args, shapeOf(same[0])) {
		return av3Call{Name: same[0].Name, Args: call.Args}
	}
	if name == "task" {
		if n, a, ok := freshAgent(call.Args, offered); ok {
			return av3Call{Name: n, Args: a}
		}
		if n, a, ok := taskToAgent(call.Args, offered); ok {
			return av3Call{Name: n, Args: a}
		}
	}
	return call
}

func clientsOwn(name string, args map[string]any, offered []agentV3Fn) bool {
	if name != "Agent" && name != "SendMessage" {
		return false
	}
	if len(args) == 0 {
		return false
	}
	for _, fn := range offered {
		if fn.Name == name && fits(args, shapeOf(fn)) {
			return true
		}
	}
	return false
}

// AgentV3Interrupt 尽力取消一个仍在跑的任务（明文 JSON {"task_id": ...}）。
func (c *Client) AgentV3Interrupt(a *auth.Auth, taskID string) error {
	tid := strings.TrimSpace(taskID)
	if tid == "" || a == nil {
		return nil
	}
	body, err := json.Marshal(map[string]string{"task_id": tid})
	if err != nil {
		return err
	}
	req, err := http.NewRequest(http.MethodPost, c.agentBase()+EpAgentV3Interrupt, bytes.NewReader(body))
	if err != nil {
		return err
	}
	applyV3Headers(req, a, "", "", 0)
	base := c.HTTP
	if base == nil {
		base = &http.Client{Timeout: 3 * time.Second}
	}
	// 独立短超时，避免复用 HTTP 客户端的 120s，也不修改共享 Client。
	hc := &http.Client{Transport: base.Transport, Timeout: 3 * time.Second}
	resp, err := hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode >= 400 {
		return fmt.Errorf("agent-v3 interrupt: http %d: %s", resp.StatusCode, truncate(string(raw), 200))
	}
	return nil
}

// parseAgentV3Payload 解析 OpenAI chat 请求体为 map。
func parseAgentV3Payload(body []byte) (map[string]any, error) {
	var payload map[string]any
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, err
	}
	if payload == nil {
		return nil, errors.New("payload must be a JSON object")
	}
	return payload, nil
}

// UnsealAgentV3 解出 AES-256-GCM 加密的 create_agent_task 请求体（测试/调试用）。
func UnsealAgentV3(bodyB64, pin, at string) ([]byte, error) {
	return unsealV3(bodyB64, pin, at)
}

// SealAgentV3 加密明文请求体（测试/调试用）；返回 base64 body、pin、at、毫秒时间戳。
func SealAgentV3(plain []byte, now time.Time) (body, pin, at string, atMs int64, err error) {
	return sealV3(plain, now)
}
