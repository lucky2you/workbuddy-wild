package traework

import (
	"bufio"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"time"
)

// ErrAgentV3Truncated 上游流在 turn_completion 之前结束，但已经流出过正文/推理。
var ErrAgentV3Truncated = errors.New("agent-v3 stream ended before turn_completion (turn_cut_early)")

// ErrEmptyStream 上游流在 turn_completion 前结束且没有可见输出。
var ErrEmptyStream = errors.New("agent-v3 returned empty content")

// AgentV3Decoder 把 create_agent_task 的 SSE 字节流解码成既有的 *SOLOEvent。
type AgentV3Decoder struct {
	br     *bufio.Reader
	closer io.Closer

	allowed  map[string]bool
	offered  []agentV3Fn
	declared map[string]bool
	slots    map[string]bool
	hasTools bool

	evName   string
	evData   strings.Builder
	sawEvent bool

	pending     []*SOLOEvent
	terminalErr error
	done        bool
	eof         bool
	emittedDone bool

	firstEvent      bool
	hasText         bool
	hasReasoning    bool
	sawParent       bool
	taskID          string
	finishReason    string
	sawTurnComplet  bool
	taskCompletion  *bool
	usage           map[string]any
	usageFrames     []map[string]any
	usageTotalGiven bool
	explicitCredit  bool

	// visible() 状态：ToolSearch/DeferExecuteTool 的发现步骤与短 preamble 暂存。
	held      []map[string]any
	hold      bool
	holdStart time.Time
	holdShown int
	holdChars int

	toolSlots  map[string]*av3ToolSlot
	toolOrder  []string
	cloudSlots map[string]*av3ToolSlot
	cloudOrder []string
}

type av3ToolSlot struct {
	id        string
	name      string
	fragments []any
}

// NewAgentV3Decoder 包装 agent-v3 SSE 流（兼容参考实现的简单签名）。
func NewAgentV3Decoder(r io.Reader, allowedNames []string) *AgentV3Decoder {
	d := &AgentV3Decoder{
		br:         bufio.NewReaderSize(r, 64*1024),
		firstEvent: true,
		toolSlots:  map[string]*av3ToolSlot{},
		cloudSlots: map[string]*av3ToolSlot{},
		declared:   map[string]bool{},
		slots:      map[string]bool{},
	}
	if c, ok := r.(io.Closer); ok {
		d.closer = c
	}
	if len(allowedNames) > 0 {
		d.allowed = make(map[string]bool, len(allowedNames))
		for _, n := range allowedNames {
			d.allowed[n] = true
			d.declared[n] = true
			d.offered = append(d.offered, agentV3Fn{Name: n})
		}
		d.hasTools = true
	}
	// 与 JS v3Parts 一致：即使没有声明工具，availableToolList 仍会补满 16 个
	// 占位槽，因此解码器必须知道这些占位槽并丢弃对它们的调用。
	names := make([]string, 0, len(d.offered))
	for _, fn := range d.offered {
		names = append(names, toolLabel(fn.Name, d.declared))
	}
	_, slots := slotNamesOf(names)
	for _, s := range slots {
		d.slots[s] = true
	}
	return d
}

func newAgentV3Decoder(r io.Reader, req *AgentV3Request) *AgentV3Decoder {
	if req == nil {
		return NewAgentV3Decoder(r, nil)
	}
	d := &AgentV3Decoder{
		br:         bufio.NewReaderSize(r, 64*1024),
		firstEvent: true,
		toolSlots:  map[string]*av3ToolSlot{},
		cloudSlots: map[string]*av3ToolSlot{},
		allowed:    map[string]bool{},
		declared:   map[string]bool{},
		slots:      map[string]bool{},
		offered:    req.Tools.Offered,
		hasTools:   len(req.Tools.Offered) > 0,
	}
	if c, ok := r.(io.Closer); ok {
		d.closer = c
	}
	if len(req.Tools.Declared) > 0 {
		d.declared = req.Tools.Declared
	} else {
		for _, n := range req.AllowedNames {
			d.declared[n] = true
		}
	}
	for n := range d.declared {
		d.allowed[n] = true
	}
	if len(req.Tools.Slots) > 0 {
		for k, v := range req.Tools.Slots {
			d.slots[k] = v
		}
	} else {
		names := make([]string, 0, len(req.Tools.Offered))
		for _, fn := range req.Tools.Offered {
			names = append(names, toolLabel(fn.Name, d.declared))
		}
		_, sl := slotNamesOf(names)
		d.slots = map[string]bool{}
		for _, s := range sl {
			d.slots[s] = true
		}
	}
	return d
}

func (d *AgentV3Decoder) TaskID() string { return d.taskID }

func (d *AgentV3Decoder) TaskFinished() bool { return d.sawTurnComplet || d.emittedDone }

func (d *AgentV3Decoder) Close() error {
	if d.closer != nil {
		return d.closer.Close()
	}
	return nil
}

func sseLine(br *bufio.Reader) (string, error) {
	line, err := br.ReadString('\n')
	if err != nil {
		if err == io.EOF && len(line) > 0 {
			return line, nil
		}
		return line, err
	}
	return line, nil
}

func (d *AgentV3Decoder) nextRawEvent() (string, any, error) {
	if d.eof {
		return "", nil, io.EOF
	}
	for {
		line, err := sseLine(d.br)
		if err != nil && err != io.EOF {
			return "", nil, err
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			if d.evName != "" || d.evData.Len() > 0 {
				name, data := d.flushEvent()
				return name, data, nil
			}
			if err == io.EOF {
				d.eof = true
				return "", nil, io.EOF
			}
			continue
		}
		switch {
		case strings.HasPrefix(line, ":"):
		case strings.HasPrefix(line, "event:"):
			d.sawEvent = true
			d.evName = strings.TrimSpace(line[len("event:"):])
		case strings.HasPrefix(line, "data:"):
			val := strings.TrimLeft(line[len("data:"):], " ")
			if d.evData.Len() > 0 {
				d.evData.WriteByte('\n')
			}
			d.evData.WriteString(val)
		default:
			if !d.sawEvent && d.evData.Len() == 0 && strings.HasPrefix(strings.TrimSpace(line), "{") {
				d.evData.WriteString(strings.TrimSpace(line))
			}
		}
		if err == io.EOF {
			d.eof = true
			if d.evName != "" || d.evData.Len() > 0 {
				name, data := d.flushEvent()
				return name, data, nil
			}
			return "", nil, io.EOF
		}
	}
}

func (d *AgentV3Decoder) flushEvent() (string, any) {
	name := d.evName
	raw := d.evData.String()
	d.evName = ""
	d.evData.Reset()
	if strings.TrimSpace(raw) == "" {
		return name, map[string]any{}
	}
	var v any
	if json.Unmarshal([]byte(raw), &v) != nil {
		return name, raw
	}
	return name, v
}

func (d *AgentV3Decoder) Next() (*SOLOEvent, error) {
	for {
		if len(d.pending) > 0 {
			ev := d.pending[0]
			d.pending = d.pending[1:]
			return ev, nil
		}
		if d.terminalErr != nil {
			err := d.terminalErr
			d.terminalErr = nil
			d.done = true
			return nil, err
		}
		if d.done {
			return nil, io.EOF
		}
		name, data, err := d.nextRawEvent()
		if err == io.EOF {
			d.done = true
			d.finalize()
			continue
		}
		if err != nil {
			d.done = true
			return nil, err
		}
		d.handleRaw(name, data)
	}
}

func (d *AgentV3Decoder) emitError(code any, codeName, msg string) {
	if msg == "" {
		msg = "Trae's agent task returned an error"
	}
	ev := &SOLOEvent{
		Event:        "error",
		ErrorCode:    av3ToInt64(code),
		ErrorCodeStr: codeName,
		ErrorMessage: msg,
	}
	if ev.ErrorCode == 0 && ev.ErrorCodeStr == "" && code != nil {
		if s := av3ToString(code); s != "" {
			if n, ok := av3NonNegInt(code); ok {
				ev.ErrorCode = int64(n)
			} else {
				ev.ErrorCodeStr = s
			}
		}
	}
	d.pending = append(d.pending, ev)
	d.done = true
}

func (d *AgentV3Decoder) emitOutput(text, reasoning string) {
	if text == "" && reasoning == "" {
		return
	}
	if text != "" {
		d.hasText = true
	}
	if reasoning != "" {
		d.hasReasoning = true
	}
	d.pending = append(d.pending, &SOLOEvent{Event: "output", Response: text, Reasoning: reasoning})
}

func (d *AgentV3Decoder) handleRaw(event string, data any) {
	// 子代理事件（带 parent_agent_run_id）只用于判断 cloud Task 是否真的跑过，
	// 不进入客户端可见回答。
	if m, ok := data.(map[string]any); ok {
		if av3Truthy(m["parent_agent_run_id"]) {
			d.sawParent = true
		}
	}
	// 不可见过滤（对应 JS visible()）。
	if d.hasTools {
		if m, ok := data.(map[string]any); ok && av3Truthy(m["parent_agent_run_id"]) {
			switch event {
			case "history", "thought", "tool_call", "message", "output":
				return
			}
		}
		if event == "history" {
			role, names := historyStep(data)
			if role == "assistant" && len(names) > 0 {
				allSearch := true
				hasDefer := false
				for _, n := range names {
					if n != "ToolSearch" {
						allSearch = false
					}
					if n == "DeferExecuteTool" {
						hasDefer = true
					}
				}
				if allSearch {
					d.held = nil
				} else if hasDefer {
					kept := make([]map[string]any, 0, len(d.held))
					for _, p := range d.held {
						if t := agentV3Str(p["thought"]); t != "" {
							kept = append(kept, map[string]any{"thought": t})
						}
					}
					d.held = kept
				}
			}
			d.flushHeld()
			d.hold = role == "user" || role == "tool"
			d.holdStart = time.Time{}
			d.holdShown = 0
			d.holdChars = 0
			return
		}
		if d.hold && event == "thought" {
			if m, ok := data.(map[string]any); ok {
				if len(d.held) == 0 {
					d.holdStart = time.Now()
				}
				cp := make(map[string]any, len(m))
				for k, v := range m {
					cp[k] = v
				}
				d.held = append(d.held, cp)
				d.holdShown += len(agentV3Str(m["thought"]))
				d.holdChars += len(agentV3Str(m["reasoning_content"]))
				if d.holdShown < 160 && d.holdChars < 4096 && len(d.held) < 1024 && time.Since(d.holdStart) < 2*time.Second {
					return
				}
				d.hold = false
				d.flushHeld()
				return
			}
		}
		switch event {
		case "output", "message", "turn_completion", "done", "chat_done":
			d.hold = false
			d.flushHeld()
		}
	}
	d.handleSemantic(event, data)
}

func (d *AgentV3Decoder) flushHeld() {
	if len(d.held) == 0 {
		return
	}
	held := d.held
	d.held = nil
	for _, m := range held {
		d.handleSemantic("thought", m)
	}
	d.holdShown = 0
	d.holdChars = 0
}

func historyStep(data any) (role string, names []string) {
	m, _ := data.(map[string]any)
	if m == nil {
		return "", nil
	}
	var h any = m["history_data"]
	if s, ok := h.(string); ok {
		var v any
		if json.Unmarshal([]byte(s), &v) == nil {
			h = v
		} else {
			return "", nil
		}
	}
	hm, _ := h.(map[string]any)
	if hm == nil {
		return "", nil
	}
	var msgs any = hm["messages"]
	if s, ok := msgs.(string); ok {
		var v any
		if json.Unmarshal([]byte(s), &v) != nil {
			return "", nil
		}
		msgs = v
	}
	mm, _ := msgs.(map[string]any)
	if mm == nil {
		return "", nil
	}
	raw, _ := mm["raw_messages"].([]any)
	if len(raw) == 0 {
		return "", nil
	}
	msg, _ := raw[0].(map[string]any)
	if msg == nil {
		return "", nil
	}
	role = av3ToString(msg["role"])
	if msg["role"] == nil {
		role = ""
	}
	rawCalls, hasCalls := msg["tool_calls"]
	if !hasCalls || rawCalls == nil {
		return role, nil
	}
	calls, ok := rawCalls.([]any)
	if !ok {
		return "", nil
	}
	if len(calls) == 0 {
		return role, nil
	}
	names = make([]string, 0, len(calls))
	for _, ci := range calls {
		c, ok := ci.(map[string]any)
		if !ok {
			return "", nil
		}
		fc, _ := c["function_call"].(map[string]any)
		if fc == nil {
			names = append(names, "")
			continue
		}
		names = append(names, av3ToString(fc["name"]))
	}
	return role, names
}

func (d *AgentV3Decoder) handleSemantic(event string, data any) {
	if event == "" && data != nil {
		if s, ok := data.(string); ok && strings.HasPrefix(strings.TrimSpace(s), "{") {
			var parsed map[string]any
			if json.Unmarshal([]byte(strings.TrimSpace(s)), &parsed) == nil {
				data = parsed
			}
		}
		if m, ok := data.(map[string]any); ok {
			if (m["code"] != nil || m["error"] != nil) && !av3Truthy(m["thought"]) && !av3Truthy(m["content"]) {
				d.emitErrorPayload(m, data)
				return
			}
		} else if s, ok := data.(string); ok && strings.TrimSpace(s) != "" {
			d.emitError(nil, "", s)
			return
		}
	}
	m, ok := data.(map[string]any)
	if !ok {
		if event == "error" {
			d.emitError(nil, "", av3ToString(data))
		}
		return
	}
	switch event {
	case "task_created":
		if tid := strings.TrimSpace(agentV3Str(m["task_id"])); tid != "" {
			d.taskID = tid
		}
	case "error":
		d.emitErrorPayload(m, data)
	case "thought":
		reasoning := agentV3Str(m["reasoning_content"])
		thought := agentV3Str(m["thought"])
		d.emitOutput(thought, reasoning)
	case "output", "message":
		reasoning := agentV3Str(m["reasoning_content"])
		text := agentV3Str(m["response"])
		if text == "" {
			text = agentV3Str(m["content"])
		}
		d.emitOutput(text, reasoning)
	case "tool_call":
		d.handleToolCall(m)
	case "token_usage":
		d.handleTokenUsage(m)
	case "turn_completion", "done", "chat_done":
		d.sawTurnComplet = true
		if v, present := m["task_completion"]; present {
			b := av3Truthy(v)
			d.taskCompletion = &b
		}
		fin := firstNonEmpty(agentV3Str(m["finish_reason"]), agentV3Str(m["stop_reason"]))
		if r := mapFinishReason(strings.ToLower(strings.TrimSpace(fin)), true); r != "" {
			d.finishReason = r
		}
	}
}

func (d *AgentV3Decoder) emitErrorPayload(m map[string]any, raw any) {
	code := m["code"]
	msg := firstNonEmpty(agentV3Str(m["message"]), agentV3Str(m["msg"]))
	if em, ok := m["error"].(map[string]any); ok {
		if code == nil {
			code = em["code"]
		}
		if msg == "" {
			msg = agentV3Str(em["message"])
		}
	}
	if msg == "" && m["error"] != nil {
		if _, isMap := m["error"].(map[string]any); !isMap {
			msg = av3ToString(m["error"])
		}
	}
	if msg == "" {
		if s, ok := raw.(string); ok {
			msg = strings.TrimSpace(s)
		}
	}
	if msg == "" {
		if cs := av3ToString(code); cs != "" {
			msg = cs
		}
	}
	codeName := ""
	if _, isNum := av3NonNegInt(code); !isNum && code != nil {
		codeName = av3ToString(code)
	}
	d.emitError(code, codeName, msg)
}

func mapFinishReason(reason string, whitelist bool) string {
	if whitelist {
		switch reason {
		case "stop", "end_turn", "tool_use", "tool_calls", "length", "max_tokens", "content_filter":
		default:
			return ""
		}
	}
	switch reason {
	case "end_turn":
		return "stop"
	case "tool_use":
		return "tool_calls"
	case "max_tokens":
		return "length"
	}
	return reason
}

func (d *AgentV3Decoder) handleToolCall(m map[string]any) {
	tcid := strings.TrimSpace(firstNonEmpty(
		agentV3Str(m["toolcall_id"]), agentV3Str(m["tool_call_id"]), agentV3Str(m["toolCallId"])))
	name := strings.TrimSpace(firstNonEmpty(agentV3Str(m["tool_name"]), agentV3Str(m["name"])))
	cloud := m["require_local_execution"] == false
	if cloud && name != "Task" {
		return
	}
	if tcid == "" && name == "" {
		return
	}
	key := tcid
	if key == "" {
		key = "name:" + name
	}
	slots, order := d.toolSlots, &d.toolOrder
	if cloud {
		slots, order = d.cloudSlots, &d.cloudOrder
	}
	slot, ok := slots[key]
	if !ok {
		id := tcid
		if id == "" {
			id = "call_" + ugRandHex(12)
		}
		slot = &av3ToolSlot{id: id, name: name}
		slots[key] = slot
		*order = append(*order, key)
	}
	if name != "" {
		slot.name = name
	}
	var args any
	hasArgs := false
	if v, has := m["arguments"]; has && v != nil {
		args, hasArgs = v, true
	} else if v, has := m["args"]; has && v != nil {
		args, hasArgs = v, true
	}
	if hasArgs {
		if s, ok := args.(string); !ok || s != "" {
			slot.fragments = append(slot.fragments, args)
		}
	}
}

func av3ToInt64(v any) int64 {
	n, ok := av3NonNegInt(v)
	if !ok {
		return 0
	}
	return int64(n)
}

func av3NonNegInt(v any) (int64, bool) {
	switch x := v.(type) {
	case float64:
		if x < 0 {
			return 0, false
		}
		return int64(x), true
	case float32:
		if x < 0 {
			return 0, false
		}
		return int64(x), true
	case int:
		if x < 0 {
			return 0, false
		}
		return int64(x), true
	case int64:
		if x < 0 {
			return 0, false
		}
		return x, true
	case json.Number:
		n, err := x.Int64()
		if err != nil || n < 0 {
			return 0, false
		}
		return n, true
	case string:
		s := strings.TrimSpace(x)
		if s == "" {
			return 0, false
		}
		n, err := strconvParseInt(s)
		if err != nil || n < 0 {
			return 0, false
		}
		return n, true
	}
	return 0, false
}

func strconvParseInt(s string) (int64, error) {
	var n int64
	var neg bool
	if strings.HasPrefix(s, "-") {
		neg = true
		s = s[1:]
	}
	if s == "" {
		return 0, errors.New("empty")
	}
	for _, r := range s {
		if r < '0' || r > '9' {
			return 0, errors.New("not int")
		}
		n = n*10 + int64(r-'0')
	}
	if neg {
		n = -n
	}
	return n, nil
}

func av3ToString(v any) string {
	if v == nil {
		return ""
	}
	if s, ok := v.(string); ok {
		return s
	}
	if b, err := json.Marshal(v); err == nil {
		return string(b)
	}
	return agentV3Str(v)
}

func av3Truthy(v any) bool {
	switch x := v.(type) {
	case nil:
		return false
	case bool:
		return x
	case string:
		s := strings.ToLower(strings.TrimSpace(x))
		return s != "" && s != "0" && s != "false" && s != "null"
	case float64:
		return x != 0
	case int:
		return x != 0
	case int64:
		return x != 0
	}
	return true
}

func (d *AgentV3Decoder) handleTokenUsage(m map[string]any) {
	src := m
	if u, ok := m["usage"].(map[string]any); ok {
		src = u
	}
	numericKeys := []string{
		"prompt_tokens", "completion_tokens", "total_tokens", "reasoning_tokens",
		"cache_creation_input_tokens", "cache_read_input_tokens", "cached_tokens",
		"prompt_cache_hit_tokens", "prompt_cache_miss_tokens",
	}
	frame := map[string]any{}
	bad := false
	for _, key := range numericKeys {
		v, ok := src[key]
		if !ok || v == nil {
			continue
		}
		if _, isBool := v.(bool); isBool {
			bad = true
			break
		}
		n, ok := av3NonNegInt(v)
		if !ok {
			bad = true
			break
		}
		frame[key] = float64(n)
	}
	if !bad {
		if _, ok := frame["prompt_tokens"]; !ok {
			if v, ok := src["input_tokens"]; ok && v != nil {
				if n, ok := av3NonNegInt(v); ok {
					frame["prompt_tokens"] = float64(n)
				} else {
					bad = true
				}
			}
		}
	}
	if !bad {
		if _, ok := frame["completion_tokens"]; !ok {
			if v, ok := src["output_tokens"]; ok && v != nil {
				if n, ok := av3NonNegInt(v); ok {
					frame["completion_tokens"] = float64(n)
				} else {
					bad = true
				}
			}
		}
	}
	if bad {
		return
	}
	for _, key := range []string{"credits", "credit", "original_credits", "credit_cost", "consumed_credits"} {
		if v, ok := src[key]; ok && v != nil {
			frame[key] = v
		}
	}
	if v, ok := src["billable"]; ok && v != nil {
		frame["billable"] = av3Truthy(v)
	}
	for _, key := range []string{"prompt_tokens_details", "completion_tokens_details"} {
		if dd, ok := src[key].(map[string]any); ok {
			cp := make(map[string]any, len(dd))
			for k, v := range dd {
				cp[k] = v
			}
			frame[key] = cp
		}
	}
	if len(frame) == 0 {
		return
	}
	if v, ok := src["credit"]; ok && v != nil {
		d.explicitCredit = true
	}
	if _, ok := frame["credit"]; !ok && !d.explicitCredit {
		for _, k := range []string{"credits", "original_credits", "credit_cost", "consumed_credits"} {
			if v, ok := frame[k]; ok && v != nil {
				frame["credit"] = v
				break
			}
		}
	}
	if d.usage == nil {
		d.usage = map[string]any{}
	}
	if _, ok := frame["total_tokens"]; ok {
		d.usageTotalGiven = true
	}
	if _, ok := frame["total_tokens"]; !ok {
		pt, _ := av3NonNegInt(frame["prompt_tokens"])
		ct, _ := av3NonNegInt(frame["completion_tokens"])
		frame["total_tokens"] = float64(pt + ct)
	}
	mirrorOpenAIUsage(frame)
	for k, v := range frame {
		if k == "prompt_tokens_details" || k == "completion_tokens_details" {
			if old, ok := d.usage[k].(map[string]any); ok {
				if nv, ok := v.(map[string]any); ok {
					merged := make(map[string]any, len(old)+len(nv))
					for kk, vv := range old {
						merged[kk] = vv
					}
					for kk, vv := range nv {
						merged[kk] = vv
					}
					d.usage[k] = merged
					continue
				}
			}
		}
		d.usage[k] = v
	}
	d.usageFrames = append(d.usageFrames, av3CloneUsage(frame))
}

func av3CloneUsage(u map[string]any) map[string]any {
	out := make(map[string]any, len(u))
	for k, v := range u {
		if m, ok := v.(map[string]any); ok {
			cp := make(map[string]any, len(m))
			for kk, vv := range m {
				cp[kk] = vv
			}
			out[k] = cp
		} else {
			out[k] = v
		}
	}
	return out
}

func mirrorOpenAIUsage(u map[string]any) {
	if u == nil {
		return
	}
	if _, ok := u["prompt_tokens"]; !ok {
		if v, ok := u["input_tokens"]; ok {
			u["prompt_tokens"] = v
		}
	}
	if _, ok := u["completion_tokens"]; !ok {
		if v, ok := u["output_tokens"]; ok {
			u["completion_tokens"] = v
		}
	}
	if v, ok := u["prompt_tokens"]; ok {
		u["input_tokens"] = v
	}
	if v, ok := u["completion_tokens"]; ok {
		u["output_tokens"] = v
	}
	details, _ := u["prompt_tokens_details"].(map[string]any)
	if details == nil {
		details = map[string]any{}
	}
	if _, has := details["cached_tokens"]; !has {
		for _, k := range []string{"cache_read_input_tokens", "cached_tokens", "prompt_cache_hit_tokens"} {
			if v, ok := u[k]; ok && v != nil {
				details["cached_tokens"] = v
				break
			}
		}
	}
	if len(details) > 0 {
		u["prompt_tokens_details"] = details
	}
	cd, _ := u["completion_tokens_details"].(map[string]any)
	if cd == nil {
		cd = map[string]any{}
	}
	if _, has := cd["reasoning_tokens"]; !has {
		if v, ok := u["reasoning_tokens"]; ok && v != nil {
			cd["reasoning_tokens"] = v
		}
	}
	if len(cd) > 0 {
		u["completion_tokens_details"] = cd
	}
	if _, ok := u["total_tokens"]; !ok {
		pt := av3Number(u["prompt_tokens"])
		ct := av3Number(u["completion_tokens"])
		u["total_tokens"] = pt + ct
	}
}

func av3Number(v any) float64 {
	switch x := v.(type) {
	case float64:
		return x
	case float32:
		return float64(x)
	case int:
		return float64(x)
	case int64:
		return float64(x)
	case json.Number:
		f, _ := x.Float64()
		return f
	}
	return 0
}

// turnUsage 合并一轮内多次模型调用的 token_usage：与下帧 prompt_tokens 相同的
// 重复帧丢弃，首帧的 prompt/cache 保留，completion 求和。
func turnUsage(calls []map[string]any) map[string]any {
	each := make([]map[string]any, 0, len(calls))
	for i, u := range calls {
		if i+1 < len(calls) {
			cur, hasCur := u["prompt_tokens"]
			next, hasNext := calls[i+1]["prompt_tokens"]
			if hasCur == hasNext && (!hasCur || av3Number(cur) == av3Number(next)) {
				continue
			}
		}
		each = append(each, u)
	}
	if len(each) == 0 {
		return nil
	}
	if len(each) < 2 {
		return av3CloneUsage(each[0])
	}
	first := av3CloneUsage(each[0])
	delete(first, "completion_tokens_details")
	var written, thought float64
	for _, u := range each {
		written += av3Number(u["completion_tokens"])
		if cd, ok := u["completion_tokens_details"].(map[string]any); ok {
			thought += av3Number(cd["reasoning_tokens"])
		}
	}
	first["completion_tokens"] = written
	first["total_tokens"] = av3Number(first["prompt_tokens"]) + written
	if thought != 0 {
		first["completion_tokens_details"] = map[string]any{"reasoning_tokens": thought}
	}
	mirrorOpenAIUsage(first)
	return first
}

func (d *AgentV3Decoder) pushCall(id, name string, args map[string]any, out *[]map[string]any) {
	if d.slots[name] {
		return
	}
	un, ua := unwrapCall(name, args, d.declared)
	u := declaredCall(av3Call{Name: un, Args: ua}, d.declared, d.offered)
	if u.Name == "" || d.slots[u.Name] {
		return
	}
	b, err := marshalNoEscape(u.Args)
	if err != nil {
		b = []byte("{}")
	}
	*out = append(*out, map[string]any{
		"id":        id,
		"type":      "function",
		"name":      u.Name,
		"arguments": string(b),
	})
}

func (d *AgentV3Decoder) finalize() {
	if !d.sawTurnComplet {
		d.pending = append(d.pending, &SOLOEvent{
			Event:        "error",
			ErrorCodeStr: "turn_cut_early",
			ErrorMessage: "Trae's agent task ended before its turn did",
		})
		d.terminalErr = ErrAgentV3Truncated
		return
	}
	d.flushHeld()
	out := make([]map[string]any, 0, len(d.toolOrder))
	bare := make([]map[string]any, 0)
	pushOne := func(slot *av3ToolSlot, args map[string]any, target *[]map[string]any) {
		if d.slots[slot.name] {
			return
		}
		un, ua := unwrapCall(slot.name, args, d.declared)
		u := declaredCall(av3Call{Name: un, Args: ua}, d.declared, d.offered)
		if u.Name == "" || d.slots[u.Name] {
			return
		}
		b, err := marshalNoEscape(u.Args)
		if err != nil {
			b = []byte("{}")
		}
		*target = append(*target, map[string]any{
			"id":        slot.id,
			"type":      "function",
			"name":      u.Name,
			"arguments": string(b),
		})
	}
	for _, key := range d.toolOrder {
		c := d.toolSlots[key]
		args := mergeArgs(c.fragments)
		if !isTraeOwn(c.name) {
			pushOne(c, args, &out)
		} else if clientsOwn(c.name, args, d.offered) {
			pushOne(c, args, &bare)
		}
	}
	cloudTaskLost := false
	if len(out) == 0 && len(d.cloudOrder) > 0 {
		ran := d.sawParent
		if !ran {
			for _, key := range d.cloudOrder {
				c := d.cloudSlots[key]
				args := mergeArgs(c.fragments)
				un, ua := unwrapCall(c.name, args, d.declared)
				u := declaredCall(av3Call{Name: un, Args: ua}, d.declared, d.offered)
				if u.Name != "" && d.declared[u.Name] {
					pushOne(c, args, &out)
				}
			}
		}
		cloudTaskLost = len(out) == 0 && !ran
	}
	if len(out) == 0 && len(bare) > 0 {
		out = append(out, bare...)
	}
	if len(out) == 0 && cloudTaskLost && d.hasText {
		d.pending = append(d.pending, &SOLOEvent{
			Event:        "error",
			ErrorCodeStr: "trae_task_unavailable",
			ErrorMessage: "Trae's agent task called its own Task (sub-agent) tool, and this client has no sub-agent tool to answer it",
		})
		d.terminalErr = ErrEmptyStream
		return
	}
	if len(out) == 0 && !d.hasText {
		code := "answered_nothing"
		msg := "Trae's agent task answered nothing"
		if d.taskCompletion != nil && !*d.taskCompletion {
			code = "turn_unfinished"
			msg = "Trae's agent task ended its turn unfinished, with nothing said"
		}
		d.pending = append(d.pending, &SOLOEvent{
			Event:        "error",
			ErrorCodeStr: code,
			ErrorMessage: msg,
		})
		d.terminalErr = ErrEmptyStream
		return
	}
	usage := turnUsage(d.usageFrames)
	if len(out) > 0 {
		calls := make([]map[string]any, 0, len(out))
		for i, c := range out {
			calls = append(calls, map[string]any{
				"index": i,
				"id":    c["id"],
				"type":  "function",
				"function": map[string]any{
					"name":      c["name"],
					"arguments": c["arguments"],
				},
			})
		}
		raw, err := marshalNoEscape(calls)
		if err != nil {
			d.terminalErr = err
			return
		}
		fr := d.finishReason
		switch fr {
		case "", "stop", "tool_calls":
			fr = "tool_calls"
		case "length":
		default:
			fr = "tool_calls"
		}
		d.pending = append(d.pending, &SOLOEvent{Event: "output", ToolCalls: raw})
		if usage != nil {
			d.pending = append(d.pending, &SOLOEvent{Event: "token_usage", Usage: usage})
		}
		d.pending = append(d.pending, &SOLOEvent{Event: "done", FinishReason: fr})
		d.emittedDone = true
		return
	}
	if !d.hasText {
		d.pending = append(d.pending, &SOLOEvent{
			Event:        "error",
			ErrorCodeStr: "answered_nothing",
			ErrorMessage: "Trae's agent task answered nothing",
		})
		d.terminalErr = ErrEmptyStream
		return
	}
	if usage != nil {
		d.pending = append(d.pending, &SOLOEvent{Event: "token_usage", Usage: usage})
	}
	fr := d.finishReason
	if fr == "" || fr == "tool_calls" {
		fr = "stop"
	}
	d.pending = append(d.pending, &SOLOEvent{Event: "done", FinishReason: fr})
	d.emittedDone = true
}

func isTraeOwn(name string) bool {
	return isDispatchTool(name) && name != "run_mcp"
}
