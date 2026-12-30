package traework

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"strings"
)

// agentV3Stream 包装 ChatStream 返回的原始响应流，并携带构造请求时得到的
// 工具/请求元数据。Read 原样输出上游字节（不破坏旧测试的 io.ReadAll），
// 只有 Aggregate/Stream 在识别出 v3 格式后才用元数据构造 AgentV3Decoder。
type agentV3Stream struct {
	io.Reader
	closer io.Closer
	req    *AgentV3Request
}

func (s *agentV3Stream) Close() error {
	if s.closer != nil {
		return s.closer.Close()
	}
	return nil
}

func v3RequestOf(r io.Reader) *AgentV3Request {
	if s, ok := r.(*agentV3Stream); ok {
		return s.req
	}
	return nil
}

type soloEventSource struct {
	next   func() (*SOLOEvent, error)
	closer func() error
	isV3   bool
}

func (s *soloEventSource) Next() (*SOLOEvent, error) { return s.next() }
func (s *soloEventSource) Close() error {
	if s.closer != nil {
		return s.closer()
	}
	return nil
}

var v3OnlyMarkers = []string{
	"event:agent_identity",
	"event:task_created",
	"event:model_config",
	"event:agent_status",
	"event:thought",
	"event:message",
	"event:turn_completion",
	"event:tool_call",
	"event:history",
	"event:context_usage",
	"event:required_context",
	"event:chat_done",
	`"parent_agent_run_id"`,
	`"agent_run_id"`,
	`"history_data"`,
	`"task_completion"`,
	`"toolcall_id"`,
	`"model_config"`,
}

func classifyV3Prefix(buf []byte) (isV3, decided bool) {
	low := strings.ToLower(string(buf))
	trimmed := strings.TrimSpace(low)
	if trimmed == "" {
		return false, false
	}
	if strings.HasPrefix(trimmed, "{") {
		return true, true
	}
	for _, m := range v3OnlyMarkers {
		if strings.Contains(low, m) {
			return true, true
		}
	}
	if strings.Contains(low, `"chat.completion.chunk"`) || strings.Contains(low, `"choices"`) {
		return false, true
	}
	// 旧 SOLO 流以 metadata/timing_cost/output/extra_info/token_usage/done/error 组成。
	// v3 独有的前置/事件都已在上面的 marker 中；出现旧式 data 行且已有完整事件时判旧。
	if strings.Contains(low, "event:metadata") || strings.Contains(low, "event:timing_cost") ||
		strings.Contains(low, "event:extra_info") {
		return false, true
	}
	return false, false
}

// detectV3Reader 预读少量字节判断响应是 agent-v3 还是旧 SOLO/OpenAI SSE。
// 返回的 Reader 一字节不丢（已读内容回放 + 剩余流）。
func detectV3Reader(r io.Reader) (io.Reader, bool, error) {
	br := bufio.NewReaderSize(r, 64*1024)
	var buf []byte
	tmp := make([]byte, 4096)
	for len(buf) < 32*1024 {
		n, err := br.Read(tmp)
		if n > 0 {
			buf = append(buf, tmp[:n]...)
			if v3, decided := classifyV3Prefix(buf); decided {
				return io.MultiReader(bytes.NewReader(buf), br), v3, nil
			}
		}
		if err != nil {
			if err == io.EOF {
				v3, _ := classifyV3Prefix(buf)
				return io.MultiReader(bytes.NewReader(buf), br), v3, nil
			}
			return nil, false, err
		}
	}
	v3, _ := classifyV3Prefix(buf)
	return io.MultiReader(bytes.NewReader(buf), br), v3, nil
}

func openSOLOEventSource(r io.Reader) (*soloEventSource, error) {
	var (
		origCloser io.Closer
		req        = v3RequestOf(r)
	)
	if c, ok := r.(io.Closer); ok {
		origCloser = c
	}
	rr, isV3, err := detectV3Reader(r)
	if err != nil {
		return nil, err
	}
	if isV3 {
		dec := newAgentV3Decoder(rr, req)
		if origCloser != nil {
			dec.closer = origCloser
		}
		return &soloEventSource{next: dec.Next, closer: dec.Close, isV3: true}, nil
	}
	src := oldSOLOEventSource(rr)
	if origCloser != nil {
		src.closer = origCloser.Close
	}
	return src, nil
}

func oldSOLOEventSource(r io.Reader) *soloEventSource {
	br := bufio.NewReaderSize(r, 64*1024)
	st := &sseState{}
	var closer func() error
	if c, ok := r.(io.Closer); ok {
		closer = c.Close
	}
	return &soloEventSource{
		closer: closer,
		next: func() (*SOLOEvent, error) {
			for {
				line, err := br.ReadString('\n')
				if err != nil && err != io.EOF {
					return nil, err
				}
				if ev := scanLine(st, strings.TrimRight(line, "\r\n")); ev != nil {
					return ev, nil
				}
				if err == io.EOF {
					return nil, io.EOF
				}
			}
		},
	}
}

func isAgentV3TerminalErr(err error) bool {
	return errors.Is(err, ErrAgentV3Truncated) || errors.Is(err, ErrEmptyStream)
}
