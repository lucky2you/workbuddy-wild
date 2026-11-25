// Package server 暴露 OpenAI 兼容 HTTP 接口，按模型名前缀路由到不同上游。
package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/rockswang/workbuddy-wild/internal/auth"
	"github.com/rockswang/workbuddy-wild/internal/pool"
	"github.com/rockswang/workbuddy-wild/internal/provider"
)

// Runtime 是一个平台的一组运行时资源：pool + upstream + 静态模型兜底。
type Runtime struct {
	Kind         provider.Kind
	Pool         *pool.Pool
	Upstream     provider.Upstream
	StaticModels []provider.ModelInfo

	mu       sync.RWMutex
	models   []provider.ModelInfo
	fetched  time.Time
	lastFail time.Time
}

// Config handler 依赖。
type Config struct {
	Runtimes map[provider.Kind]*Runtime
	APIKey   string // 空 = 不鉴权

	// 兼容旧调用方：只传 Pool/Upstream 时等价于只启用 workbuddy。
	Pool     *pool.Pool
	Upstream provider.Upstream

	MaxRotate    int
	HardCooldown time.Duration
	SoftCooldown time.Duration
	ErrThreshold int
	ErrCooldown  time.Duration
	RefreshSkew  time.Duration
}

// Handler 主路由。
type Handler struct {
	cfg Config
	mux *http.ServeMux

	apiMu sync.RWMutex // 保护 cfg.APIKey（面板可运行时修改）

	// sessMu 保护 sessBind：会话 → 平台 → 账号 的内存亲和绑定。
	// 同一 AGENT 会话（用请求体 user 字段标识）的所有请求优先复用同一账号，
	// 不同会话尽量分散到不同账号。绑定仅存内存，重启后自动重新建立。
	sessMu   sync.RWMutex
	sessBind map[string]map[provider.Kind]string // [userID][kind] => accountUID
}

// bindAccount 记录 user 在该平台最近成功服务的账号。
func (h *Handler) bindAccount(user string, kind provider.Kind, uid string) {
	if user == "" {
		return
	}
	h.sessMu.Lock()
	defer h.sessMu.Unlock()
	if h.sessBind == nil {
		h.sessBind = map[string]map[provider.Kind]string{}
	}
	byKind := h.sessBind[user]
	if byKind == nil {
		byKind = map[provider.Kind]string{}
		h.sessBind[user] = byKind
	}
	byKind[kind] = uid
}

// boundAccount 返回 user 在当前平台的绑定账号（无则空串）。
func (h *Handler) boundAccount(user string, kind provider.Kind) string {
	if user == "" {
		return ""
	}
	h.sessMu.RLock()
	defer h.sessMu.RUnlock()
	byKind := h.sessBind[user]
	if byKind == nil {
		return ""
	}
	return byKind[kind]
}

// accountBindCount 统计每个账号当前被多少会话绑定（跨 user，按平台）。
// 用于会话首次选号时的"最少使用优先"：让新会话落到当前负载最低的账号。
func (h *Handler) accountBindCount(kind provider.Kind) map[string]int {
	h.sessMu.RLock()
	defer h.sessMu.RUnlock()
	m := map[string]int{}
	for _, byKind := range h.sessBind {
		if uid, ok := byKind[kind]; ok {
			m[uid]++
		}
	}
	return m
}

// accountHealthy 判断账号是否可选（未禁用、未冷却）。
func accountHealthy(p *pool.Pool, uid string) bool {
	if uid == "" {
		return false
	}
	st, ok := p.Status(uid)
	if !ok {
		return false
	}
	return !st.Disabled && !st.Cooling
}

// pickForUser 按会话亲和挑选账号：优先复用该 user 已绑定的健康账号；
// 无绑定时（新会话首次选号）：
//   - 有会话标识 → 最少使用优先，让不同会话分散到不同账号
//   - 无会话标识 → 回退普通选号策略（允许跨会话串用）
func (h *Handler) pickForUser(rt *Runtime, user string, tried map[string]bool) *auth.Auth {
	if u := h.boundAccount(user, rt.Kind); u != "" && !tried[u] && accountHealthy(rt.Pool, u) {
		return rt.Pool.AuthByUID(u)
	}
	if user == "" {
		return rt.Pool.PickExcluding(tried)
	}
	return h.pickLeastSessions(rt, tried)
}

// pickLeastSessions 会话首次选号：从可用（未禁用、未冷却、有积分）且未试过的
// 账号里，选当前被会话绑定数**最少**者。绑定数相同时回退普通选号策略，
// 保证不因 UID 序导致永远选中同一个账号。
func (h *Handler) pickLeastSessions(rt *Runtime, tried map[string]bool) *auth.Auth {
	counts := h.accountBindCount(rt.Kind)
	best := (*auth.Auth)(nil)
	bestCount := int(^uint(0) >> 1)
	anyHealthy := false
	for _, st := range rt.Pool.List() {
		if tried[st.UID] || st.Disabled || st.Cooling || st.Credits <= 0 {
			continue
		}
		anyHealthy = true
		if c := counts[st.UID]; c < bestCount {
			bestCount = c
			best = rt.Pool.AuthByUID(st.UID)
		}
	}
	if !anyHealthy {
		return rt.Pool.PickExcluding(tried)
	}
	// 所有候选都不存在？best 一定非 nil（anyHealthy=true 时至少一个被赋值）。
	if best != nil {
		return best
	}
	return rt.Pool.PickExcluding(tried)
}

func NewHandler(cfg Config) *Handler {
	if cfg.Runtimes == nil && cfg.Pool != nil && cfg.Upstream != nil {
		cfg.Runtimes = map[provider.Kind]*Runtime{
			provider.WorkBuddy: {Kind: provider.WorkBuddy, Pool: cfg.Pool, Upstream: cfg.Upstream, StaticModels: WorkBuddyStaticModels()},
		}
	}
	if cfg.MaxRotate <= 0 {
		cfg.MaxRotate = 3
	}
	if cfg.HardCooldown <= 0 {
		cfg.HardCooldown = 12 * time.Hour
	}
	if cfg.SoftCooldown <= 0 {
		cfg.SoftCooldown = 60 * time.Second
	}
	if cfg.ErrThreshold <= 0 {
		cfg.ErrThreshold = 3
	}
	if cfg.ErrCooldown <= 0 {
		cfg.ErrCooldown = 10 * time.Minute
	}
	if cfg.RefreshSkew <= 0 {
		cfg.RefreshSkew = 10 * time.Minute
	}
	h := &Handler{cfg: cfg, mux: http.NewServeMux()}
	h.mux.HandleFunc("POST /v1/chat/completions", h.withAuth(h.chatCompletions))
	h.mux.HandleFunc("GET /v1/models", h.withAuth(h.models))
	h.mux.HandleFunc("GET /status", h.withAuth(h.status))
	h.mux.HandleFunc("GET /healthz", h.healthz)
	return h
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) { h.mux.ServeHTTP(w, r) }

// Mux 暴露底层路由表，供外部（如管理面板）挂载额外路由。
func (h *Handler) Mux() *http.ServeMux { return h.mux }

func (h *Handler) withAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if key := h.currentAPIKey(); key != "" {
			authz := r.Header.Get("Authorization")
			if !strings.HasPrefix(authz, "Bearer ") || strings.TrimPrefix(authz, "Bearer ") != key {
				writeOpenAIError(w, http.StatusUnauthorized, "invalid_api_key", "missing or invalid API key")
				return
			}
		}
		next(w, r)
	}
}

func (h *Handler) SetAPIKey(key string) { h.apiMu.Lock(); defer h.apiMu.Unlock(); h.cfg.APIKey = key }
func (h *Handler) currentAPIKey() string {
	h.apiMu.RLock()
	defer h.apiMu.RUnlock()
	return h.cfg.APIKey
}
func (h *Handler) healthz(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

func (h *Handler) status(w http.ResponseWriter, r *http.Request) {
	accounts := map[string]any{}
	for _, k := range h.runtimeKinds() {
		rt := h.cfg.Runtimes[k]
		accounts[k.String()] = rt.Pool.List()
	}
	writeJSON(w, http.StatusOK, map[string]any{"accounts": accounts})
}

var workbuddyStaticModels = []provider.ModelInfo{
	{ID: "glm-5.2", ContextWindow: 131072}, {ID: "glm-5.1", ContextWindow: 131072}, {ID: "glm-5v-turbo", ContextWindow: 131072},
	{ID: "kimi-k2.7", ContextWindow: 131072}, {ID: "minimax-m3", ContextWindow: 131072}, {ID: "hy3", ContextWindow: 131072},
	{ID: "hy3-preview", ContextWindow: 131072}, {ID: "hy3-preview-agent", ContextWindow: 131072},
	{ID: "deepseek-v4-pro", ContextWindow: 131072}, {ID: "deepseek-v4-flash", ContextWindow: 131072},
}

var traeworkStaticModels = []provider.ModelInfo{
	{ID: "glm-5.2"}, {ID: "glm-5-turbo"}, {ID: "glm-5"}, {ID: "DeepSeek-V4-Pro"}, {ID: "DeepSeek-V4-Flash"},
	{ID: "kimi-k2.6"}, {ID: "kimi-k2.7-code"}, {ID: "minimax-m3"}, {ID: "qwen3-coder"}, {ID: "Doubao-Seed-2.1-Pro"},
}

// dynamicModelsCache 保留给旧测试/旧单平台语义；实际多平台缓存放在 Runtime 内。
var dynamicModelsCache struct {
	sync.RWMutex
	ids      []provider.ModelInfo
	fetched  time.Time
	lastFail time.Time
}

const (
	dynamicModelsTTL        = time.Hour
	modelsFetchFailCooldown = 5 * time.Minute
)

func (h *Handler) models(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"object": "list", "data": h.modelList()})
}

func (h *Handler) modelList() []map[string]any {
	out := []map[string]any{}
	synthetic := []provider.ModelInfo{
		{ID: "auto-free", Name: "自动选最低费率模型（含免费）", ContextWindow: 0},
		{ID: "auto-nofree", Name: "自动选最低费率收费模型", ContextWindow: 0},
	}
	for _, s := range synthetic {
		entry := map[string]any{"id": s.ID, "object": "model", "created": 1753600000, "owned_by": "synthetic"}
		entry["name"] = s.ID + "（" + s.Name + "）"
		entry["annotation_supported"] = true
		out = append(out, entry)
	}
	for _, k := range h.runtimeKinds() {
		rt := h.cfg.Runtimes[k]
		if rt.Pool == nil || len(rt.Pool.List()) == 0 { // 只暴露已接入账号的平台
			continue
		}
		infos := h.fetchRuntimeModels(rt)
		if len(infos) == 0 {
			infos = rt.StaticModels
		}
		for _, mi := range infos {
			id := k.String() + "/" + mi.ID
			entry := map[string]any{"id": id, "object": "model", "created": 1753600000, "owned_by": k.String()}
			if mi.ContextWindow > 0 {
				entry["context_length"] = mi.ContextWindow
			}
			if mi.MaxTokens > 0 {
				entry["max_output_tokens"] = mi.MaxTokens
			}
			// 上游模型倍率（相对基准的积分消耗系数）。
			// nil = 上游未提供/解析失败（未知）→ 省略字段；
			// 非 nil（含明确的 0 = 免费）→ 输出，绝不把免费误报成未知。
			if mi.CreditMultiplier != nil {
				entry["credit_multiplier"] = *mi.CreditMultiplier
			}
			// 说明该 id 支持在名称后追加人类可读备注（如「（倍率0.11x）」），
			// 备注会在发给上游前自动剥离。客户端可选择展示给用户。
			entry["name"] = id
			entry["annotation_supported"] = true
			out = append(out, entry)
		}
	}
	return out
}

func (h *Handler) fetchRuntimeModels(rt *Runtime) []provider.ModelInfo {
	if rt.Kind == provider.WorkBuddy { // 兼容旧单平台缓存观察点
		dynamicModelsCache.RLock()
		if len(dynamicModelsCache.ids) > 0 && time.Since(dynamicModelsCache.fetched) < dynamicModelsTTL {
			out := dynamicModelsCache.ids
			dynamicModelsCache.RUnlock()
			return out
		}
		if !dynamicModelsCache.lastFail.IsZero() && time.Since(dynamicModelsCache.lastFail) < modelsFetchFailCooldown {
			dynamicModelsCache.RUnlock()
			return nil
		}
		dynamicModelsCache.RUnlock()
	}
	rt.mu.RLock()
	if len(rt.models) > 0 && time.Since(rt.fetched) < dynamicModelsTTL {
		out := rt.models
		rt.mu.RUnlock()
		return out
	}
	if rt.Kind != provider.WorkBuddy && !rt.lastFail.IsZero() && time.Since(rt.lastFail) < modelsFetchFailCooldown {
		rt.mu.RUnlock()
		return nil
	}
	rt.mu.RUnlock()
	acct := rt.Pool.Pick()
	if acct == nil {
		return nil
	}
	infos, err := rt.Upstream.FetchModels(acct)
	if err != nil || len(infos) == 0 {
		now := time.Now()
		rt.mu.Lock()
		rt.lastFail = now
		rt.mu.Unlock()
		if rt.Kind == provider.WorkBuddy {
			dynamicModelsCache.Lock()
			dynamicModelsCache.lastFail = now
			dynamicModelsCache.Unlock()
		}
		return nil
	}
	now := time.Now()
	rt.mu.Lock()
	rt.models = infos
	rt.fetched = now
	rt.lastFail = time.Time{}
	rt.mu.Unlock()
	if rt.Kind == provider.WorkBuddy { // 兼容旧测试观察点
		dynamicModelsCache.Lock()
		dynamicModelsCache.ids = infos
		dynamicModelsCache.fetched = now
		dynamicModelsCache.lastFail = time.Time{}
		dynamicModelsCache.Unlock()
	}
	return infos
}

// bodyUser 缺省回退到请求头 X-Session-Id；都没有返回空串（= 不绑定，普通选号）。
// 这是会话亲和的兜底机制：AGENT 客户端若不传 OpenAI 标准 user 字段，
// 仍可借 header 标识会话，从而复用同一账号。
func sessionIDFrom(r *http.Request, bodyUser string) string {
	if bodyUser != "" {
		return bodyUser
	}
	return strings.TrimSpace(r.Header.Get("X-Session-Id"))
}

func (h *Handler) chatCompletions(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 8<<20))
	if err != nil {
		writeOpenAIError(w, http.StatusBadRequest, "invalid_request", "read body: "+err.Error())
		return
	}
	var peek struct {
		Model  string `json:"model"`
		Stream bool   `json:"stream"`
		User   string `json:"user"`
	}
	_ = json.Unmarshal(body, &peek)
	// 会话标识：body user 优先，兜底 X-Session-Id 头；都无则不绑定。
	sessionID := sessionIDFrom(r, peek.User)
	// 【诊断】请求进入：记录模型、body 里的 user、header 会话ID、解析出的会话标识
	//（均为非敏感的会话标识与模型名，绝不包含 token）。
	if peek.User != "" || r.Header.Get("X-Session-Id") != "" {
		log.Printf("chat session model=%q body_user=%q header_session=%q resolved=%q", peek.Model, peek.User, r.Header.Get("X-Session-Id"), sessionID)
	} else {
		log.Printf("chat session model=%q no-session-id (fallback to account selection)", peek.Model)
	}
	// 构造尝试序列：
	//   - 普通模型（含平台前缀）：单一 (平台, 模型) 尝试；
	//   - auto-free / auto-nofree：按费率排序的全部候选，逐个平台尝试，
	//     某平台账号全部不可用时自动切到下一个平台的候选（跨平台故障转移）。
	isSynthetic := peek.Model == "auto-free" || peek.Model == "auto-nofree"
	type chatAttempt struct {
		rt    *Runtime
		model string
	}
	var attempts []chatAttempt
	if isSynthetic {
		cands := h.resolveAutoCandidates(peek.Model)
		if len(cands) == 0 {
			writeOpenAIError(w, http.StatusBadRequest, "invalid_model",
				fmt.Sprintf("auto model %q: no candidate model available", peek.Model))
			return
		}
		for _, c := range cands {
			attempts = append(attempts, chatAttempt{rt: c.rt, model: c.name})
		}
	} else {
		rt, model, err := h.runtimeForModel(peek.Model)
		if err != nil {
			writeOpenAIError(w, http.StatusBadRequest, "invalid_model", err.Error())
			return
		}
		attempts = append(attempts, chatAttempt{rt: rt, model: model})
	}
	origBody := body

	var lastErr error
attemptsLoop:
	for ai, att := range attempts {
		rt := att.rt
		// 每个候选平台都要把 model 改成该平台的具体模型名（从原始 body 重写）。
		body, err = rewriteModel(origBody, att.model)
		if err != nil {
			writeOpenAIError(w, http.StatusBadRequest, "invalid_request", err.Error())
			return
		}
		if len(attempts) > 1 {
			log.Printf("chat attempt %d/%d model=%q platform=%s upstream_model=%q",
				ai+1, len(attempts), peek.Model, rt.Kind, att.model)
		}
		tried := map[string]bool{} // 请求级轮换：每个平台独立记账
		for i := 0; i < h.cfg.MaxRotate; i++ {
			// 会话亲和：优先复用该会话已绑定的健康账号（同一会话尽量走同一账号）；
			// 绑定账号冷却/失败则回退普通选号（允许跨会话串用）。
			acct := h.pickForUser(rt, sessionID, tried)
			if acct == nil {
				break // 该平台无健康账号 → 交给外层切下一个候选平台
			}
			// 【诊断】选号结果：记录会话标识、平台、账号 UID（仅 UID/nickname，无 token），
			// 以及该请求是否命中会话绑定（bound）。用于排查"多发会话为何共用一个账号"。
			log.Printf("chat pick session=%q platform=%s uid=%s bound=%t try=%d", sessionID, rt.Kind, acct.UID, h.boundAccount(sessionID, rt.Kind) == acct.UID, i)
			tried[acct.UID] = true
			// 标记"正在调用"：记录本次调用账号与时间戳，供面板高亮显示。
			rt.Pool.NotifyUsed(acct.UID)
			if acct.NeedsRefresh(h.cfg.RefreshSkew) {
				log.Printf("refresh start platform=%s uid=%s reason=request", rt.Kind, acct.UID)
				if err := rt.Upstream.RefreshToken(acct); err != nil {
					log.Printf("refresh failed platform=%s uid=%s err=%v", rt.Kind, acct.UID, err)
					lastErr = err
					var ue *provider.Error
					if errors.As(err, &ue) && ue.Kind == provider.ErrSessionDead {
						rt.Pool.Disable(acct.UID, "refresh session dead")
					} else {
						rt.Pool.Cooldown(acct.UID, pool.CoolErr, h.cfg.ErrCooldown, "refresh: "+err.Error())
					}
					continue
				}
				if err := acct.SaveAtomic(); err != nil {
					log.Printf("refresh save failed platform=%s uid=%s err=%v", rt.Kind, acct.UID, err)
				}
				log.Printf("refresh success platform=%s uid=%s expires_at=%d", rt.Kind, acct.UID, acct.ExpiresAt)
			}
			rc, status, respBody, terr := rt.Upstream.ChatStream(acct, body)
			if terr != nil {
				lastErr = terr
				rt.Pool.NoteError(acct.UID, h.cfg.ErrThreshold, h.cfg.ErrCooldown)
				continue
			}
			if status >= 400 {
				kind := rt.Upstream.Classify(status, string(respBody))
				switch kind {
				case provider.ErrHardCredit:
					rt.Pool.Cooldown(acct.UID, pool.CoolHard, h.cfg.HardCooldown, "余额/权益不足")
				case provider.ErrSoftRate:
					rt.Pool.Cooldown(acct.UID, pool.CoolSoft, h.cfg.SoftCooldown, "429 rate limit")
				case provider.ErrSessionDead:
					rt.Pool.Disable(acct.UID, "session dead")
				case provider.ErrNotFound:
					rt.Pool.Cooldown(acct.UID, pool.CoolSoft, h.cfg.SoftCooldown, "upstream 404")
				case provider.ErrBadModel:
					// 模型 ID 不存在 —— 这是**请求方参数错误**，换任何账号结果都一样。
					// 因此：不计 errCount、不冷却账号。
					// ★ 但如果是 auto-* 合成模型（模型由服务端从动态清单挑选），
					// 过期/失效的候选不应终止整个请求，继续尝试下一个候选平台；
					// 仅当客户端显式指定了模型名时才立即 400 退出。
					lastErr = &provider.Error{Kind: kind, Status: status, Msg: string(respBody)}
					if isSynthetic {
						log.Printf("chat bad-model on synthetic candidate platform=%s model=%q, failover to next candidate",
							rt.Kind, att.model)
						break // 退出本平台账号轮换，进入下一个候选平台
					}
					break attemptsLoop
				default:
					rt.Pool.NoteError(acct.UID, h.cfg.ErrThreshold, h.cfg.ErrCooldown)
				}
				lastErr = &provider.Error{Kind: kind, Status: status, Msg: string(respBody)}
				continue
			}
			defer rc.Close()
			rt.Pool.NoteSuccess(acct.UID)
			// 会话亲和：只有账号成功服务才固化绑定，保证绑定始终是健康账号。
			h.bindAccount(sessionID, rt.Kind, acct.UID)
			if peek.Stream {
				// 流式路径：上游可能在流**中途**才发错误（超出嗅探预读窗口的
				// 场景）。StreamErrors 让实现方把这类错误回调出来，
				// 以便按类别冷却账号 —— 否则错误只以 SSE 事件形式下发给
				// 客户端，账号状态却仍被记为"成功"。
				if se, ok := rt.Upstream.(provider.StreamErrorReporter); ok {
					_ = se.StreamWithError(w, rc, func(kind provider.ErrKind, msg string) {
						switch kind {
						case provider.ErrHardCredit:
							rt.Pool.Cooldown(acct.UID, pool.CoolHard, h.cfg.HardCooldown, "流内错误: "+msg)
						case provider.ErrSoftRate, provider.ErrNotFound:
							rt.Pool.Cooldown(acct.UID, pool.CoolSoft, h.cfg.SoftCooldown, "流内错误: "+msg)
						case provider.ErrSessionDead:
							rt.Pool.Disable(acct.UID, "流内 session dead")
						case provider.ErrBadModel:
							// 请求方错误：与账号无关，不冷却、不记错
							log.Printf("stream in-band bad-model uid=%s: %s", acct.UID, msg)
						default:
							rt.Pool.NoteError(acct.UID, h.cfg.ErrThreshold, h.cfg.ErrCooldown)
						}
					})
					return
				}
				_ = rt.Upstream.Stream(w, rc)
				return
			}
			resp, err := rt.Upstream.Aggregate(rc)
			if err != nil {
				writeOpenAIError(w, http.StatusBadGateway, "upstream_parse", err.Error())
				return
			}
			writeJSON(w, http.StatusOK, resp)
			return
		}
	}
	msg := "all accounts unavailable (cooling/disabled)"
	if lastErr != nil {
		msg += ": " + lastErr.Error()
	}
	// 请求方参数错误（模型 ID 不存在 / 参数非法）：以 400 明确返回并指路，
	// 不要伪装成"账号不可用"（会让人误以为是账号问题，且会冤枉冷却整个账号池）。
	if lastErr != nil {
		var ue *provider.Error
		if errors.As(lastErr, &ue) && ue.Kind == provider.ErrBadModel {
			writeOpenAIError(w, http.StatusBadRequest, "model_not_available", fmt.Sprintf(
				"model %q is not available upstream (http %d). 上游按「模型 ID」精确匹配且区分大小写，"+
					"请填 /v1/models 返回的 id（而不是客户端展示的名字）；若确认 id 正确，则说明该请求参数不被上游接受。"+
					"上游原始响应: %s",
				peek.Model, ue.Status, ue.Msg))
			return
		}
	}
	writeOpenAIError(w, http.StatusServiceUnavailable, "no_healthy_account", msg)
}

// modelAnnotations 是允许出现在模型名之后的**备注包裹符**（成对使用）。
//
// 用途：让用户能在客户端里给模型写人类可读的备注，便于区分同名模型，例如
//
//	workbuddy/deepseek-v4-flash（倍率0.11x）
//	workbuddy/deepseek-v4-flash (rate 0.11x)
//	traework/glm-5.2【便宜】
//
// 备注内容随意填，程序在**调用上游前**会把它剥掉，
// 因此不影响任何实际请求；模型列表里展示的是带备注的名字 +
// 标准 id 字段（客户端可自行选择显示哪个）。
var modelAnnotations = [][2]string{
	{"（", "）"}, // 全角圆括号（中文输入法默认）
	{"(", ")"}, // 半角圆括号
	{"【", "】"}, // 全角方括号
	{"[", "]"}, // 半角方括号
	{"「", "」"}, // 全角引号
}

// stripModelAnnotation 去掉模型名末尾的备注部分。
//
// 规则：从**第一个**出现的注释起始符切起，只保留它之前的部分。
// 这样「（倍率0.11x）」「(x)」「【便宜】(备用)」都能一次剥净。
//
// 若剥离后为空（例如用户只写了「（备注）」而没写模型名），
// 则原样返回，交由上层报「模型名不合法」，避免静默变成空串。
func stripModelAnnotation(model string) string {
	s := strings.TrimSpace(model)
	cut := -1
	for _, pair := range modelAnnotations {
		if i := strings.Index(s, pair[0]); i >= 0 {
			if cut < 0 || i < cut {
				cut = i
			}
		}
	}
	if cut <= 0 {
		// cut < 0：没有备注；cut == 0：整串都是备注，保留原样让上层报错
		return s
	}
	return strings.TrimSpace(s[:cut])
}

// autoCandidate 是合成模型解析出的一个候选（平台 + 具体模型），按费率排序。
type autoCandidate struct {
	rt   *Runtime
	name string
	mult *float64
}

// multRank 排序键：明确费率（rank 0）优先于未知倍率 nil（rank 1）。
func multRank(m *float64) int {
	if m == nil {
		return 1
	}
	return 0
}

// resolveAutoCandidates 处理合成模型 auto-free / auto-nofree：跨所有已接入平台
// 选出按费率从低到高排序的候选模型列表，供 chat 链路逐个尝试——
// 某平台的账号全部不可用（冷却/禁用/余额耗尽）时自动切到下一个平台的候选。
//
// 选路规则（与用户对齐）：
//   - auto-free   = 全平台【费率最低优先】，收费/免费（0 倍率）都算
//   - auto-nofree = 全平台【忽略免费模型】，只在收费（>0 倍率）里选费率最低
//   - 未知倍率（nil）排最后：仅当没有明确费率模型可选时才被选中
//   - 同费率 = 先到先得（不保证）
//
// 返回空列表表示不是合成模型或没有任何候选。
func (h *Handler) resolveAutoCandidates(model string) []autoCandidate {
	var includeFree bool
	switch model {
	case "auto-free":
		includeFree = true
	case "auto-nofree":
		includeFree = false
	default:
		return nil
	}
	var cands []autoCandidate
	for _, k := range h.runtimeKinds() {
		rt := h.cfg.Runtimes[k]
		if rt == nil || rt.Pool == nil || rt.Upstream == nil {
			continue
		}
		infos := h.fetchRuntimeModels(rt)
		if len(infos) == 0 {
			infos = rt.StaticModels
		}
		for _, mi := range infos {
			if !includeFree && mi.CreditMultiplier != nil && *mi.CreditMultiplier == 0 {
				continue // auto-nofree 跳过免费
			}
			cands = append(cands, autoCandidate{rt: rt, name: mi.ID, mult: mi.CreditMultiplier})
		}
	}
	sort.SliceStable(cands, func(i, j int) bool {
		ci, cj := cands[i], cands[j]
		ri, rj := multRank(ci.mult), multRank(cj.mult)
		if ri != rj {
			return ri < rj
		}
		if ci.mult != nil && cj.mult != nil && *ci.mult != *cj.mult {
			return *ci.mult < *cj.mult
		}
		return false // 同费率保持先到先得
	})
	return cands
}

// resolveAutoModel 返回费率最低的单个候选（兼容旧调用方/测试语义）。
func (h *Handler) resolveAutoModel(model string) (*Runtime, string, error) {
	cands := h.resolveAutoCandidates(model)
	if len(cands) == 0 {
		return nil, "", fmt.Errorf("auto model %q: no candidate model available", model)
	}
	return cands[0].rt, cands[0].name, nil
}

func (h *Handler) runtimeForModel(model string) (*Runtime, string, error) {
	raw := strings.TrimSpace(model)
	// 合成模型 auto-free / auto-nofree：无平台前缀，先跨平台解析出具体模型。
	if raw == "auto-free" || raw == "auto-nofree" {
		return h.resolveAutoModel(raw)
	}
	parts := strings.SplitN(raw, "/", 2)
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return nil, "", fmt.Errorf("model must use explicit prefix: workbuddy/<model> or traework/<model>")
	}
	kind := provider.Kind(parts[0])
	rt := h.cfg.Runtimes[kind]
	if rt == nil || rt.Pool == nil || rt.Upstream == nil {
		return nil, "", fmt.Errorf("provider %q is not configured", kind)
	}
	if len(rt.Pool.List()) == 0 {
		return nil, "", fmt.Errorf("provider %q has no account", kind)
	}
	// 剥掉人类可读的备注（如「（倍率0.11x）」）——备注仅供辨认，不发给上游。
	// 例如 workbuddy/deepseek-v4-flash（倍率0.11x） → deepseek-v4-flash
	name := stripModelAnnotation(parts[1])
	if name == "" {
		return nil, "", fmt.Errorf("model name is empty after removing annotation: %q", raw)
	}
	return rt, name, nil
}

func rewriteModel(body []byte, model string) ([]byte, error) {
	var obj map[string]any
	if err := json.Unmarshal(body, &obj); err != nil {
		return nil, err
	}
	obj["model"] = model
	return json.Marshal(obj)
}

func (h *Handler) runtimeKinds() []provider.Kind {
	ks := make([]provider.Kind, 0, len(h.cfg.Runtimes))
	for k := range h.cfg.Runtimes {
		ks = append(ks, k)
	}
	sort.Slice(ks, func(i, j int) bool { return ks[i] < ks[j] })
	return ks
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	raw, _ := json.Marshal(v)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(raw)
}

func writeOpenAIError(w http.ResponseWriter, status int, code, msg string) {
	writeJSON(w, status, map[string]any{"error": map[string]any{"message": msg, "type": "api_error", "code": code}})
}

func WorkBuddyStaticModels() []provider.ModelInfo {
	return append([]provider.ModelInfo{}, workbuddyStaticModels...)
}
func TraeWorkStaticModels() []provider.ModelInfo {
	return append([]provider.ModelInfo{}, traeworkStaticModels...)
}
