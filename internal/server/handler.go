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

	// unavail 记录上游明确回「该模型在当前模式下不可用」的模型 ID → 记录时间。
	// 由 chat 请求的 4023 / "unavailable for current mode" 回包填充，
	// 用于把这些模型从 /v1/models 和 auto-* 候选清单里摘掉：这类错误与账号无关，
	// 换号重试永远失败，不摘除的话每次请求都会先把它们白试一遍。
	unavail map[string]time.Time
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
	// RateCooldown 是「上游限流」（TraeWork 4011 / WorkBuddy 429）的账号冷却时长
	// （0 = 30s）。**固定时长、不做指数退避**：4011 有两种形态，其中网关级瞬时
	// 限流会让所有账号几秒内一起 4011，1~3 分钟自行恢复；若按次数退避到 5~30 分钟，
	// 上游早已恢复而我们这边还在冷却，客户端看到的就是「一直限流」。
	// 短冷却 + 请求侧短暂等待重试，能在网关恢复后立刻把账号接回来。
	RateCooldown time.Duration
	// NoHealthyWait 是「整池都在冷却」时单条请求最多愿意等待恢复的时长（0 = 25s）。
	// 在这段时间内请求会等到最早一个账号解冻后立刻重试，而不是直接失败/换平台。
	NoHealthyWait time.Duration
	ErrThreshold  int
	ErrCooldown   time.Duration
	RefreshSkew   time.Duration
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

// unbindAccount 清除会话在当前平台上对指定账号的绑定（仅当当前绑定正是该账号时）。
// 用于请求失败后撤销选号阶段的占位绑定：绑定只应在账号成功服务后保留。
func (h *Handler) unbindAccount(user string, kind provider.Kind, uid string) {
	if user == "" {
		return
	}
	h.sessMu.Lock()
	defer h.sessMu.Unlock()
	byKind := h.sessBind[user]
	if byKind != nil && byKind[kind] == uid {
		delete(byKind, kind)
	}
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

// SessionsFor 返回当前在该平台绑定到指定账号的会话标识列表（排序稳定）。
// 供面板展示「当前账号被谁调用/绑定」。
func (h *Handler) SessionsFor(kind provider.Kind, uid string) []string {
	if h == nil || uid == "" {
		return nil
	}
	h.sessMu.RLock()
	defer h.sessMu.RUnlock()
	var out []string
	for user, byKind := range h.sessBind {
		if byKind[kind] == uid {
			out = append(out, user)
		}
	}
	sort.Strings(out)
	return out
}

// accountHealthy 判断账号是否可选（未禁用、未冷却，且指定模型在该账号上未冷却）。
func accountHealthy(p *pool.Pool, uid, model string) bool {
	if uid == "" {
		return false
	}
	st, ok := p.Status(uid)
	if !ok {
		return false
	}
	if st.Disabled || st.Paused || st.Cooling {
		return false
	}
	return !p.ModelCooling(uid, model)
}

// applySoftRate 处理 soft_rate 类错误（上游限流 / 访问拒绝 / 额度类 429）。
//
// ★ 结论（TraeWork agent-v3 实测，2026-12-30）：4011 是**账号级**限流，
// 不是「账号 + 模型」级。同一个被限流的账号，换任何一个模型都照样被拒
// （glm-5.2 / kimi-k3 实测一致："requests have exceeded the rate limit"），
// 而同一时刻另一个账号跑同一模型一切正常；静默 2 分钟后仍不解封。
// 因此必须冷却**整个账号**，否则一次 auto 扫号会按「每个候选模型 × 每个账号」
// 的粒度重复撞同一个限流（实测 21 个 traework 候选 × 4 账号，5 分钟内 340+ 次
// 403，越扫越死，客户端看起来就是「一直不可用」）。
//
// 冷却用**固定短时长**（RateCooldown，默认 30s），不做指数退避：
// 4011 除了「账号自身额度/频率上限」外，还存在网关级瞬时形态 —— 几秒内所有账号
// 同时 4011、1~3 分钟后自行恢复。指数退避会把一次网关抖动放大成整个池子 5~30 分钟
// 不可用（上游早恢复了、我们还在冷却），客户端看到的就是「一直限流」。
// 所以这里统一短冷 + 请求侧短暂等待重试（见 chatCompletions 的 no-healthy 等待）。
// 被限流过的账号会记 rateHits/lastRateAt，冷却到期后仍排在干净账号之后（见
// pool.healthyLocked），避免反复先撞限流；10 分钟无新限流即视为恢复。
func (h *Handler) applySoftRate(rt *Runtime, uid, model, msg string) {
	reason := "429 rate limit"
	d := h.cfg.RateCooldown
	switch {
	case accessRejectedMsg(msg):
		reason = "上游限流(4011)"
	case quotaExhaustedMsg(msg):
		// 「额度已用尽」（WorkBuddy 429 + code 14018）不是瞬时限流，而是账号额度耗尽，
		// 短时间内重试必然还是 429。用较长的 ErrCooldown（默认 10m），否则每 30s 就会
		// 把该平台所有账号重新打一遍（实测一次 40 请求的压测里白打了上百次 429）。
		reason = "额度已用尽"
		d = h.cfg.ErrCooldown
	}
	d = rt.Pool.CooldownRate(uid, d, reason)
	log.Printf("chat account cooldown platform=%s uid=%s model=%q reason=%s duration=%s (rate limit, whole account)",
		rt.Kind, uid, model, reason, d)
}

// quotaExhaustedMsg 判断是否为「额度已用尽」类错误（账号额度耗尽，非瞬时限流）。
//
//	WorkBuddy: HTTP 429 {"error":{"data":{"code":14018,"msg":"额度已用尽，请访问以下链接，购买加量包…"}}}
func quotaExhaustedMsg(msg string) bool {
	return strings.Contains(msg, "14018") ||
		strings.Contains(msg, "额度已用尽") ||
		strings.Contains(msg, "额度用尽")
}

// accessRejectedMsg 判断 soft_rate 类错误是否属于 TraeWork 的限流拒绝（4011）。
//
// 实测原文（agent-v3）：
//
//	HTTP 403 {"code":4011,"message":"access_rejected [U002]"}                            // 未开流
//	solo error code=4011 msg=We're sorry, your requests have exceeded the rate limit.     // 流内
//
// 两者是同一个限流，作用于**整个账号**（判定依据见 applySoftRate）。
// 本函数只负责识别形态，用于把冷却原因写成「上游限流(4011)」。
//
// 两种形态都要认：HTTP 响应的 JSON `"code":4011`，以及流内
// SOLOStreamError.Error() 的 `code=4011`（后者出现在 Aggregate / 流中途）。
func accessRejectedMsg(msg string) bool {
	lower := strings.ToLower(msg)
	return strings.Contains(lower, "access_rejected") ||
		strings.Contains(msg, `"code":4011`) ||
		strings.Contains(msg, "code=4011")
}

// isModelUnavailableMsg 判断上游错误文案是否表示「该模型在当前模式下不可用」。
//
// ★ 实测（TraeWork agent-v3，2026-12-29）：HTTP 200 + SSE event:error
//
//	{"code":4023,"message":"model summary is unavailable for current mode"}
//
// 「summary」这类伪模型出现在 /v1/models 里，但永远调不通。它属于请求方错误
// （ErrBadModel，不冷却账号），换号重试也无用 —— 唯一正确的处理是把模型从
// 候选清单里摘掉，否则每次请求都要先白试一遍（每次 1 个候选 × 最多 N 个账号）。
// 同样要同时认 JSON `"code":4023` 与流内 `code=4023` 两种形态。
func isModelUnavailableMsg(msg string) bool {
	lower := strings.ToLower(msg)
	return strings.Contains(msg, `"code":4023`) ||
		strings.Contains(msg, "code=4023") ||
		strings.Contains(lower, "unavailable for current mode")
}

// unavailModelTTL 是「模型在当前模式不可用」记录的保留时长。
// 上游模型清单缓存 TTL 是 1h，这里留更长一些，避免模型清单一刷新就又白试。
const unavailModelTTL = 6 * time.Hour

// markModelUnavailable 记录某模型在上游不可用。
func (h *Handler) markModelUnavailable(rt *Runtime, model string) {
	model = strings.TrimSpace(model)
	if rt == nil || model == "" {
		return
	}
	rt.mu.Lock()
	if rt.unavail == nil {
		rt.unavail = map[string]time.Time{}
	}
	_, seen := rt.unavail[model]
	rt.unavail[model] = time.Now()
	rt.mu.Unlock()
	if !seen {
		log.Printf("chat model unavailable platform=%s model=%q (drop from model list & auto candidates)",
			rt.Kind, model)
	}
}

// filterUnavailable 从模型清单里摘掉被标记为「当前模式不可用」的模型。
func (h *Handler) filterUnavailable(rt *Runtime, infos []provider.ModelInfo) []provider.ModelInfo {
	if rt == nil {
		return infos
	}
	rt.mu.RLock()
	defer rt.mu.RUnlock()
	if len(rt.unavail) == 0 {
		return infos
	}
	now := time.Now()
	out := make([]provider.ModelInfo, 0, len(infos))
	for _, mi := range infos {
		if at, ok := rt.unavail[mi.ID]; ok && now.Sub(at) < unavailModelTTL {
			continue
		}
		out = append(out, mi)
	}
	return out
}

// logNoHealthy 打印「该平台当前没有可用账号」的账号摘要（每条请求每平台一次）。
// 有了它，界面/日志上「被限流冷却」可以直接对应到具体账号与解除时间，
// 不用再靠猜（旧日志只显示一个个候选被跳过，看不出原因）。
func (h *Handler) logNoHealthy(rt *Runtime, model string) {
	parts := make([]string, 0, 8)
	for _, st := range rt.Pool.List() {
		switch {
		case st.Disabled:
			parts = append(parts, st.UID+"=disabled")
		case st.Paused:
			parts = append(parts, st.UID+"=paused")
		case st.Cooling:
			parts = append(parts, fmt.Sprintf("%s=cooling[%s] until %s",
				st.UID, st.Reason, st.Until.Format("15:04:05")))
		default:
			parts = append(parts, st.UID+"=ok")
		}
	}
	log.Printf("chat no healthy account platform=%s model=%q accounts=[%s]",
		rt.Kind, model, strings.Join(parts, " "))
}

// anyRuntimeHealthyExcept 报告「除 exclude 外是否还有任一平台当前有可用账号」
// （只看账号是否未禁用/未冷却/有积分，不看具体模型）。
//
// 用途：整池冷却时是否值得「等待恢复」。只有**所有平台**都没号可服务时才值得等；
// 否则别的平台能立刻服务，等待只会白白增加延迟（实测：WorkBuddy 四个账号额度
// 用尽冷却 5 分钟时，每条 auto 请求都在 workbuddy 平台白等 30s 才轮到 traework）。
func (h *Handler) anyRuntimeHealthyExcept(exclude provider.Kind) bool {
	for kind, rt := range h.cfg.Runtimes {
		if kind == exclude || rt == nil || rt.Pool == nil {
			continue
		}
		for _, st := range rt.Pool.List() {
			if !st.Disabled && !st.Paused && !st.Cooling && st.Credits > 0 {
				return true
			}
		}
	}
	return false
}

// pickForUser 按会话亲和挑选账号：优先复用该 user 已绑定的健康账号；
// 无绑定时（新会话首次选号）：
//   - 有会话标识 → 最少使用优先，让不同会话分散到不同账号
//   - 无会话标识 → 回退普通选号策略（允许跨会话串用）
//
// model 用于过滤该模型在账号上的独立冷却（同账号其它模型不受影响）。
func (h *Handler) pickForUser(rt *Runtime, user, model string, tried map[string]bool) *auth.Auth {
	if u := h.boundAccount(user, rt.Kind); u != "" && !tried[u] && accountHealthy(rt.Pool, u, model) {
		// 即使绑定账号冷却已到期，只要它最近刚被限流过，也不继续复用它：
		// 否则绑定会绕过 pool 的「干净账号优先 / 长期限流压制」，让同一会话
		// 每次解冻都继续撞 4011。
		if st, ok := rt.Pool.Status(u); ok && !st.RecentlyLimited(time.Now()) {
			return rt.Pool.AuthByUID(u)
		}
	}
	if user == "" {
		return rt.Pool.PickExcludingModel(tried, model)
	}
	return h.pickLeastSessions(rt, user, model, tried)
}

// pickLeastSessions 会话首次选号：从可用（未禁用、未冷却、指定模型未冷却、
// 有积分）且未试过的账号里挑选，并在同一把锁内把会话占位绑定到选中的账号。
//
// 规则：
//   - 优先只用最近没被上游限流过的账号；全部最近被限流时，按 last_rate_at 更早
//     （更久没被限流）→ rate_hits 更少 → 绑定数更少排序，避免刚被限流/长期
//     4011 的账号被反复选中；
//   - 干净账号之间按当前绑定会话数最少 → 最久未被使用（LRU）→ UID 排序。
//
// 在锁内立即登记绑定是并发安全的关键：否则多个并发的新会话会看到同一份
// “绑定数最少”快照而全部选中同一个账号（实测 5 个并发请求全选了已限流的
// 7194，全部 4011）。若请求最终失败，绑定账号会被冷却而自动失效，下次
// 请求重新选号并覆盖绑定。
func (h *Handler) pickLeastSessions(rt *Runtime, user, model string, tried map[string]bool) *auth.Auth {
	h.sessMu.Lock()
	defer h.sessMu.Unlock()
	if h.sessBind == nil {
		h.sessBind = map[string]map[provider.Kind]string{}
	}
	counts := map[string]int{}
	for _, byKind := range h.sessBind {
		if uid, ok := byKind[rt.Kind]; ok {
			counts[uid]++
		}
	}
	now := time.Now()
	var healthy []pool.Status
	for _, st := range rt.Pool.List() {
		if tried[st.UID] || st.Disabled || st.Paused || st.Cooling || st.Credits <= 0 {
			continue
		}
		if rt.Pool.ModelCooling(st.UID, model) {
			continue
		}
		healthy = append(healthy, st)
	}
	if len(healthy) == 0 {
		return rt.Pool.PickExcludingModel(tried, model)
	}
	// 与 pool.healthyLocked 一致：优先只用最近没被上游限流过的账号，
	// 免得刚被限流的账号一解冻就把会话又拽回去撞 4011（10 分钟无新限流即视为恢复）。
	cands := healthy
	allLimited := false
	if len(healthy) > 1 {
		clean := make([]pool.Status, 0, len(healthy))
		for _, st := range healthy {
			if !st.RecentlyLimited(now) {
				clean = append(clean, st)
			}
		}
		if len(clean) > 0 {
			cands = clean
		} else {
			allLimited = true
		}
	} else if len(healthy) == 1 {
		allLimited = healthy[0].RecentlyLimited(now)
	}
	better := func(a, b pool.Status) bool {
		if allLimited {
			// 都被限流过：连击已达 sticky 阈值的（长期 4011）排后；
			// 其余按 last_rate_at 更早（更久没被限流）→ rate_hits 更少排序。
			aSticky := a.RateHits >= pool.RateHitSticky
			bSticky := b.RateHits >= pool.RateHitSticky
			if aSticky != bSticky {
				return !aSticky
			}
			if !a.LastRateAt.Equal(b.LastRateAt) {
				return a.LastRateAt.Before(b.LastRateAt)
			}
			if a.RateHits != b.RateHits {
				return a.RateHits < b.RateHits
			}
		}
		if counts[a.UID] != counts[b.UID] {
			return counts[a.UID] < counts[b.UID]
		}
		if !a.LastUsedAt.Equal(b.LastUsedAt) {
			return a.LastUsedAt.Before(b.LastUsedAt)
		}
		return a.UID < b.UID
	}
	best := cands[0]
	for _, st := range cands[1:] {
		if better(st, best) {
			best = st
		}
	}
	acct := rt.Pool.AuthByUID(best.UID)
	if acct == nil {
		return rt.Pool.PickExcludingModel(tried, model)
	}
	byKind := h.sessBind[user]
	if byKind == nil {
		byKind = map[provider.Kind]string{}
		h.sessBind[user] = byKind
	}
	byKind[rt.Kind] = best.UID
	return acct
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
	if cfg.RateCooldown <= 0 {
		cfg.RateCooldown = 30 * time.Second
	}
	if cfg.NoHealthyWait <= 0 {
		cfg.NoHealthyWait = 35 * time.Second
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

// traeworkStaticModels 是动态模型列表拉取失败时的兜底清单，只包含已确认
// 可用于 agent 推理的常规聊天模型（usage=chat_completion、reasoning_model）；
// 不含 hidden、custom_model_*、summary 等不可用于 agent 模式的配置。
var traeworkStaticModels = []provider.ModelInfo{
	{ID: "Doubao-Seed-2.1-Turbo"}, {ID: "glm-5.2"}, {ID: "glm-5"},
	{ID: "DeepSeek-V4-Flash-Official"}, {ID: "DeepSeek-V4-Flash"},
	{ID: "DeepSeek-V4-Pro-Official"}, {ID: "DeepSeek-V4-Pro"},
	{ID: "kimi-k3"}, {ID: "kimi-k2.7-code"}, {ID: "kimi-k2.6"},
	{ID: "minimax-m3"}, {ID: "qwen3.8-max"}, {ID: "qwen-3.7-plus"},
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
			return h.filterUnavailable(rt, out)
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
		return h.filterUnavailable(rt, out)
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
	return h.filterUnavailable(rt, infos)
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
	// perPlatformUpstreamCap 是单次请求对同一平台的上游调用上限：异常时
	// （候选模型全部被拒、账号全被限流）一个 auto 请求本可以打出 50~150 次
	// 上游请求（实测 21 个 traework 候选 × 3~4 个账号），把本来就限流的账号
	// 打得更死。达到上限就放弃该平台剩余候选，必要时换平台继续。
	const perPlatformUpstreamCap = 20
	upstreamCalls := map[provider.Kind]int{}
	noHealthyLogged := map[provider.Kind]bool{}
	waited := false // 整池冷却时的"等待恢复"每条请求只做一次
attemptsLoop:
	for ai, att := range attempts {
		rt := att.rt
		if isSynthetic && upstreamCalls[rt.Kind] >= perPlatformUpstreamCap {
			log.Printf("chat platform upstream cap platform=%s calls=%d, skip remaining candidates",
				rt.Kind, upstreamCalls[rt.Kind])
			continue
		}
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
			acct := h.pickForUser(rt, sessionID, att.model, tried)
			if acct == nil {
				// 整池都在冷却：如果最早一个账号很快就能解冻，就先等它（每条请求只等一次），
				// 而不是立刻把请求丢给别的平台或返回 503。网关级瞬时限流 1~3 分钟即恢复，
				// 等待重试的成功率远高于立刻失败 —— 而客户端「失败即立刻重试」的风暴，
				// 恰恰是让账号一直被限流的主要原因。
				// 仅在**别的平台也没有可用账号**、且本请求还没在本平台撞过限流/错误时才等：
				// 本请求刚把本平台账号打到 4011 冷却时，再原地等它们的 30s 冷却只会让
				// 客户端白等一截、再撞同一批 4011；应立刻把机会让给下一个候选/平台。
				if !waited && upstreamCalls[rt.Kind] == 0 && !h.anyRuntimeHealthyExcept(rt.Kind) {
					if d := rt.Pool.TimeUntilHealthy(tried, att.model); d > 0 && d <= h.cfg.NoHealthyWait {
						waited = true
						log.Printf("chat wait for account recovery platform=%s model=%q wait=%s",
							rt.Kind, att.model, d.Round(time.Millisecond))
						timer := time.NewTimer(d + 200*time.Millisecond)
						select {
						case <-timer.C:
						case <-r.Context().Done():
							timer.Stop()
							return
						}
						acct = h.pickForUser(rt, sessionID, att.model, tried)
					}
				}
				if acct == nil {
					// 该平台无健康账号 → 交给外层切下一个候选平台。
					// 每个平台每条请求只记一次摘要，便于直接看出是"全在冷却"还是"没号"。
					if !noHealthyLogged[rt.Kind] {
						noHealthyLogged[rt.Kind] = true
						h.logNoHealthy(rt, att.model)
					}
					break
				}
			}
			// 【诊断】选号结果：记录会话标识、平台、账号 UID（仅 UID/nickname，无 token），
			// 以及该请求是否命中会话绑定（bound）。用于排查"多发会话为何共用一个账号"。
			log.Printf("chat pick session=%q platform=%s uid=%s bound=%t try=%d", sessionID, rt.Kind, acct.UID, h.boundAccount(sessionID, rt.Kind) == acct.UID, i)
			tried[acct.UID] = true
			// 标记"正在调用"：记录本次调用账号、时间戳与调用者，供面板高亮显示。
			rt.Pool.NotifyUsedBy(acct.UID, sessionID)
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
					h.unbindAccount(sessionID, rt.Kind, acct.UID)
					continue
				}
				if err := acct.SaveAtomic(); err != nil {
					log.Printf("refresh save failed platform=%s uid=%s err=%v", rt.Kind, acct.UID, err)
				}
				log.Printf("refresh success platform=%s uid=%s expires_at=%d", rt.Kind, acct.UID, acct.ExpiresAt)
			}
			upstreamCalls[rt.Kind]++
			rc, status, respBody, terr := rt.Upstream.ChatStream(acct, body)
			if terr != nil {
				var cre interface{ ClientRequestError() bool }
				if errors.As(terr, &cre) && cre.ClientRequestError() {
					writeOpenAIError(w, http.StatusBadRequest, "invalid_request", terr.Error())
					return
				}
				lastErr = terr
				rt.Pool.NoteError(acct.UID, h.cfg.ErrThreshold, h.cfg.ErrCooldown)
				h.unbindAccount(sessionID, rt.Kind, acct.UID)
				continue
			}
			if status >= 400 {
				// 非 2xx 都表示该账号本次没有成功服务：撤销选号阶段的占位绑定。
				h.unbindAccount(sessionID, rt.Kind, acct.UID)
				kind := rt.Upstream.Classify(status, string(respBody))
				switch kind {
				case provider.ErrHardCredit:
					if isSynthetic {
						// auto-* 合成模型：只冷却该账号上的该模型，同账号其它模型仍可继续服务。
						rt.Pool.CooldownModel(acct.UID, att.model, pool.CoolHard, h.cfg.HardCooldown, "余额/权益不足")
						log.Printf("chat model cooldown platform=%s uid=%s model=%q (keep account for other models)",
							rt.Kind, acct.UID, att.model)
					} else {
						rt.Pool.Cooldown(acct.UID, pool.CoolHard, h.cfg.HardCooldown, "余额/权益不足")
					}
				case provider.ErrSoftRate:
					h.applySoftRate(rt, acct.UID, att.model, string(respBody))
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
					if isModelUnavailableMsg(string(respBody)) {
						h.markModelUnavailable(rt, att.model)
					}
					lastErr = &provider.Error{Kind: kind, Status: status, Msg: string(respBody)}
					if isSynthetic {
						log.Printf("chat bad-model on synthetic candidate platform=%s model=%q, failover to next candidate",
							rt.Kind, att.model)
						// 注意：必须 continue 外层，换成 break 只跳出 switch，
						// 会拿同一个调不通的模型继续试下一个账号（白打 N 次上游）。
						continue attemptsLoop
					}
					break attemptsLoop
				case provider.ErrNotAccount:
					// agent 侧失败（回合未产出 / 想调子 agent 工具）：账号没问题，
					// 不冷却、不计错；换下一个账号（同一候选模型）再试一次。
					log.Printf("chat not-account platform=%s uid=%s model=%q: %s",
						rt.Kind, acct.UID, att.model, provider.TruncateText(string(respBody), 160))
				default:
					rt.Pool.NoteError(acct.UID, h.cfg.ErrThreshold, h.cfg.ErrCooldown)
				}
				lastErr = &provider.Error{Kind: kind, Status: status, Msg: string(respBody)}
				continue
			}
			defer rc.Close()
			if peek.Stream {
				// 会话亲和：只有账号成功服务才固化绑定，保证绑定始终是健康账号。
				// 注意：选号阶段已为会话做了占位绑定（防并发扎堆），流成功时这里
				// 再次确认；流内出错时占位会随账号冷却在下一次选号时被覆盖。
				//
				// 流式路径：上游可能在流**中途**才发错误（超出嗅探预读窗口的
				// 场景）。StreamErrors 让实现方把这类错误回调出来，
				// 以便按类别冷却账号 —— 否则错误只以 SSE 事件形式下发给
				// 客户端，账号状态却仍被记为"成功"。
				//
				// ★ NoteSuccess 必须等流结束且**没有任何流内错误**后再调用：
				// 以前的顺序是流开始前就 NoteSuccess（清零 rateHits），随后流内
				// 4011 又把 rateHits 加回 1 —— 连续 4011 账号的 rateHits 永远
				// 到不了 RateHitSticky，每次冷却到期又被优先选中。
				acked := false
				if se, ok := rt.Upstream.(provider.StreamErrorReporter); ok {
					streamErr := se.StreamWithError(w, rc, func(kind provider.ErrKind, msg string) {
						acked = true
						// 【诊断】流中途才出现的上游业务错误：ChatStream 的嗅探窗口
						// 没抓到，只能在这里看到。没有这行日志时，账号冷却看起来
						// 就是「无缘无故」发生的（骨架位置见 §6.3 说明）。
						log.Printf("chat stream in-band error platform=%s uid=%s model=%q kind=%s msg=%s",
							rt.Kind, acct.UID, att.model, kind, provider.TruncateText(msg, 200))
						switch kind {
						case provider.ErrHardCredit:
							if isSynthetic {
								rt.Pool.CooldownModel(acct.UID, att.model, pool.CoolHard, h.cfg.HardCooldown, "流内错误: "+msg)
							} else {
								rt.Pool.Cooldown(acct.UID, pool.CoolHard, h.cfg.HardCooldown, "流内错误: "+msg)
							}
						case provider.ErrSoftRate:
							h.applySoftRate(rt, acct.UID, att.model, msg)
						case provider.ErrNotFound:
							rt.Pool.Cooldown(acct.UID, pool.CoolSoft, h.cfg.SoftCooldown, "流内错误: "+msg)
						case provider.ErrSessionDead:
							rt.Pool.Disable(acct.UID, "流内 session dead")
						case provider.ErrBadModel:
							// 请求方错误：与账号无关，不冷却、不记错；
							// 明确「当前模式不可用」的模型顺手摘出候选清单。
							if isModelUnavailableMsg(msg) {
								h.markModelUnavailable(rt, att.model)
							}
							log.Printf("stream in-band bad-model uid=%s: %s", acct.UID, msg)
						case provider.ErrNotAccount:
							// agent 侧业务失败（回合未产出 / 想调子 agent 工具）：账号没问题，
							// 不冷却、不计错。流已经发给客户端了，这里只能记日志。
							log.Printf("stream in-band not-account uid=%s: %s", acct.UID, provider.TruncateText(msg, 160))
						default:
							rt.Pool.NoteError(acct.UID, h.cfg.ErrThreshold, h.cfg.ErrCooldown)
						}
					})
					if !acked && streamErr == nil {
						rt.Pool.NoteSuccess(acct.UID)
						h.bindAccount(sessionID, rt.Kind, acct.UID)
					} else {
						h.unbindAccount(sessionID, rt.Kind, acct.UID)
					}
					return
				}
				streamErr := rt.Upstream.Stream(w, rc)
				if streamErr == nil {
					rt.Pool.NoteSuccess(acct.UID)
					h.bindAccount(sessionID, rt.Kind, acct.UID)
				} else {
					h.unbindAccount(sessionID, rt.Kind, acct.UID)
				}
				return
			}
			resp, err := rt.Upstream.Aggregate(rc)
			if err != nil {
				// 非流式聚合遇到上游事件流内业务错误（如 200 + event:error 4011）：
				// 按错误类别冷却/轮换账号，而不是直接 502。
				h.unbindAccount(sessionID, rt.Kind, acct.UID)
				var ke interface{ Kind() provider.ErrKind }
				if errors.As(err, &ke) {
					kind := ke.Kind()
					// 【诊断】同上：非流式聚合遇到的上游业务错误，之前完全没有日志。
					log.Printf("chat aggregate in-band error platform=%s uid=%s model=%q kind=%s msg=%s",
						rt.Kind, acct.UID, att.model, kind, provider.TruncateText(err.Error(), 200))
					switch kind {
					case provider.ErrHardCredit:
						if isSynthetic {
							rt.Pool.CooldownModel(acct.UID, att.model, pool.CoolHard, h.cfg.HardCooldown, "余额/权益不足")
						} else {
							rt.Pool.Cooldown(acct.UID, pool.CoolHard, h.cfg.HardCooldown, "余额/权益不足")
						}
					case provider.ErrSoftRate:
						h.applySoftRate(rt, acct.UID, att.model, err.Error())
					case provider.ErrSessionDead:
						rt.Pool.Disable(acct.UID, "session dead")
					case provider.ErrNotFound:
						rt.Pool.Cooldown(acct.UID, pool.CoolSoft, h.cfg.SoftCooldown, "upstream 404")
					case provider.ErrBadModel:
						if isModelUnavailableMsg(err.Error()) {
							h.markModelUnavailable(rt, att.model)
						}
						lastErr = &provider.Error{Kind: kind, Status: http.StatusBadRequest, Msg: err.Error()}
						if !isSynthetic {
							break attemptsLoop
						}
						// 合成模型：该模型换号也一样调不通，直接换下一个候选，
						// 不要拿它继续试其它账号。
						continue attemptsLoop
					case provider.ErrNotAccount:
						// agent 侧业务失败（回合未产出 / 想调子 agent 工具）：账号没问题，
						// 不冷却、不计错；换下一个账号（同一候选模型）再试一次。
						lastErr = &provider.Error{Kind: kind, Status: http.StatusBadGateway, Msg: err.Error()}
						continue
					default:
						rt.Pool.NoteError(acct.UID, h.cfg.ErrThreshold, h.cfg.ErrCooldown)
					}
					lastErr = &provider.Error{Kind: kind, Status: http.StatusBadGateway, Msg: err.Error()}
					continue
				}
				writeOpenAIError(w, http.StatusBadGateway, "upstream_parse", err.Error())
				return
			}
			rt.Pool.NoteSuccess(acct.UID)
			// 会话亲和：只有账号成功服务才固化绑定，保证绑定始终是健康账号。
			h.bindAccount(sessionID, rt.Kind, acct.UID)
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
