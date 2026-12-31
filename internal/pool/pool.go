// Package pool 账号池：内存索引 + 冷却/禁用状态机 + state.json 持久化。
// 挑选策略：healthy 账号中按 Strategy 选出一个（默认积分最多）。
package pool

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/rockswang/workbuddy-wild/internal/auth"
)

// CoolKind 冷却类型。
type CoolKind int

const (
	CoolHard CoolKind = iota // 余额不足 → 长冷却
	CoolSoft                 // 429 → 短冷却
	CoolErr                  // 连续错误 → 中冷却
)

// ---------------------------------------------------------------------------
// 选号策略
// ---------------------------------------------------------------------------

// Strategy 账号挑选策略。
type Strategy string

const (
	// StrategyCredits 优先积分：healthy 中剩余积分最多者（默认，与旧行为一致）。
	StrategyCredits Strategy = "credits"
	// StrategyExpire 优先过期：有积分的前提下，凭证最快过期者优先被消耗，
	// 避免 token 到期浪费额度；无法判断过期时间的排最后。
	StrategyExpire Strategy = "expire"
	// StrategyRoundRobin 负载均衡：从上次调用位置的下一个账号开始，轮流使用。
	StrategyRoundRobin Strategy = "roundrobin"
)

// AllStrategies 全部合法策略（用于校验与前端下拉）。
var AllStrategies = []Strategy{StrategyCredits, StrategyExpire, StrategyRoundRobin}

// ParseStrategy 解析策略串并校验；空串返回默认策略。
func ParseStrategy(s string) (Strategy, bool) {
	v := Strategy(strings.ToLower(strings.TrimSpace(s)))
	if v == "" {
		return StrategyCredits, true
	}
	for _, k := range AllStrategies {
		if v == k {
			return v, true
		}
	}
	return StrategyCredits, false
}

// Label 策略中文名（日志/面板用）。
func (s Strategy) Label() string {
	switch s {
	case StrategyExpire:
		return "优先过期"
	case StrategyRoundRobin:
		return "负载均衡"
	default:
		return "优先积分"
	}
}

func (k CoolKind) String() string {
	switch k {
	case CoolHard:
		return "hard_credit"
	case CoolSoft:
		return "soft_rate"
	case CoolErr:
		return "error_threshold"
	}
	return "unknown"
}

// ModelCool 账号内单个模型的冷却记录（不影响同账号其它模型）。
type ModelCool struct {
	Until  time.Time `json:"until"`
	Reason string    `json:"reason,omitempty"`
}

// Status 单个账号对外暴露的状态（脱敏）。
type Status struct {
	UID      string    `json:"uid"`
	Nickname string    `json:"nickname,omitempty"`
	Credits  int64     `json:"credits"`
	Cooling  bool      `json:"cooling"`
	Until    time.Time `json:"until,omitempty"`
	Reason   string    `json:"reason,omitempty"`
	Disabled bool      `json:"disabled"`
	// Paused 人工临时停用（与 Disabled 的 session 失效不同）：
	// 不删凭证、不退出登录，只停止选号调度；可随时恢复。
	Paused   bool      `json:"paused"`
	ErrCount int       `json:"err_count,omitempty"`
	// RateHits 连续被上游限流（429 / 4011）的次数，成功一次即清零。
	// 只作统计与「最近是否被限流」判断（见 RateHitDecay），不参与冷却时长计算。
	RateHits int `json:"rate_hits,omitempty"`
	// LastRateAt 最近一次被上游限流的时刻。超过 RateHitDecay 视为「早已恢复」，
	// 不再因为历史的几次限流而长期排在候选之后。
	LastRateAt     time.Time `json:"last_rate_at,omitempty"`
	LastCheckinOK  bool      `json:"last_checkin_ok,omitempty"`
	LastCheckinAt  time.Time `json:"last_checkin_at,omitempty"`
	LastCheckinMsg string    `json:"last_checkin_msg,omitempty"`

	// ModelCooling 按模型冷却中的记录（模型名 → 冷却信息）。
	// 仅该模型不可用，同账号其它模型仍可参与选号。
	ModelCooling map[string]ModelCool `json:"model_cooling,omitempty"`

	// LastUsedAt 最近一次被挑选调用的时间（含成功与失败），零值 = 从未调用。
	LastUsedAt time.Time `json:"last_used_at,omitempty"`
	// LastCaller 最近一次调用的会话标识（body user 或 X-Session-Id；空 = 未标识）。
	LastCaller string `json:"last_caller,omitempty"`
	// LastCallCredits 最后一次调用前的积分快照（供面板显示消耗量）。
	LastCallCredits int64 `json:"last_call_credits,omitempty"`
}

type entry struct {
	a          *auth.Auth
	credits    int64
	disabled   bool
	paused     bool
	reason     string
	until      time.Time
	errCount   int
	rateHits   int       // 连续限流次数（成功即清零），仅作统计/近期判断
	lastRateAt time.Time // 最近一次被上游限流的时刻

	modelCool map[string]ModelCool // 模型名 → 该账号上的模型级冷却

	lastCheckinOK  bool
	lastCheckinAt  time.Time
	lastCheckinMsg string

	lastUsedAt      time.Time // 最近一次被挑选调用的时间
	lastCaller      string    // 最近一次调用的会话标识
	lastCallCredits int64     // 调用时的积分快照
}

func (e *entry) healthy(now time.Time) bool {
	if e.disabled || e.paused {
		return false
	}
	if !e.until.IsZero() && now.Before(e.until) {
		return false
	}
	return true
}

// healthyFor 账号整体健康且（若指定 model）该模型未处于冷却中。
func (e *entry) healthyFor(now time.Time, model string) bool {
	if !e.healthy(now) {
		return false
	}
	if model == "" {
		return true
	}
	mc, ok := e.modelCool[model]
	return !ok || !now.Before(mc.Until)
}

// RateHitDecay 是「最近被上游限流过」的判定窗口。超过这个时长没有再次限流，
// 就认为账号早已恢复，重新享受干净账号的优先权。
const RateHitDecay = 10 * time.Minute

// RateHitSticky 是「已确认长期被限流」的连击阈值：连续被限流这么多次仍没有一次
// 成功，说明不是网关抖动而是该账号自身额度/频率已耗尽，此后一直排在干净账号之后
// （直到成功一次自动清零），不再每 10 分钟回来撞一次 4011 把流式请求打断。
const RateHitSticky = 5

// RateHitStickyTTL 是连击标记的最长压制时间。
//
// 不能永久压制：网关级瞬时 4011（所有账号同时被拒）会在一个健康账号上留下
// 连续 5 次记录（实测 2026-12-30 21:26 的 2380 账号：积分 503、探针正常，
// 却因 rate_hits=5 被当成长期限流永远排在后面）。超过该时长后允许它重新
// 作为普通候选（仍按 last_rate_at / rate_hits 排序），成功一次即清零；
// 真正长期限流的账号再被选中时会继续累计，重新进入连击压制。
const RateHitStickyTTL = time.Hour

// recentlyLimited 表示该账号处于「被上游限流过、暂时不该再优先使用」的状态：
// 要么还在 RateHitDecay 窗口内，要么连击已达 RateHitSticky 且未超过 StickyTTL。
func (e *entry) recentlyLimited(now time.Time) bool {
	return Status{RateHits: e.rateHits, LastRateAt: e.lastRateAt}.RecentlyLimited(now)
}

// RecentlyLimited 与 entry.recentlyLimited 同义，供 handler 做一致的优先判断。
func (s Status) RecentlyLimited(now time.Time) bool {
	if s.RateHits == 0 {
		return false
	}
	if s.LastRateAt.IsZero() {
		return false // 旧状态文件没有该字段：按已恢复处理
	}
	if s.RateHits >= RateHitSticky {
		return now.Sub(s.LastRateAt) < RateHitStickyTTL
	}
	return now.Sub(s.LastRateAt) < RateHitDecay
}

// stateFile 持久化格式。
type accountState struct {
	Credits        int64     `json:"credits"`
	Disabled       bool      `json:"disabled"`
	Paused         bool      `json:"paused,omitempty"`
	Reason         string    `json:"reason,omitempty"`
	Until          time.Time `json:"until,omitempty"`
	RateHits       int       `json:"rate_hits,omitempty"`
	LastRateAt     time.Time `json:"last_rate_at,omitempty"`
	LastCheckinOK  bool      `json:"last_checkin_ok,omitempty"`
	LastCheckinAt  time.Time `json:"last_checkin_at,omitempty"`
	LastCheckinMsg string    `json:"last_checkin_msg,omitempty"`

	ModelCooling map[string]ModelCool `json:"model_cooling,omitempty"`

	LastUsedAt      time.Time `json:"last_used_at,omitempty"`
	LastCaller      string    `json:"last_caller,omitempty"`
	LastCallCredits int64     `json:"last_call_credits,omitempty"`
}

type stateFile struct {
	Accounts map[string]accountState `json:"accounts"`
	// RRLast 负载均衡游标：上一次被选中的 uid（下轮从它的下一个开始）。
	RRLast string `json:"rr_last,omitempty"`
}

// Pool 账号池。
type Pool struct {
	mu       sync.RWMutex
	byUID    map[string]*entry
	stateFp  string
	strategy Strategy
	rrLast   string // 负载均衡游标：上一次选中的 uid
}

// New 构建池；stateFp 非空时尝试加载旧状态。
// 策略默认 StrategyCredits（与历史行为一致）；用 SetStrategy 切换。
func New(stateFp string) *Pool {
	p := &Pool{byUID: map[string]*entry{}, stateFp: stateFp, strategy: StrategyCredits}
	if stateFp != "" {
		p.load()
	}
	return p
}

// SetStrategy 切换选号策略。
func (p *Pool) SetStrategy(s Strategy) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.strategy = s
}

// GetStrategy 返回当前策略。
func (p *Pool) GetStrategy() Strategy {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.strategy
}

// Add 加入账号；已存在则保留原状态、更新凭证。
func (p *Pool) Add(a *auth.Auth) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if e, ok := p.byUID[a.UID]; ok {
		e.a = a // 保留 credits/cooling 状态
		return
	}
	p.byUID[a.UID] = &entry{a: a}
}

// SyncToDir 用最新扫描结果对齐池：新账号加入、消失的账号剔除（状态保留）。
func (p *Pool) SyncToDir(auths []*auth.Auth) {
	p.mu.Lock()
	defer p.mu.Unlock()
	seen := map[string]bool{}
	for _, a := range auths {
		seen[a.UID] = true
		if e, ok := p.byUID[a.UID]; ok {
			e.a = a
		} else {
			p.byUID[a.UID] = &entry{a: a}
		}
	}
	for uid := range p.byUID {
		if !seen[uid] {
			delete(p.byUID, uid)
		}
	}
}

// Pick 按当前策略返回一个可用账号；无可用返回 nil。
func (p *Pool) Pick() *auth.Auth {
	return p.PickExcluding(nil)
}

// PickExcluding 按当前策略挑选，跳过 tried 中的 uid（请求级轮换）。
// 关键约束：每次挑选都必须单调推进——用 tried 把上一次结果排除掉，
// 才能保证「本次选中 ≠ 上次选中」。否则负载均衡/优先过期会反复选中同一个
// 快照值最优的账号。若排除后无可用账号，说明已轮完一圈，允许回到起点。
func (p *Pool) PickExcluding(tried map[string]bool) *auth.Auth {
	return p.PickExcludingModel(tried, "")
}

// PickExcludingModel 按当前策略挑选，跳过 tried 中以及指定 model 处于冷却中的账号。
// model 为空等价于 PickExcluding（不检查模型级冷却）。
func (p *Pool) PickExcludingModel(tried map[string]bool, model string) *auth.Auth {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()

	cands := p.healthyLocked(now, tried, model)
	if len(cands) == 0 && len(tried) > 0 {
		// 已试完全部可用账号：允许重复（调用方通常也该结束重试循环了）
		cands = p.healthyLocked(now, nil, model)
	}
	if len(cands) == 0 {
		return nil
	}

	switch p.strategy {
	case StrategyRoundRobin:
		return p.pickRoundRobinLocked(cands)
	case StrategyExpire:
		return p.pickExpireLocked(cands)
	default:
		return p.pickCreditsLocked(cands)
	}
}

// healthyLocked 收集当前可用（未禁用、未冷却、未在 tried 中、且指定模型未冷却）的账号。
// 调用方需持有 p.mu。
func (p *Pool) healthyLocked(now time.Time, tried map[string]bool, model string) []*entry {
	out := make([]*entry, 0, len(p.byUID))
	for uid, e := range p.byUID {
		if tried != nil && tried[uid] {
			continue
		}
		if !e.healthyFor(now, model) {
			continue
		}
		out = append(out, e)
	}
	// 优先只用「最近没被上游限流过」的账号：
	// 被限流过的账号冷却到期后仍排在后面，只有在没有干净账号时才拿来试探。
	// 否则每轮冷却到期都会先撞一次 4011，白白把冷却期拉长，
	// 客户端看到的就是「好账号明明在服务，却还在被限流账号上折腾」。
	// 判据是 RateHitDecay 窗口内是否被限流过（不是永久标记），
	// 所以账号真恢复后会自动重新拿回优先权。
	if len(out) > 1 {
		clean := make([]*entry, 0, len(out))
		for _, e := range out {
			if !e.recentlyLimited(now) {
				clean = append(clean, e)
			}
		}
		if len(clean) > 0 {
			return clean
		}
	}
	return out
}

// TimeUntilHealthy 返回「距离最早一个账号解冻」的时长；0 表示已有可用账号，
// 或者没有任何可恢复的账号（全部禁用）。用于「整池都在冷却」时短暂等待后重试，
// 而不是立刻把请求打到别的平台或返回 503。
func (p *Pool) TimeUntilHealthy(tried map[string]bool, model string) time.Duration {
	p.mu.RLock()
	defer p.mu.RUnlock()
	now := time.Now()
	var best time.Duration
	hasLive := false
	for uid, e := range p.byUID {
		if (tried != nil && tried[uid]) || e.disabled || e.paused {
			continue
		}
		hasLive = true
		if mc, ok := e.modelCool[model]; ok && now.Before(mc.Until) {
			if d := mc.Until.Sub(now); best == 0 || d < best {
				best = d
			}
			continue
		}
		if e.until.IsZero() || !now.Before(e.until) {
			return 0 // 已有可用账号
		}
		if d := e.until.Sub(now); best == 0 || d < best {
			best = d
		}
	}
	if !hasLive {
		return 0
	}
	return best
}

// pickCreditsLocked 优先积分：剩余积分最多者；同分时取 UID 较小者（稳定）。
func (p *Pool) pickCreditsLocked(cands []*entry) *auth.Auth {
	best := cands[0]
	for _, e := range cands[1:] {
		if e.credits > best.credits ||
			(e.credits == best.credits && e.a.UID < best.a.UID) {
			best = e
		}
	}
	return best.a
}

// pickExpireLocked 优先过期：有积分者优先；积分相同时凭证最快过期者优先；
// 过期时间未知（零值）排在有积分者之后。
func (p *Pool) pickExpireLocked(cands []*entry) *auth.Auth {
	best := cands[0]
	for _, e := range cands[1:] {
		if expireBetter(e, best) {
			best = e
		}
	}
	return best.a
}

// expireBetter 判断 a 是否比 b 更应该优先被消耗。
func expireBetter(a, b *entry) bool {
	// 没积分的账号不该被浪费（调用会直接失败）。
	aHas, bHas := a.credits > 0, b.credits > 0
	if aHas != bHas {
		return aHas
	}
	aExp, bExp := a.a.ExpiresAt, b.a.ExpiresAt
	switch {
	case aExp > 0 && bExp > 0:
		if aExp != bExp {
			return aExp < bExp // 先过期者先用
		}
	case aExp > 0:
		return true // a 有过期时间，b 未知 → a 优先
	case bExp > 0:
		return false
	}
	// 过期时间也无法区分 → 退化为比积分，再退化到 UID 稳定排序
	if a.credits != b.credits {
		return a.credits > b.credits
	}
	return a.a.UID < b.a.UID
}

// pickRoundRobinLocked 负载均衡：按 UID 排序后，从 rrLast 的下一个开始轮转。
func (p *Pool) pickRoundRobinLocked(cands []*entry) *auth.Auth {
	sort.Slice(cands, func(i, j int) bool { return cands[i].a.UID < cands[j].a.UID })
	start := 0
	if p.rrLast != "" {
		for i, e := range cands {
			if e.a.UID == p.rrLast {
				start = (i + 1) % len(cands)
				break
			}
		}
	}
	chosen := cands[start]
	p.rrLast = chosen.a.UID
	if p.stateFp != "" {
		p.saveLocked()
	}
	return chosen.a
}

// NotifyUsed 记录一次实际调用（策略为轮询时推进游标）。
// 调用方在请求发出前调用；此时 lastUsedAt 即"正在调用"的时间戳。
func (p *Pool) NotifyUsed(uid string) {
	p.NotifyUsedBy(uid, "")
}

// NotifyUsedBy 记录一次实际调用及调用者标识（会话 ID），供面板展示
// 「当前账号被谁调用」。调用方在请求发出前调用。
func (p *Pool) NotifyUsedBy(uid, caller string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	e, ok := p.byUID[uid]
	if !ok {
		return
	}
	e.lastUsedAt = time.Now()
	e.lastCaller = strings.TrimSpace(caller)
	e.lastCallCredits = e.credits
	if p.strategy == StrategyRoundRobin {
		p.rrLast = uid
	}
	p.saveLocked()
}

// SetCredits 更新账号余额。
func (p *Pool) SetCredits(uid string, credits int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if e, ok := p.byUID[uid]; ok {
		e.credits = credits
	}
	p.saveLocked()
}

// Cooldown 冷却账号至 now+d。
func (p *Pool) Cooldown(uid string, kind CoolKind, d time.Duration, reason string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if e, ok := p.byUID[uid]; ok {
		e.until = time.Now().Add(d)
		e.reason = reason
		e.errCount = 0
		e.rateHits = 0 // 显式冷却（额度/禁用类）取代限流退避，重置退避计数
	}
	p.saveLocked()
}

// CooldownRate 以**固定时长**冷却被上游限流的账号，并记下最近限流时刻。
//
// 用于上游限流类错误（TraeWork 4011 / WorkBuddy 429）：这类状态在账号侧是
// **整号**生效 —— 同账号换任何模型都一样被拒。实测 4011 有两种形态：
//   - 账号自身的额度/频率上限（长期，只有该号被拒）；
//   - 网关级瞬时限流（几秒内**所有账号同时** 4011，1~3 分钟后自行恢复）。
//
// 后一种情况下若按次数做指数退避（60s → 2m → 4m → 5m），一次网关抖动就会把
// 整个池子按 5 分钟级别冻住，上游明明 1 分钟就恢复了、我们这边还要再黑 4 分钟，
// 客户端看到的就是「一直限流」。所以这里**不做指数退避**，统一用短冷却
// （默认 30s），配合请求侧「短暂等待+重试」在网关恢复后立刻接回来；
// rateHits / lastRateAt 只用于统计与「最近是否被限流」的排序判断。
func (p *Pool) CooldownRate(uid string, d time.Duration, reason string) time.Duration {
	if d <= 0 {
		d = 30 * time.Second
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	e, ok := p.byUID[uid]
	if !ok {
		return 0
	}
	now := time.Now()
	e.rateHits++
	e.lastRateAt = now
	e.until = now.Add(d)
	e.reason = reason
	e.errCount = 0
	p.saveLocked()
	return d
}

// CooldownModel 只冷却指定账号上的指定模型至 now+d，同账号其它模型仍可被选中。
func (p *Pool) CooldownModel(uid, model string, kind CoolKind, d time.Duration, reason string) {
	model = strings.TrimSpace(model)
	if model == "" {
		p.Cooldown(uid, kind, d, reason)
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	e, ok := p.byUID[uid]
	if !ok {
		return
	}
	if e.modelCool == nil {
		e.modelCool = map[string]ModelCool{}
	}
	now := time.Now()
	for m, mc := range e.modelCool {
		if !now.Before(mc.Until) {
			delete(e.modelCool, m)
		}
	}
	e.modelCool[model] = ModelCool{Until: now.Add(d), Reason: reason}
	e.errCount = 0
	p.saveLocked()
}

// ModelCooling 判断账号在指定模型上是否处于冷却中。
func (p *Pool) ModelCooling(uid, model string) bool {
	if model == "" {
		return false
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	e, ok := p.byUID[uid]
	if !ok {
		return false
	}
	mc, ok := e.modelCool[model]
	return ok && time.Now().Before(mc.Until)
}

// SetPaused 人工临时停用/恢复账号：只影响调度（不参与选号、签到、保活），
// 不删除 auth 凭证、不退出登录；状态写入 state.json，重启后保持。
func (p *Pool) SetPaused(uid string, paused bool) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	e, ok := p.byUID[uid]
	if !ok {
		return false
	}
	e.paused = paused
	p.saveLocked()
	return true
}

// Disable 永久禁用（session 死亡），需人工重登后手工恢复或文件替换。
func (p *Pool) Disable(uid, reason string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if e, ok := p.byUID[uid]; ok {
		e.disabled = true
		e.reason = reason
	}
	p.saveLocked()
}

// Reenable 人工重新登录成功后恢复账号：清除禁用、冷却、错误计数与模型冷却。
func (p *Pool) Reenable(uid string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if e, ok := p.byUID[uid]; ok {
		e.disabled = false
		e.reason = ""
		e.until = time.Time{}
		e.errCount = 0
		e.rateHits = 0
		e.modelCool = nil
	}
	p.saveLocked()
}

// ReenableIfCredits 签到后解冻：仅当 remain > 0 且账号处于冷却（非禁用）时恢复。
func (p *Pool) ReenableIfCredits(uid string, remain int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if e, ok := p.byUID[uid]; ok {
		e.credits = remain
		if remain > 0 && !e.disabled {
			e.until = time.Time{}
			e.reason = ""
			e.errCount = 0
			e.rateHits = 0
			e.modelCool = nil // 签到到账后同时解除模型级冷却
		}
	}
	p.saveLocked()
}

// RecordCheckin 记录一次签到结果（含错误信息），随 state.json 持久化。
func (p *Pool) RecordCheckin(uid string, ok bool, msg string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if e, ok := p.byUID[uid]; ok {
		e.lastCheckinOK = ok
		e.lastCheckinAt = time.Now()
		e.lastCheckinMsg = msg
	}
	p.saveLocked()
}

// Remove 从池中移除账号（内存 + 状态文件）；auth 文件删除由调用方负责。
func (p *Pool) Remove(uid string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.byUID, uid)
	p.saveLocked()
}

// NoteError 记录一次非余额/非 429 错误；达到 threshold 自动冷却 d 时长。
func (p *Pool) NoteError(uid string, threshold int, d time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if e, ok := p.byUID[uid]; ok {
		e.errCount++
		if e.errCount >= threshold {
			e.until = time.Now().Add(d)
			e.reason = "consecutive errors"
			e.errCount = 0
		}
	}
	p.saveLocked()
}

// NoteSuccess 成功请求重置错误计数。
func (p *Pool) NoteSuccess(uid string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if e, ok := p.byUID[uid]; ok {
		e.errCount = 0
		e.rateHits = 0 // 服务成功 → 限流退避归零
		p.saveLocked()
	}
}

// Status 查询单账号状态。
func (p *Pool) Status(uid string) (Status, bool) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	e, ok := p.byUID[uid]
	if !ok {
		return Status{}, false
	}
	return p.statusOf(uid, e), true
}

// AuthByUID 返回账号的完整凭证（给调度器/运维接口用）。
func (p *Pool) AuthByUID(uid string) *auth.Auth {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if e, ok := p.byUID[uid]; ok {
		return e.a
	}
	return nil
}

// List 返回所有账号状态（按 UID 排序，稳定输出）。
func (p *Pool) List() []Status {
	p.mu.RLock()
	defer p.mu.RUnlock()
	uids := make([]string, 0, len(p.byUID))
	for uid := range p.byUID {
		uids = append(uids, uid)
	}
	sort.Strings(uids)
	out := make([]Status, 0, len(uids))
	for _, uid := range uids {
		out = append(out, p.statusOf(uid, p.byUID[uid]))
	}
	return out
}

func (p *Pool) statusOf(uid string, e *entry) Status {
	now := time.Now()
	var mc map[string]ModelCool
	for m, c := range e.modelCool {
		if now.Before(c.Until) {
			if mc == nil {
				mc = map[string]ModelCool{}
			}
			mc[m] = c
		}
	}
	return Status{
		UID:             uid,
		Nickname:        e.a.Nickname,
		Credits:         e.credits,
		Cooling:         !e.until.IsZero() && now.Before(e.until),
		Until:           e.until,
		Reason:          e.reason,
		Disabled:        e.disabled,
		Paused:          e.paused,
		ErrCount:        e.errCount,
		RateHits:        e.rateHits,
		LastRateAt:      e.lastRateAt,
		LastCheckinOK:   e.lastCheckinOK,
		LastCheckinAt:   e.lastCheckinAt,
		LastCheckinMsg:  e.lastCheckinMsg,
		ModelCooling:    mc,
		LastUsedAt:      e.lastUsedAt,
		LastCaller:      e.lastCaller,
		LastCallCredits: e.lastCallCredits,
	}
}

// ---------------------------------------------------------------------------
// 持久化
// ---------------------------------------------------------------------------

func (p *Pool) load() {
	raw, err := os.ReadFile(p.stateFp)
	if err != nil {
		return
	}
	var sf stateFile
	if json.Unmarshal(raw, &sf) != nil {
		return
	}
	for uid, s := range sf.Accounts {
		p.byUID[uid] = &entry{
			a:              &auth.Auth{UID: uid}, // placeholder，Add 时会换成完整凭证
			credits:        s.Credits,
			disabled:       s.Disabled,
			paused:         s.Paused,
			reason:         s.Reason,
			until:          s.Until,
			rateHits:       s.RateHits,
			lastRateAt:     s.LastRateAt,
			lastCheckinOK:  s.LastCheckinOK,
			lastCheckinAt:  s.LastCheckinAt,
			lastCheckinMsg: s.LastCheckinMsg,

			modelCool: s.ModelCooling,

			lastUsedAt:      s.LastUsedAt,
			lastCaller:      s.LastCaller,
			lastCallCredits: s.LastCallCredits,
		}
	}
	p.rrLast = sf.RRLast
}

func (p *Pool) saveLocked() {
	if p.stateFp == "" {
		return
	}
	now := time.Now()
	sf := stateFile{Accounts: map[string]accountState{}, RRLast: p.rrLast}
	for uid, e := range p.byUID {
		var mc map[string]ModelCool
		for m, c := range e.modelCool {
			if now.Before(c.Until) {
				if mc == nil {
					mc = map[string]ModelCool{}
				}
				mc[m] = c
			}
		}
		sf.Accounts[uid] = accountState{
			Credits:        e.credits,
			Disabled:       e.disabled,
			Paused:         e.paused,
			Reason:         e.reason,
			Until:          e.until,
			RateHits:       e.rateHits,
			LastRateAt:     e.lastRateAt,
			LastCheckinOK:  e.lastCheckinOK,
			LastCheckinAt:  e.lastCheckinAt,
			LastCheckinMsg: e.lastCheckinMsg,

			ModelCooling: mc,

			LastUsedAt:      e.lastUsedAt,
			LastCaller:      e.lastCaller,
			LastCallCredits: e.lastCallCredits,
		}
	}
	raw, err := json.MarshalIndent(sf, "", "  ")
	if err != nil {
		return
	}
	if dir := filepath.Dir(p.stateFp); dir != "" {
		_ = os.MkdirAll(dir, 0o755)
	}
	tmp := p.stateFp + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return
	}
	_ = os.Rename(tmp, p.stateFp)
}
