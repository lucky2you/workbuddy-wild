package pool

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/rockswang/workbuddy-wild/internal/auth"
)

func TestPickHighestCredits(t *testing.T) {
	p := New("")
	a1 := &auth.Auth{UID: "u1"}
	a2 := &auth.Auth{UID: "u2"}
	a3 := &auth.Auth{UID: "u3"}
	p.Add(a1)
	p.Add(a2)
	p.Add(a3)
	p.SetCredits("u1", 100)
	p.SetCredits("u2", 500)
	p.SetCredits("u3", 300)
	got := p.Pick()
	if got == nil || got.UID != "u2" {
		t.Fatalf("pick=%+v want u2", got)
	}
}

func TestPickSkipsCooling(t *testing.T) {
	p := New("")
	a1 := &auth.Auth{UID: "u1"}
	a2 := &auth.Auth{UID: "u2"}
	p.Add(a1)
	p.Add(a2)
	p.SetCredits("u1", 100)
	p.SetCredits("u2", 50)
	p.Cooldown("u1", CoolHard, time.Hour, "test")
	got := p.Pick()
	if got == nil || got.UID != "u2" {
		t.Fatalf("pick=%+v want u2", got)
	}
}

func TestPickExpiredCooldownReturnsToHealthy(t *testing.T) {
	p := New("")
	a1 := &auth.Auth{UID: "u1"}
	p.Add(a1)
	p.SetCredits("u1", 100)
	p.Cooldown("u1", CoolSoft, time.Millisecond, "429")
	time.Sleep(5 * time.Millisecond)
	got := p.Pick()
	if got == nil || got.UID != "u1" {
		t.Fatalf("pick=%+v want u1 after cooldown expiry", got)
	}
}

func TestPickNilWhenAllCooling(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.Cooldown("u1", CoolHard, time.Hour, "x")
	if got := p.Pick(); got != nil {
		t.Fatalf("want nil, got %+v", got)
	}
}

func TestPickExcluding(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.Add(&auth.Auth{UID: "u2"})
	p.SetCredits("u1", 100)
	p.SetCredits("u2", 50)
	tried := map[string]bool{"u1": true}
	got := p.PickExcluding(tried)
	if got == nil || got.UID != "u2" {
		t.Fatalf("pick=%+v want u2", got)
	}
	// 全部账号都试过后，允许回退到起点（返回非 nil），
	// 这样 handler 的 MaxRotate 循环不会因为"无候选"提前 break，
	// 与回退行为配套的失败计数在 handler 层做。
	tried["u2"] = true
	if got := p.PickExcluding(tried); got == nil {
		t.Fatal("全部试完应回退到可用账号而非 nil")
	}
}

// 无任何可用账号（全部冷却/禁用）时必须返回 nil。
func TestPickExcludingNilWhenAllUnavailable(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.Add(&auth.Auth{UID: "u2"})
	p.Disable("u1", "session dead")
	p.Cooldown("u2", CoolHard, time.Hour, "余额不足")
	if got := p.PickExcluding(nil); got != nil {
		t.Fatalf("全部不可用时应返回 nil，实际 %+v", got)
	}
	tried := map[string]bool{"u1": true, "u2": true}
	if got := p.PickExcluding(tried); got != nil {
		t.Fatalf("全部不可用且都试过时应返回 nil，实际 %+v", got)
	}
}

func TestCooldownModelOnlyAffectsThatModel(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.SetCredits("u1", 100)
	p.CooldownModel("u1", "model-a", CoolHard, time.Hour, "额度用尽")

	if !p.ModelCooling("u1", "model-a") {
		t.Fatal("model-a should be cooling on u1")
	}
	if p.ModelCooling("u1", "model-b") {
		t.Fatal("model-b should not be cooling on u1")
	}
	if got := p.PickExcludingModel(nil, "model-a"); got != nil {
		t.Fatalf("model-a should not pick u1, got %+v", got)
	}
	if got := p.PickExcludingModel(nil, "model-b"); got == nil || got.UID != "u1" {
		t.Fatalf("model-b should still pick u1, got %+v", got)
	}
	// 账号本身未进入整体冷却（面板/账号级 Pick 不受影响）。
	st, _ := p.Status("u1")
	if st.Cooling {
		t.Fatalf("account should not be account-level cooling: %+v", st)
	}
	if _, ok := st.ModelCooling["model-a"]; !ok {
		t.Fatalf("status should expose model cooling: %+v", st)
	}
}

func TestCooldownModelExpiresAndPersists(t *testing.T) {
	dir := t.TempDir()
	fp := filepath.Join(dir, "state.json")
	p := New(fp)
	p.Add(&auth.Auth{UID: "u1"})
	p.CooldownModel("u1", "model-a", CoolHard, time.Hour, "额度用尽")

	p2 := New(fp)
	p2.Add(&auth.Auth{UID: "u1"})
	if p2.PickExcludingModel(nil, "model-a") != nil {
		t.Fatal("model cooldown lost after reload")
	}
	if got := p2.PickExcludingModel(nil, "model-b"); got == nil || got.UID != "u1" {
		t.Fatalf("other model should stay available after reload, got %+v", got)
	}

	p3 := New("")
	p3.Add(&auth.Auth{UID: "u1"})
	p3.CooldownModel("u1", "model-a", CoolHard, time.Millisecond, "额度用尽")
	time.Sleep(5 * time.Millisecond)
	if p3.ModelCooling("u1", "model-a") {
		t.Fatal("model cooldown should expire")
	}
	if got := p3.PickExcludingModel(nil, "model-a"); got == nil || got.UID != "u1" {
		t.Fatalf("expired model cooldown should allow pick, got %+v", got)
	}
}

func TestReenableClearsModelCooldown(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.CooldownModel("u1", "model-a", CoolHard, time.Hour, "额度用尽")
	p.ReenableIfCredits("u1", 500)
	if p.ModelCooling("u1", "model-a") {
		t.Fatal("checkin reenable should clear model cooldowns")
	}
	if got := p.PickExcludingModel(nil, "model-a"); got == nil {
		t.Fatal("model-a should be available after reenable")
	}
}

func TestCooldownPersists(t *testing.T) {
	dir := t.TempDir()
	fp := filepath.Join(dir, "state.json")
	p := New(fp)
	p.Add(&auth.Auth{UID: "u1"})
	p.Cooldown("u1", CoolHard, time.Hour, "余额不足")
	p2 := New(fp)
	p2.Add(&auth.Auth{UID: "u1"})
	if p2.Pick() != nil {
		t.Fatal("cooldown lost after reload")
	}
	st, ok := p2.Status("u1")
	if !ok || st.Reason != "余额不足" {
		t.Errorf("status=%+v ok=%v", st, ok)
	}
}

func TestDisablePersists(t *testing.T) {
	dir := t.TempDir()
	fp := filepath.Join(dir, "state.json")
	p := New(fp)
	p.Add(&auth.Auth{UID: "u1"})
	p.Disable("u1", "12153 session dead")
	p2 := New(fp)
	p2.Add(&auth.Auth{UID: "u1"})
	if p2.Pick() != nil {
		t.Fatal("disabled account picked after reload")
	}
	st, _ := p2.Status("u1")
	if !st.Disabled || st.Reason != "12153 session dead" {
		t.Errorf("status=%+v", st)
	}
}

func TestReenableClearsDisabledAndPersists(t *testing.T) {
	dir := t.TempDir()
	fp := filepath.Join(dir, "state.json")
	p := New(fp)
	p.Add(&auth.Auth{UID: "u1"})
	p.CooldownModel("u1", "model-a", CoolHard, time.Hour, "余额不足")
	p.Disable("u1", "12153 session dead")
	p.Reenable("u1")

	st, ok := p.Status("u1")
	if !ok || st.Disabled || st.Cooling || st.Reason != "" {
		t.Fatalf("status after relogin = %+v ok=%v", st, ok)
	}
	if p.ModelCooling("u1", "model-a") {
		t.Fatal("relogin should clear model cooldowns")
	}
	if got := p.PickExcludingModel(nil, "model-a"); got == nil || got.UID != "u1" {
		t.Fatalf("relogged-in account should be pickable, got %+v", got)
	}

	// 重新加载后仍为可用（禁用状态已从 state.json 清除）。
	p2 := New(fp)
	p2.Add(&auth.Auth{UID: "u1"})
	if st2, _ := p2.Status("u1"); st2.Disabled {
		t.Fatalf("disabled flag persisted after relogin: %+v", st2)
	}
	if got := p2.Pick(); got == nil || got.UID != "u1" {
		t.Fatalf("relogged-in account should be pickable after reload, got %+v", got)
	}
}

func TestReenableIfCredits(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.Cooldown("u1", CoolHard, time.Hour, "余额不足")
	p.ReenableIfCredits("u1", 500)
	got := p.Pick()
	if got == nil || got.UID != "u1" {
		t.Fatalf("should reenable, pick=%+v", got)
	}
}

func TestReenableZeroCreditsKeepsCooling(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.Cooldown("u1", CoolHard, time.Hour, "余额不足")
	p.ReenableIfCredits("u1", 0)
	if p.Pick() != nil {
		t.Fatal("zero credits should stay cooling")
	}
}

func TestReenableDoesNotTouchDisabled(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.Disable("u1", "session dead")
	p.ReenableIfCredits("u1", 500)
	if p.Pick() != nil {
		t.Fatal("disabled must not auto-reenable")
	}
}

func TestNoteErrorThreshold(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	for i := 0; i < 2; i++ {
		p.NoteError("u1", 3, 10*time.Minute)
		if p.Pick() == nil {
			t.Fatalf("cooling too early at %d", i+1)
		}
	}
	p.NoteError("u1", 3, 10*time.Minute)
	if p.Pick() != nil {
		t.Fatal("threshold 3 should cool the account")
	}
}

func TestNoteSuccessResetsCounter(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.NoteError("u1", 3, time.Hour)
	p.NoteError("u1", 3, time.Hour)
	p.NoteSuccess("u1")
	p.NoteError("u1", 3, time.Hour)
	p.NoteError("u1", 3, time.Hour)
	if p.Pick() == nil {
		t.Fatal("success should reset error counter")
	}
}

// TestCooldownRateFixedNoEscalation：限流冷却必须是**固定短时长**，不做指数退避。
// 4011 存在网关级瞬时形态：几秒内所有账号一起被拒、1~3 分钟自行恢复；若按次数
// 退避到 5~30 分钟，上游早已恢复而池子还被冻着，客户端看到的就是「一直限流」。
// rateHits / lastRateAt 只用于统计与「最近是否被限流」的排序判断。
func TestCooldownRateFixedNoEscalation(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	d := 30 * time.Second
	for i := 0; i < 5; i++ {
		if got := p.CooldownRate("u1", d, "上游限流(4011)"); got != d {
			t.Fatalf("第 %d 次限流冷却=%s, 应固定为 %s", i+1, got, d)
		}
	}
	st, _ := p.Status("u1")
	if !st.Cooling || st.Reason != "上游限流(4011)" || st.RateHits != 5 {
		t.Fatalf("status=%+v", st)
	}
	if st.LastRateAt.IsZero() {
		t.Fatal("last_rate_at 应被记录")
	}
	if !st.RecentlyLimited(time.Now()) {
		t.Fatal("刚被限流应判定为 recently limited")
	}
	// 成功一次 → 计数清零，重新算干净账号。
	p.NoteSuccess("u1")
	if st, _ := p.Status("u1"); st.RateHits != 0 || st.RecentlyLimited(time.Now()) {
		t.Fatalf("成功后应视为干净账号，实际 %+v", st)
	}
	// 显式冷却（额度不足 / 重登）同样重置限流计数。
	p.CooldownRate("u1", d, "上游限流(4011)")
	p.Cooldown("u1", CoolHard, time.Hour, "余额/权益不足")
	if st, _ := p.Status("u1"); st.RateHits != 0 {
		t.Fatalf("显式冷却后应重置限流计数，实际 %+v", st)
	}
}

// TestRateHitDecayReleasesCleanPriority：限流记录只压制 RateHitDecay 窗口，
// 超过窗口无新限流即视为恢复，不该永久把账号排在候选之后。
func TestRateHitDecayReleasesCleanPriority(t *testing.T) {
	st := Status{RateHits: 3, LastRateAt: time.Now().Add(-RateHitDecay - time.Minute)}
	if st.RecentlyLimited(time.Now()) {
		t.Fatal("超出衰减窗口后不应再判定为 recently limited")
	}
	st.LastRateAt = time.Now()
	if !st.RecentlyLimited(time.Now()) {
		t.Fatal("窗口内应判定为 recently limited")
	}
	if (Status{RateHits: 0}).RecentlyLimited(time.Now()) {
		t.Fatal("rateHits=0 不应判定为 recently limited")
	}
	// 连击达阈值：超过 10 分钟衰减窗口后仍压制，但最多压制 RateHitStickyTTL，
	// 避免网关级瞬时 4011 把健康账号永久打入冷宫（实测 2380 被冤枉）。
	st = Status{RateHits: RateHitSticky, LastRateAt: time.Now().Add(-RateHitStickyTTL - time.Minute)}
	if st.RecentlyLimited(time.Now()) {
		t.Fatalf("连击标记超过 %s 后应释放", RateHitStickyTTL)
	}
	st = Status{RateHits: RateHitSticky, LastRateAt: time.Now().Add(-24 * time.Hour)}
	if st.RecentlyLimited(time.Now()) {
		t.Fatal("超过 StickyTTL 的旧连击不应永久压制")
	}
	st = Status{RateHits: RateHitSticky, LastRateAt: time.Now().Add(-time.Minute)}
	if !st.RecentlyLimited(time.Now()) {
		t.Fatalf("连击达 %d 且仍在 StickyTTL 内应判定为长期限流", RateHitSticky)
	}
	// 旧状态文件没有 last_rate_at：少量连击按已恢复处理，避免历史脏数据压着账号。
	if (Status{RateHits: 2}).RecentlyLimited(time.Now()) {
		t.Fatal("无 last_rate_at 的少量连击应按已恢复处理")
	}
}

// TestPickPrefersCleanAccountOverRateLimited：被上游限流过的账号即使冷却到期、
// 积分更多，也要排在"没被限流过"的账号后面（只在没有干净账号时才试探）。
func TestPickPrefersCleanAccountOverRateLimited(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.Add(&auth.Auth{UID: "u2"})
	p.SetCredits("u1", 1000)
	p.SetCredits("u2", 100)
	p.CooldownRate("u1", 5*time.Millisecond, "上游限流(4011)")
	time.Sleep(20 * time.Millisecond) // 冷却到期
	if got := p.Pick(); got == nil || got.UID != "u2" {
		t.Fatalf("pick=%+v want u2（u1 被限流过，应排后面）", got)
	}
	// 干净账号也没了（冷却中）→ 才回头试探被限流过的账号。
	p.Cooldown("u2", CoolSoft, time.Hour, "test")
	if got := p.Pick(); got == nil || got.UID != "u1" {
		t.Fatalf("pick=%+v want u1（无干净账号时才试探）", got)
	}
}

func TestList(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1", Nickname: "nick1"})
	p.Add(&auth.Auth{UID: "u2"})
	p.SetCredits("u1", 42)
	p.Cooldown("u2", CoolSoft, time.Minute, "429")
	list := p.List()
	if len(list) != 2 {
		t.Fatalf("list=%d", len(list))
	}
	var s1, s2 Status
	for _, s := range list {
		if s.UID == "u1" {
			s1 = s
		}
		if s.UID == "u2" {
			s2 = s
		}
	}
	if s1.Credits != 42 || s1.Nickname != "nick1" || s1.Disabled || s1.Cooling {
		t.Errorf("s1=%+v", s1)
	}
	if !s2.Cooling || s2.Reason != "429" {
		t.Errorf("s2=%+v", s2)
	}
}

func TestRemoveMissingFromDir(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.Add(&auth.Auth{UID: "u2"})
	p.SyncToDir([]*auth.Auth{{UID: "u2"}})
	// 注意：不能用 p.Pick().UID 断言。默认积分策略下两者 credits 都是 0，
	// 同分决胜看 UID，u1 被删后 u2 才成为唯一候选；但若切换策略则语义不同。
	// 这里只验证"u1 已被剔除"这一 SyncToDir 的职责。
	if _, ok := p.Status("u1"); ok {
		t.Fatal("u1 should not exist")
	}
	st, ok := p.Status("u2")
	if !ok {
		t.Fatal("u2 should exist")
	}
	if p.Pick() == nil || p.Pick().UID != st.UID {
		t.Fatal("剩余唯一账号应可被选中")
	}
}

func TestRecordCheckinAndRemove(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.RecordCheckin("u1", true, "ok")
	st, _ := p.Status("u1")
	if !st.LastCheckinOK || st.LastCheckinAt.IsZero() {
		t.Errorf("status=%+v", st)
	}
	p.Remove("u1")
	if _, ok := p.Status("u1"); ok {
		t.Error("account should be removed")
	}
}

func TestPausedSkipsPickAndPersists(t *testing.T) {
	fp := filepath.Join(t.TempDir(), "state.json")
	p := New(fp)
	p.Add(&auth.Auth{UID: "u1"})
	p.Add(&auth.Auth{UID: "u2"})
	p.SetCredits("u1", 1000)
	p.SetCredits("u2", 10)
	if !p.SetPaused("u1", true) {
		t.Fatal("SetPaused u1 failed")
	}
	if got := p.Pick(); got == nil || got.UID != "u2" {
		t.Fatalf("pick=%+v want u2（u1 停用应跳过）", got)
	}
	if st, _ := p.Status("u1"); !st.Paused {
		t.Fatalf("u1 应标记 paused: %+v", st)
	}

	// 重启后从 state.json 恢复 paused；加回凭证不应清除停用标记
	p2 := New(fp)
	p2.Add(&auth.Auth{UID: "u1"})
	p2.Add(&auth.Auth{UID: "u2"})
	p2.SetCredits("u1", 1000)
	p2.SetCredits("u2", 10)
	if got := p2.Pick(); got == nil || got.UID != "u2" {
		t.Fatalf("重启后 pick=%+v want u2", got)
	}

	p2.SetPaused("u1", false)
	if got := p2.Pick(); got == nil || got.UID != "u1" {
		t.Fatalf("恢复后 pick=%+v want u1", got)
	}
}

func TestNotifyUsedByRecordsCaller(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.NotifyUsedBy("u1", "sess-abc")
	st, ok := p.Status("u1")
	if !ok {
		t.Fatal("u1 missing")
	}
	if st.LastCaller != "sess-abc" {
		t.Fatalf("LastCaller=%q want sess-abc", st.LastCaller)
	}
	if st.LastUsedAt.IsZero() {
		t.Fatal("LastUsedAt not recorded")
	}
}
