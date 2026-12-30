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

// TestCooldownRateBackoffEscalates：限流冷却必须指数退避，否则被上游限流的账号
// 会每分钟被重新打一遍（实测 TraeWork 4011 静默 2 分钟仍不解封，固定 60s 冷却
// 只会让它一直撞限流）；成功一次即回到最短冷却。
func TestCooldownRateBackoffEscalates(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	base, max := 60*time.Second, 10*time.Minute
	want := []time.Duration{
		60 * time.Second,
		120 * time.Second,
		240 * time.Second,
		480 * time.Second,
		600 * time.Second, // 触顶
		600 * time.Second, // 保持上限
	}
	for i, w := range want {
		if got := p.CooldownRate("u1", base, max, "上游限流(4011)"); got != w {
			t.Fatalf("第 %d 次限流冷却=%s, 期望 %s", i+1, got, w)
		}
	}
	if st, _ := p.Status("u1"); !st.Cooling || st.Reason != "上游限流(4011)" || st.RateHits != len(want) {
		t.Fatalf("status=%+v", st)
	}
	p.NoteSuccess("u1")
	if got := p.CooldownRate("u1", base, max, "上游限流(4011)"); got != base {
		t.Fatalf("成功一次后退避应归零，实际 %s", got)
	}
	// 显式冷却（额度不足 / 重登）同样重置退避计数。
	p.Cooldown("u1", CoolHard, time.Hour, "余额/权益不足")
	if got := p.CooldownRate("u1", base, max, "上游限流(4011)"); got != base {
		t.Fatalf("显式冷却后应重置退避，实际 %s", got)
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
	p.CooldownRate("u1", 5*time.Millisecond, time.Minute, "上游限流(4011)")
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
