package upstream

import (
	"net/http"
	"strings"
	"testing"

	"github.com/rockswang/workbuddy-wild/internal/auth"
)

// fptr 返回 float64 指针，用于构造"明确的倍率值"（含 0 = 免费）。
func fptr(v float64) *float64 { return &v }

// TestParseCredits 锁定 WorkBuddy personal/models 的 credits 字符串倍率解析。
// 返回 *float64 表达三态：
//   - &0   = 真正的 0 倍率（免费，如 "x0.00 credits"）
//   - &N   = 正常倍率
//   - nil  = 上游没给 / 解析失败（未知），必须与"免费 0"严格区分
func TestParseCredits(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want *float64
	}{
		{"带 credits 后缀", "x0.11 credits", fptr(0.11)},
		{"无后缀", "x0.05", fptr(0.05)},
		{"带后缀两位小数", "x1.62 credits", fptr(1.62)},
		{"带后缀整数倍率", "x2.20 credits", fptr(2.20)},
		{"零倍率是明确值 0", "x0.00 credits", fptr(0)}, // ★ 不是 nil
		{"极小倍率", "x0.04 credits", fptr(0.04)},
		{"空字符串是未知", "", nil},
		{"仅空白是未知", "   ", nil},
		{"无 x 前缀的数字", "0.11", fptr(0.11)}, // 容错：上游若去掉 x 前缀仍应可解析
		{"非法文本是未知", "free", nil},
		{"负数不合法是未知", "x-0.5", nil},
		{"NaN 文本是未知", "xNaN", nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := parseCredits(c.in)
			if (got == nil) != (c.want == nil) {
				t.Errorf("parseCredits(%q)=%v want %v (nil/非nil 三态不符)", c.in, deref(got), deref(c.want))
				return
			}
			if got != nil && *got != *c.want {
				t.Errorf("parseCredits(%q)=%v want %v", c.in, *got, *c.want)
			}
		})
	}
}

// deref 仅用于错误信息展示：把 *float64 变成可打印值。
func deref(p *float64) any {
	if p == nil {
		return "<nil>"
	}
	return *p
}

// TestParseCreditsDistinguishesZeroFromUnknown 专门锁定"真 0 倍率"与
// "解析失败/未知"不可混为一谈（这是本分支要修的核心语义）。
func TestParseCreditsDistinguishesZeroFromUnknown(t *testing.T) {
	zero := parseCredits("x0.00 credits")
	if zero == nil || *zero != 0 {
		t.Fatalf("x0.00 应解析为明确的 0，实际=%v", deref(zero))
	}
	if got := parseCredits("free"); got != nil {
		t.Errorf("非法文本应返回 nil(未知)，实际=%v", deref(got))
	}
	if got := parseCredits(""); got != nil {
		t.Errorf("空字符串应返回 nil(未知)，实际=%v", deref(got))
	}
}

// TestFetchModelsPropagatesCredits 锁定 FetchModels 把 credits 解析进
// ModelInfo.CreditMultiplier，且不破坏 id/context_window/max_output_tokens。
func TestFetchModelsPropagatesCredits(t *testing.T) {
	body := `{"code":0,"data":{"models":[
		{"id":"glm-5.2","name":"GLM-5.2","maxInputTokens":131072,"maxOutputTokens":8192,"credits":"x0.79 credits"},
		{"id":"hy3-x","name":"Hy3","maxInputTokens":65536,"maxOutputTokens":4096,"credits":"x0.05"},
		{"id":"hy3","name":"Hy3","maxInputTokens":65536,"maxOutputTokens":4096,"credits":"x0.00 credits"},
		{"id":"auto","name":"Auto","maxInputTokens":256000,"maxOutputTokens":32000}
	],"agents":[{"name":"cli","models":["glm-5.2","hy3-x","hy3","auto"]}]}}`
	c := testClient(func(r *http.Request) (*http.Response, error) {
		if !strings.HasSuffix(r.URL.Path, "/console/enterprises/personal/models") {
			t.Errorf("wrong path: %s", r.URL.Path)
		}
		return jsonResp(200, body), nil
	})

	a := &auth.Auth{AccessToken: "at", UID: "u1", ExpiresAt: 9999999999}
	got, err := c.FetchModels(a)
	if err != nil {
		t.Fatalf("FetchModels: %v", err)
	}
	if len(got) != 4 {
		t.Fatalf("want 4 models, got %d", len(got))
	}
	byID := map[string]ModelInfo{}
	for _, m := range got {
		byID[m.ID] = m
	}
	assertMult := func(id string, want *float64) {
		t.Helper()
		got := byID[id].CreditMultiplier
		if (got == nil) != (want == nil) {
			t.Errorf("%s multiplier=%v want %v (nil/非nil 三态不符)", id, deref(got), deref(want))
			return
		}
		if got != nil && *got != *want {
			t.Errorf("%s multiplier=%v want %v", id, *got, *want)
		}
	}
	assertMult("glm-5.2", fptr(0.79))
	assertMult("hy3-x", fptr(0.05))
	assertMult("hy3", fptr(0)) // ★ 真 0 倍率，不是 nil
	assertMult("auto", nil)    // 上游没给 → 未知
	// 回归：原有字段不能被破坏
	if byID["glm-5.2"].ContextWindow != 131072 || byID["glm-5.2"].MaxTokens != 8192 {
		t.Errorf("原有字段被破坏: %+v", byID["glm-5.2"])
	}
}
