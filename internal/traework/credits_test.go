package traework

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/rockswang/workbuddy-wild/internal/auth"
	"github.com/rockswang/workbuddy-wild/internal/provider"
)

// fptr 返回 float64 指针，用于构造"明确的倍率值"（含 0 = 免费）。
func fptr(v float64) *float64 { return &v }

func deref(p *float64) any {
	if p == nil {
		return "<nil>"
	}
	return *p
}

// assertMult 断言 *float64 三态相等（nil vs 值 必须严格区分）。
func assertMult(t *testing.T, id string, got, want *float64) {
	t.Helper()
	if (got == nil) != (want == nil) {
		t.Errorf("%s multiplier=%v want %v (nil/非nil 三态不符)", id, deref(got), deref(want))
		return
	}
	if got != nil && *got != *want {
		t.Errorf("%s multiplier=%v want %v", id, *got, *want)
	}
}

// TestParseConsumptionRate 锁定从 display_contact_config（内嵌 JSON 字符串）
// 解析出主倍率 consumption_rate.data.rate。
// 返回 *float64 表达三态：&0=真免费、&N=正常倍率、nil=上游没给/解析失败。
func TestParseConsumptionRate(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want *float64
	}{
		{"正常带倍率", `{"consumption_rate":{"enable":true,"data":{"rate":0.78}},"reasoning":{"enable":true}}`, fptr(0.78)},
		{"倍率 1.83", `{"consumption_rate":{"enable":true,"data":{"rate":1.83}}}`, fptr(1.83)},
		{"enable=false 仍取 rate", `{"consumption_rate":{"enable":false,"data":{"rate":0.2}}}`, fptr(0.2)},
		{"零倍率是明确值 0", `{"consumption_rate":{"enable":true,"data":{"rate":0}}}`, fptr(0)}, // ★ 不是 nil
		{"空字符串是未知", "", nil},
		{"合法 JSON 但无 consumption_rate", `{"multimodal":{"enable":true}}`, nil},
		{"consumption_rate 无 data", `{"consumption_rate":{"enable":true}}`, nil},
		{"data 无 rate", `{"consumption_rate":{"data":{"other":1}}}`, nil},
		{"非法 JSON 是未知", `not-a-json`, nil},
		{"rate 是字符串不合法", `{"consumption_rate":{"data":{"rate":"0.78"}}}`, nil},
		{"rate 为负不合法", `{"consumption_rate":{"data":{"rate":-0.5}}}`, nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			assertMult(t, c.name, parseConsumptionRate(c.in), c.want)
		})
	}
}

// TestParseConsumptionRateDistinguishesZeroFromUnknown 专门锁定"真 0 倍率"
// 与"解析失败/未知"不可混为一谈。
func TestParseConsumptionRateDistinguishesZeroFromUnknown(t *testing.T) {
	zero := parseConsumptionRate(`{"consumption_rate":{"data":{"rate":0}}}`)
	if zero == nil || *zero != 0 {
		t.Fatalf("rate=0 应解析为明确的 0，实际=%v", deref(zero))
	}
	if got := parseConsumptionRate(`not-a-json`); got != nil {
		t.Errorf("非法 JSON 应返回 nil(未知)，实际=%v", deref(got))
	}
}

// TestFetchModelsPropagatesCreditMultiplier 锁定 FetchModels 把
// display_contact_config 里的倍率填进 ModelInfo.CreditMultiplier。
// 覆盖：有倍率的真实模型、真 0 倍率模型、带折扣块的模型、无 consumption_rate 的自定义模型。
func TestFetchModelsPropagatesCreditMultiplier(t *testing.T) {
	// display_contact_config 是内嵌 JSON 字符串（注意下面四处转义）
	dcc1 := `{\"consumption_rate\":{\"enable\":true,\"data\":{\"rate\":0.78}},\"multimodal\":{\"enable\":true}}`
	dccZero := `{\"consumption_rate\":{\"enable\":true,\"data\":{\"rate\":0}}}`
	dcc2 := `{\"activity_discount\":{\"enable\":true,\"data\":{\"current\":{\"before_consumption_rate\":0.4,\"consumption_rate\":0.2,\"discount\":50}}},\"consumption_rate\":{\"enable\":true,\"data\":{\"rate\":0.2}}}`
	body := fmt.Sprintf(`{"config_info_list":[
		{"config_name":"glm-5.2","usage":"chat_completion","display_config":{"display_name":"GLM-5.2","model_capability":"reasoning_model","fee_model_level":2},"display_contact_config":"%s"},
		{"config_name":"free-model","usage":"chat_completion","display_config":{"display_name":"free","model_capability":"reasoning_model"},"display_contact_config":"%s"},
		{"config_name":"Doubao-Seed-2.1-Turbo","usage":"chat_completion","display_config":{"display_name":"Seed-2.1-Turbo","model_capability":"reasoning_model"},"display_contact_config":"%s"},
		{"config_name":"no-rate-model","usage":"chat_completion","display_config":{"display_name":"no rate","model_capability":"reasoning_model"},"display_contact_config":"{}"}
	]}`, dcc1, dccZero, dcc2)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, EpModels) {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write([]byte(body))
	}))
	defer srv.Close()

	c := New()
	c.HTTP = srv.Client()
	c.AgentHost = srv.URL

	got, err := c.FetchModels(&auth.Auth{AccessToken: "at"})
	if err != nil {
		t.Fatalf("FetchModels: %v", err)
	}
	byID := map[string]provider.ModelInfo{}
	for _, m := range got {
		byID[m.ID] = m
	}
	if len(byID) != 4 {
		t.Fatalf("want 4 distinct models, got %d: %v", len(byID), byID)
	}
	assertMult(t, "glm-5.2", byID["glm-5.2"].CreditMultiplier, fptr(0.78))
	assertMult(t, "free-model", byID["free-model"].CreditMultiplier, fptr(0)) // ★ 真 0，不是 nil
	assertMult(t, "Doubao-Seed-2.1-Turbo", byID["Doubao-Seed-2.1-Turbo"].CreditMultiplier, fptr(0.2))
	assertMult(t, "no-rate-model", byID["no-rate-model"].CreditMultiplier, nil) // 未知
	// 回归：原有字段不能被破坏
	if byID["glm-5.2"].Name != "GLM-5.2" {
		t.Errorf("display_name 丢失: %+v", byID["glm-5.2"])
	}
}
