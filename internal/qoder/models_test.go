package qoder

import (
	"encoding/json"
	"testing"
)

// parseSceneModels 的 price_factor 探测：有字段→显式倍率；缺字段→Explicit=false；
// 显式 0 →免费（Priced && Rate==0）。绝不臆造数值。
func TestPricingFromSceneModels(t *testing.T) {
	resp := map[string]json.RawMessage{
		"chat": jsonMust(t, `[
			{"key":"k1","display_name":"Model One","enable":true,"price_factor":2.5},
			{"key":"k2","display_name":"Model Free","enable":true,"price_factor":0},
			{"key":"k3","display_name":"Model NoPrice","enable":true}
		]`),
	}
	ms, err := parseSceneModels(resp)
	if err != nil {
		t.Fatalf("parseSceneModels: %v", err)
	}
	if len(ms) != 3 {
		t.Fatalf("want 3 models, got %d", len(ms))
	}
	byKey := map[string]DynamicModel{}
	for _, m := range ms {
		byKey[m.Key] = m
	}

	p := pricingOf(byKey["k1"])
	if !p.Priced() || p.Rate != 2.5 {
		t.Errorf("k1: want Priced=true Rate=2.5, got Priced=%v Rate=%v", p.Priced(), p.Rate)
	}
	if p.Explicit != nil && !*p.Explicit {
		t.Errorf("k1: explicit rate should not be marked Explicit=false")
	}

	p = pricingOf(byKey["k2"])
	if !p.Free() {
		t.Errorf("k2: explicit zero should be Free, got Priced=%v Rate=%v", p.Priced(), p.Rate)
	}

	p = pricingOf(byKey["k3"])
	if p.Priced() {
		t.Errorf("k3: missing price_factor must not be Priced")
	}
	if p.Explicit == nil || *p.Explicit {
		t.Errorf("k3: missing price_factor must set Explicit=false, got %v", p.Explicit)
	}
	if p.Rate != 0 {
		t.Errorf("k3: Rate should stay at parsed zero value, got %v", p.Rate)
	}
}

func jsonMust(t *testing.T, s string) json.RawMessage {
	t.Helper()
	return json.RawMessage(s)
}
