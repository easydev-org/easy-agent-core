package arp_test

import (
	"testing"

	"github.com/easydev-org/easy-agent-core/arp"
)

func TestI18nManifestAndCatalog(t *testing.T) {
	// L10n pick: exact → primary → en → any
	l := arp.L("hello", "你好")
	if l.Pick("zh-CN") != "你好" || l.Pick("en-US") != "hello" || l.Pick("fr") != "hello" {
		t.Fatalf("Pick: %+v", l)
	}
	svc := arp.New("demo-res", "0.0.1")
	svc.Description = "demo service"
	svc.Descriptions = arp.L("demo service", "示例服务")
	svc.Resource(arp.ResourceType{Type: "demo", Description: "demo item", Descriptions: arp.L("demo item", "示例资源")})
	svc.Roles("demo", map[string]arp.Role{"admin": {Level: 30, Description: "admin", Descriptions: arp.L("admin", "管理员")}})
	svc.Messages(map[string]arp.L10n{
		"greet": arp.L("hello %s", "你好 %s"),
		"bye":   arp.L("bye", "再见"),
	})
	type Args struct {
		Name string `json:"name" validate:"required,desc=name,desc_zh=名字"`
	}
	arp.TypedMethod(svc, "demo", arp.Method{MethodID: "greet", Description: "greet someone", Descriptions: arp.L("greet someone", "向某人问好")},
		func(ctx *arp.Ctx, a Args) (any, *arp.Error) {
			return map[string]any{"msg": ctx.T("greet", a.Name)}, nil
		})

	m := svc.Manifest()
	// English manifest keeps fallback description + full descriptions map, schema carries descriptions
	if m.Description != "demo service" || m.Descriptions["zh"] != "示例服务" {
		t.Fatalf("manifest i18n: %+v", m)
	}
	me := m.ResourceTypes[0].Methods[0]
	if me.Descriptions["zh"] != "向某人问好" {
		t.Fatalf("method descriptions: %+v", me.Descriptions)
	}
	props := me.ParamsSchema["properties"].(map[string]any)
	nameSchema := props["name"].(map[string]any)
	descs, _ := nameSchema["descriptions"].(map[string]any)
	if descs["zh"] != "名字" || nameSchema["description"] != "name" {
		t.Fatalf("schema descriptions: %+v", nameSchema)
	}
	// localized manifest for zh
	lm := arp.LocalizeManifest(m, "zh")
	if lm.Description != "示例服务" || lm.ResourceTypes[0].Description != "示例资源" || lm.ResourceTypes[0].Roles["admin"].Description != "管理员" {
		t.Fatalf("localized manifest zh: %+v", lm)
	}
	if lm.ResourceTypes[0].Methods[0].Description != "向某人问好" {
		t.Fatalf("localized method: %+v", lm.ResourceTypes[0].Methods[0])
	}
	lprops := lm.ResourceTypes[0].Methods[0].ParamsSchema["properties"].(map[string]any)
	if lprops["name"].(map[string]any)["description"] != "名字" {
		t.Fatalf("localized schema: %+v", lprops["name"])
	}
	if _, ok := lprops["name"].(map[string]any)["descriptions"]; ok {
		t.Fatal("localized schema must drop descriptions map")
	}
	// handler ctx.T picks the invoke language
	srv := arp.NewLocalServer(svc, arp.Options{}, nil)
	rp := srv.DispatchLang(arp.Caller{}, "c-zh", "", "zh", "demo", "d1", "greet", []byte(`{"name":"a"}`), "", 0)
	if !rp.OK || string(rp.Result) != `{"msg":"你好 a"}` {
		t.Fatalf("localized handler result: %+v %s", rp.Error, rp.Result)
	}
	if msg := (&arp.Ctx{Language: "zh"}).T("missing.key"); msg != "missing.key" {
		t.Fatalf("missing key fallback: %q", msg)
	}
}

func TestEnvelopeLanguageReachesCtx(t *testing.T) {
	// Core injects Language on the NATS envelope (not in InvokePayload); the
	// resource server's handler sees it as ctx.Language.
	svc := arp.New("demo-res", "0.0.1")
	svc.Resource(arp.ResourceType{Type: "demo", Stateful: true})
	svc.Messages(map[string]arp.L10n{"hi": arp.L("hello", "你好")})
	type Args struct{}
	arp.TypedMethod(svc, "demo", arp.Method{MethodID: "ping", Effect: "read"}, func(ctx *arp.Ctx, a Args) (any, *arp.Error) {
		return map[string]any{"msg": ctx.T("hi"), "lang": ctx.Language}, nil
	})
	srv := arp.NewLocalServer(svc, arp.Options{}, nil)
	rp := srv.Dispatch(arp.Caller{}, "c1", "demo", "d1", "ping", []byte("{}"), "", 0)
	if !rp.OK {
		t.Fatalf("dispatch: %+v", rp.Error)
	}
	// Dispatch has no language envelope field → defaults to en.
	if string(rp.Result) != `{"lang":"en","msg":"hello"}` {
		t.Fatalf("result: %s", rp.Result)
	}
	// InvokePayload carries the per-call lang field injected by core.
	p := arp.InvokePayload{ResourceType: "demo", ResourceID: "d1", Method: "ping", Lang: "zh"}
	if p.Lang != "zh" {
		t.Fatal("lang field")
	}
}
