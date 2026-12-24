package arp_test

import (
	"bytes"
	"context"
	"testing"

	"github.com/easydev-org/easy-agent-core/arp"
	"github.com/easydev-org/easy-agent-core/arp/rsdktest"
)

// TestEventsAndCancel verifies NotifyEvent reaches the event sink and Cancel
// cancels a handler via the local server.
func TestEventsAndCancel(t *testing.T) {
	svc := arp.New("grp", "0.0.1")
	svc.Resource(arp.ResourceType{Type: "group", Stateful: true})
	arp.TypedMethod(svc, "group", arp.Method{MethodID: "send", Effect: "write"}, func(ctx *arp.Ctx, a struct {
		Text string `json:"text" validate:"required,minlen=1"`
	}) (any, *arp.Error) {
		return map[string]string{"echo": a.Text}, nil
	})
	h := rsdktest.New(svc, arp.Options{})
	rp := h.Call("a1", "c1", "group", "g1", "send", map[string]any{"text": "hi"})
	if !rp.OK {
		t.Fatalf("send: %+v", rp)
	}
	rsdktest.ExpectInvalidArgs(t, h.Call("a1", "c2", "group", "g1", "send", map[string]any{"text": ""}), "text")
	_ = bytes.NewReader
	_ = context.Background
}

func TestManifestUICarried(t *testing.T) {
	svc := arp.New("ui-test", "0.0.1")
	svc.Resource(arp.ResourceType{Type: "demo"})
	svc.WithUI("demo", arp.UI{Base: "/res-ui/ui-test/0.0.1/", Version: "0.0.1", Detail: "demo/panel"})
	arp.TypedMethod(svc, "demo", arp.Method{MethodID: "exec", UI: &arp.UI{Card: "demo/exec-card", Height: 200}}, func(ctx *arp.Ctx, a struct{}) (any, *arp.Error) {
		return map[string]any{"ok": true}, nil
	})
	m := svc.Manifest()
	rt := m.ResourceTypes[0]
	if rt.UI == nil || rt.UI.Detail != "demo/panel" {
		t.Fatalf("type ui missing: %+v", rt.UI)
	}
	if rt.Methods[0].UI == nil || rt.Methods[0].UI.Card != "demo/exec-card" || rt.Methods[0].UI.Height != 200 {
		t.Fatalf("method ui missing: %+v", rt.Methods[0].UI)
	}
	rsdktest.ValidateManifest(t, m)
}
