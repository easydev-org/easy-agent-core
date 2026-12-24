package llm

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestBuildV4BodyWithImages(t *testing.T) {
	body, err := buildV4Body(ChatRequest{Model: "m", Messages: []Message{
		{Role: RoleUser, Content: "look", Images: []ImagePart{{MediaType: "image/png", Data: []byte{1, 2, 3}}}},
		{Role: RoleTool, ToolCallID: "tc1", Name: "image_read", Content: "image attached (image/png, 3 bytes)",
			Images: []ImagePart{{MediaType: "image/png", Data: []byte{4, 5, 6}}}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(body)
	s := string(raw)
	for _, want := range []string{`"type":"file"`, `"mediaType":"image/png"`, `"type":"content"`, `"type":"media"`} {
		if !strings.Contains(s, want) {
			t.Errorf("payload missing %s: %s", want, s)
		}
	}
}
