package core

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"

	"github.com/easydev-org/easy-agent-core/internal/llm"
	"github.com/easydev-org/easy-agent-core/internal/store"
)

// sniffImage reports whether data is a supported raster image, returning its
// media type (sniffed from the bytes, not trusted from headers).
func sniffImage(data []byte) (string, bool) {
	if len(data) == 0 {
		return "", false
	}
	mt := http.DetectContentType(data)
	switch {
	case strings.HasPrefix(mt, "image/") && mt != "image/svg+xml":
		return mt, true
	case len(data) > 3 && data[0] == 0x89 && data[1] == 'P' && data[2] == 'N' && data[3] == 'G':
		return "image/png", true
	case len(data) > 3 && data[0] == 0xFF && data[1] == 0xD8 && data[2] == 0xFF:
		return "image/jpeg", true
	case len(data) > 6 && string(data[:4]) == "GIF8":
		return "image/gif", true
	case len(data) > 12 && string(data[:4]) == "RIFF" && string(data[8:12]) == "WEBP":
		return "image/webp", true
	case len(data) > 2 && data[0] == 'B' && data[1] == 'M':
		return "image/bmp", true
	}
	return mt, false
}

// loadFileBytes fetches file content by code (local file service first, then
// the public HTTP file API). Never reads arbitrary paths.
func (c *Core) loadFileBytes(ctx context.Context, code string) ([]byte, string, error) {
	code = strings.TrimPrefix(code, "file:")
	if code == "" || strings.ContainsAny(code, "/\\:?# ") {
		return nil, "", fmt.Errorf("invalid file code %q", code)
	}
	if c.files != nil {
		if meta, err := c.db.GetFile(ctx, code); err == nil {
			data, rerr := os.ReadFile(filepath.Join(c.files.dir, meta.RelPath))
			if rerr != nil {
				return nil, "", rerr
			}
			return data, meta.MediaType, nil
		}
	}
	base := c.cfg.FilesURL
	if base == "" {
		base = "http://127.0.0.1:8080"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(base, "/")+"/files/"+code, nil)
	if err != nil {
		return nil, "", err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return nil, "", fmt.Errorf("file service returned %s (unknown file code %q)", resp.Status, code)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, 32<<20))
	if err != nil {
		return nil, "", err
	}
	return data, resp.Header.Get("Content-Type"), nil
}

// readImageFromFile is used when replaying the chain: a user/image message
// carries image_file so the model gets the image bytes again.
func readImageFromFile(code string) (*llm.ImagePart, error) {
	code = strings.TrimPrefix(code, "file:")
	base := os.Getenv("FILES_URL")
	if base == "" {
		base = "http://127.0.0.1:8080"
	}
	resp, err := http.Get(strings.TrimRight(base, "/") + "/files/" + code)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("status %s", resp.Status)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, 32<<20))
	if err != nil {
		return nil, err
	}
	mt, ok := sniffImage(data)
	if !ok {
		return nil, fmt.Errorf("not an image")
	}
	return &llm.ImagePart{MediaType: mt, Data: data}, nil
}

// runImageReadTool implements the image_read native tool (mirrors opencode's
// read tool for images). It is fully SYNCHRONOUS: no inbox message is sent.
//   - only accepts a file code (no paths/URLs);
//   - loads bytes from the shared (public) file service by code;
//   - sniffs the content: if it is NOT an image (png/jpeg/gif/webp/bmp) it
//     returns an error result and nothing is attached;
//   - if it IS an image: the tool result is a small acknowledgement and the
//     image bytes are attached directly to the tool-result message of the
//     CURRENT turn (llm.Message.Images), so the model sees the image on its
//     very next step without any inbox round-trip. The bytes are not stored
//     in the message chain; later turns re-attach them from the same file code
//     if referenced.
func (c *Core) runImageReadTool(ctx context.Context, agentID string, args map[string]any) (string, *llm.ImagePart) {
	raw, _ := args["file_code"].(string)
	code := strings.TrimSpace(strings.TrimPrefix(raw, "file:"))
	if code == "" {
		return "image_read failed: file_code is required (pass a file code, not a path or URL)", nil
	}
	if strings.ContainsAny(code, "/\\:?# ") {
		return "image_read failed: only a file code is accepted; paths/URLs are not allowed", nil
	}
	data, _, err := c.loadFileBytes(ctx, code)
	if err != nil {
		return "image_read failed: " + err.Error(), nil
	}
	mt, ok := sniffImage(data)
	if !ok {
		return fmt.Sprintf("image_read failed: file %s is not an image (detected %q); only png/jpeg/gif/webp/bmp are supported", code, mt), nil
	}
	// Enforce opencode-like size limits: max 2000x2000, max 5 MiB base64;
	// oversized images are downscaled and re-encoded before attaching.
	origLen := len(data)
	if norm, nmt, resized := normalizeImage(data); resized && nmt != "" {
		data, mt = norm, nmt
	}
	_ = origLen
	// Visible record in the chain (no inbox): the image attachment is noted so
	// history shows it; replay re-loads bytes from the file code.
	body, _ := json.Marshal(map[string]any{
		"text":       fmt.Sprintf("[image attached] file:%s (%s, %d bytes)", code, mt, len(data)),
		"image_file": code, "file": "file:" + code, "media_type": mt, "size": len(data),
	})
	_, _ = c.db.AppendMessage(ctx, store.Message{AgentID: agentID, Role: "user", Content: body})
	return fmt.Sprintf("ack: image attached (file:%s, %s, %d bytes)", code, mt, len(data)), &llm.ImagePart{MediaType: mt, Data: data}
}
