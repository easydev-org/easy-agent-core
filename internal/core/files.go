package core

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"

	"github.com/easydev-org/easy-agent-core/internal/store"
)

// Public file service (no auth; file code is the capability).
// Bytes live on local disk under <data>/files/<aa>/<bb>/<sha256>; metadata is
// in the files table. GET /files/<code> serves with Range/ETag via ServeContent.
type fileService struct {
	db  *store.Store
	dir string
}

func newFileService(db *store.Store, dir string) *fileService {
	_ = os.MkdirAll(dir, 0755)
	return &fileService{db: db, dir: dir}
}

func (f *fileService) handleUpload(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, 405, map[string]any{"error": "POST only"})
		return
	}
	var name, mediaType string
	var data []byte
	ct := r.Header.Get("Content-Type")
	if strings.HasPrefix(ct, "multipart/") {
		if err := r.ParseMultipartForm(64 << 20); err != nil {
			writeJSON(w, 400, map[string]any{"error": "bad multipart: " + err.Error()})
			return
		}
		name = r.FormValue("name")
		mediaType = r.FormValue("media_type")
		file, hdr, err := r.FormFile("file")
		if err != nil {
			writeJSON(w, 400, map[string]any{"error": "missing file part: " + err.Error()})
			return
		}
		defer file.Close()
		if name == "" {
			name = hdr.Filename
		}
		data, err = io.ReadAll(io.LimitReader(file, 256<<20))
		if err != nil {
			writeJSON(w, 500, map[string]any{"error": err.Error()})
			return
		}
	} else {
		name = r.URL.Query().Get("name")
		mediaType = r.Header.Get("Content-Type")
		var err error
		data, err = io.ReadAll(io.LimitReader(r.Body, 256<<20))
		if err != nil {
			writeJSON(w, 500, map[string]any{"error": err.Error()})
			return
		}
	}
	if mediaType == "" || mediaType == "application/octet-stream" {
		mediaType = http.DetectContentType(data)
	}
	if name == "" {
		name = "file"
	}
	sum := sha256.Sum256(data)
	sha := hex.EncodeToString(sum[:])
	rel := filepath.Join(sha[:2], sha[2:4], sha)
	full := filepath.Join(f.dir, rel)
	_ = os.MkdirAll(filepath.Dir(full), 0755)
	if _, err := os.Stat(full); errors.Is(err, os.ErrNotExist) {
		tmp := full + ".tmp"
		if err := os.WriteFile(tmp, data, 0644); err != nil {
			writeJSON(w, 500, map[string]any{"error": err.Error()})
			return
		}
		_ = os.Rename(tmp, full)
	}
	code := newID16()
	meta := store.FileMeta{Code: code, Name: name, MediaType: mediaType, Size: int64(len(data)), SHA256: sha, RelPath: rel}
	if err := f.db.PutFile(r.Context(), meta); err != nil {
		writeJSON(w, 500, map[string]any{"error": err.Error()})
		return
	}
	writeJSON(w, 200, map[string]any{"code": code, "file_id": code, "name": name, "media_type": mediaType,
		"size": len(data), "sha256": sha, "file": "file:" + code})
}

func (f *fileService) handleMeta(w http.ResponseWriter, r *http.Request) {
	code := strings.TrimPrefix(r.URL.Path, "/v1/files/")
	if code == "" || code == "/" {
		if r.Method == http.MethodGet {
			list, err := f.db.ListFiles(r.Context())
			if err != nil {
				writeJSON(w, 500, map[string]any{"error": err.Error()})
				return
			}
			if list == nil {
				list = []store.FileMeta{}
			}
			writeJSON(w, 200, list)
			return
		}
		writeJSON(w, 404, map[string]any{"error": "not found"})
		return
	}
	if r.Method == http.MethodDelete {
		_ = f.db.DeleteFile(r.Context(), code)
		writeJSON(w, 200, map[string]any{"ok": true})
		return
	}
	m, err := f.db.GetFile(r.Context(), code)
	if errors.Is(err, store.ErrNotFound) {
		writeJSON(w, 404, map[string]any{"error": "file not found"})
		return
	}
	if err != nil {
		writeJSON(w, 500, map[string]any{"error": err.Error()})
		return
	}
	writeJSON(w, 200, m)
}

func (f *fileService) handleContent(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		writeJSON(w, 405, map[string]any{"error": "GET only"})
		return
	}
	code := strings.TrimPrefix(r.URL.Path, "/files/")
	if code == "" || strings.Contains(code, "/") {
		writeJSON(w, 404, map[string]any{"error": "file not found"})
		return
	}
	m, err := f.db.GetFile(r.Context(), code)
	if errors.Is(err, store.ErrNotFound) {
		writeJSON(w, 404, map[string]any{"error": "file not found"})
		return
	}
	if err != nil {
		writeJSON(w, 500, map[string]any{"error": err.Error()})
		return
	}
	fp := filepath.Join(f.dir, m.RelPath)
	file, err := os.Open(fp)
	if err != nil {
		writeJSON(w, 404, map[string]any{"error": "content missing"})
		return
	}
	defer file.Close()
	if m.MediaType != "" {
		w.Header().Set("Content-Type", m.MediaType)
	}
	w.Header().Set("ETag", `"`+m.SHA256+`"`)
	w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
	http.ServeContent(w, r, m.Name, fileModTime(fp), file)
}

func fileModTime(p string) (t timeType) {
	if st, err := os.Stat(p); err == nil {
		return st.ModTime()
	}
	return
}
