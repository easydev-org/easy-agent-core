package arp

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"strings"
)

// FileClient talks to the public file service (no auth; file code is the
// capability). It is the only external dependency besides NATS.
type FileClient struct {
	BaseURL string
	HTTP    *http.Client
}

func NewFileClient(baseURL string) *FileClient {
	return &FileClient{BaseURL: strings.TrimRight(baseURL, "/"), HTTP: http.DefaultClient}
}

// FileMeta is the metadata returned by upload/stat.
type FileMeta struct {
	Code      string `json:"code"`
	Size      int64  `json:"size"`
	SHA256    string `json:"sha256"`
	MediaType string `json:"media_type"`
	Name      string `json:"name"`
}

// Upload streams a file to POST /v1/files and returns its file code.
func (c *FileClient) Upload(ctx context.Context, name, mediaType string, r io.Reader) (FileMeta, error) {
	pr, pw := io.Pipe()
	mw := multipart.NewWriter(pw)
	go func() {
		_ = mw.WriteField("name", name)
		if mediaType != "" {
			_ = mw.WriteField("media_type", mediaType)
		}
		part, err := mw.CreateFormFile("file", name)
		if err != nil {
			_ = pw.CloseWithError(err)
			return
		}
		if _, err := io.Copy(part, r); err != nil {
			_ = pw.CloseWithError(err)
			return
		}
		_ = pw.CloseWithError(mw.Close())
	}()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL+"/v1/files", pr)
	if err != nil {
		return FileMeta{}, err
	}
	req.Header.Set("Content-Type", mw.FormDataContentType())
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return FileMeta{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
		return FileMeta{}, fmt.Errorf("file upload: %s: %s", resp.Status, strings.TrimSpace(string(b)))
	}
	var meta FileMeta
	if err := json.NewDecoder(resp.Body).Decode(&meta); err != nil {
		return FileMeta{}, err
	}
	return meta, nil
}

// Download opens GET /files/<code> and returns the body stream plus metadata.
func (c *FileClient) Download(ctx context.Context, code string) (io.ReadCloser, FileMeta, error) {
	code = strings.TrimPrefix(code, "file:")
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.BaseURL+"/files/"+code, nil)
	if err != nil {
		return nil, FileMeta{}, err
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, FileMeta{}, err
	}
	if resp.StatusCode >= 300 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
		_ = resp.Body.Close()
		return nil, FileMeta{}, fmt.Errorf("file download: %s: %s", resp.Status, strings.TrimSpace(string(b)))
	}
	meta := FileMeta{Code: code, Size: resp.ContentLength, MediaType: resp.Header.Get("Content-Type")}
	return resp.Body, meta, nil
}

// Stat returns file metadata from GET /v1/files/<code>.
func (c *FileClient) Stat(ctx context.Context, code string) (FileMeta, error) {
	code = strings.TrimPrefix(code, "file:")
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.BaseURL+"/v1/files/"+code, nil)
	if err != nil {
		return FileMeta{}, err
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return FileMeta{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return FileMeta{}, fmt.Errorf("file stat: %s", resp.Status)
	}
	var meta FileMeta
	if err := json.NewDecoder(resp.Body).Decode(&meta); err != nil {
		return FileMeta{}, err
	}
	return meta, nil
}
