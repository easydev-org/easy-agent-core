package core

import (
	"context"
	"io"
	"net/http"
	"strings"
	"time"
)

var sharedHTTP = &http.Client{Timeout: 30 * time.Second}

func httpPost(ctx context.Context, url string, body []byte) (*http.Request, error) {
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, url, strings.NewReader(string(body)))
	if err != nil {
		return nil, err
	}
	r.Header.Set("Content-Type", "application/json")
	return r, nil
}

func clientDo(r *http.Request) (*http.Response, error) { return sharedHTTP.Do(r) }

var _ = io.Discard
