// easy-agent core. Embedded deployment by default: in-process NATS server
// with JetStream + embedded SQLite (pure Go, CGO=0). External NATS/Postgres
// can be selected later via flags.
package main

import (
	"context"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/easydev-org/easy-agent-core/arp"
	"github.com/easydev-org/easy-agent-core/internal/core"
	"github.com/easydev-org/easy-agent-core/internal/mq"
	"github.com/easydev-org/easy-agent-core/internal/store"
)

func main() {
	var (
		addr     = flag.String("addr", ":8080", "listen address")
		dataDir  = flag.String("data", envOr("EASY_AGENT_DATA", "./data"), "embedded data directory (sqlite + NATS JetStream + files)")
		dsn      = flag.String("dsn", envOr("DATABASE_URL", ""), "sqlite DSN (empty = <data>/easy-agent.db)")
		natsURL  = flag.String("nats", envOr("NATS_URL", ""), "external NATS URL (empty = start embedded nats-server)")
		natsPort = flag.Int("nats-port", 4222, "embedded NATS listen port")
		llmBase  = flag.String("llm-base", envOr("LLM_BASE_URL", ""), "AI SDK v4 gateway base URL")
		llmKey   = flag.String("llm-key", envOr("LLM_API_KEY", ""), "gateway api key")
		model    = flag.String("model", envOr("LLM_MODEL", ""), "default model")
		wsURL    = flag.String("workspace-url", envOr("WORKSPACE_URL", "http://127.0.0.1:8090"), "workspace resource URL")
		scan     = flag.Duration("scan", 2*time.Second, "queue scan interval")
		webuiDir = flag.String("webui-dir", envOr("WEBUI_DIR", ""), "web UI dist directory served at /webui/")
	)
	flag.Parse()
	// Lifetime: if started by the launcher, die (with the whole process group)
	// when the launcher exits.
	arp.WatchParentDeath()
	if *webuiDir != "" {
		_ = os.Setenv("WEBUI_DIR", *webuiDir)
	}
	ctx := context.Background()
	if err := os.MkdirAll(*dataDir, 0755); err != nil {
		slog.Error("data dir", "err", err)
		os.Exit(1)
	}
	// 1. Embedded SQLite (pure Go, CGO=0).
	dbPath := *dsn
	if dbPath == "" {
		dbPath = filepath.Join(*dataDir, "easy-agent.db")
	}
	db, err := store.Open(ctx, dbPath)
	if err != nil {
		slog.Error("open db", "err", err)
		os.Exit(1)
	}
	defer db.Close()
	if err := db.Migrate(ctx); err != nil {
		slog.Error("migrate", "err", err)
		os.Exit(1)
	}
	slog.Info("store: embedded sqlite", "path", dbPath)

	// 2. NATS: embedded nats-server with JetStream unless an external URL is given.
	url := *natsURL
	var stopNATS func()
	if url == "" {
		url, stopNATS, err = mq.EmbeddedNATS(filepath.Join(*dataDir, "nats"), "127.0.0.1", *natsPort)
		if err != nil {
			slog.Error("embedded nats", "err", err)
			os.Exit(1)
		}
		defer stopNATS()
		slog.Info("queue: embedded nats jetstream", "url", url)
	}
	q, err := mq.NewNATS(url)
	if err != nil {
		slog.Error("nats is required", "err", err)
		os.Exit(1)
	}
	pctx, pcancel := context.WithTimeout(ctx, 5*time.Second)
	if err := q.Ping(pctx); err != nil {
		slog.Error("nats ping failed", "err", err)
		os.Exit(1)
	}
	pcancel()
	defer q.Close()

	c := core.New(core.Config{LLMBaseURL: *llmBase, LLMAPIKey: *llmKey, Model: *model, WorkspaceURL: *wsURL, ScanEvery: *scan, FilesDir: filepath.Join(*dataDir, "files"), FilesURL: addrToURL(*addr), WebUIDir: *webuiDir}, db, q)
	c.Start()
	slog.Info("easy-agent listening", "addr", *addr)
	httpSrv := &http.Server{Addr: *addr, Handler: c.Handler()}
	go func() {
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Error("listen", "err", err)
			os.Exit(1)
		}
	}()
	// Graceful shutdown: stop accepting requests, stop the runtime (in-flight
	// turns keep their DB claim and are resumed on the next boot), then close
	// NATS/SQLite. Run the deferred closes explicitly so NATS is shut down
	// cleanly before the process exits.
	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	slog.Info("shutting down")
	sctx, scancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer scancel()
	_ = httpSrv.Shutdown(sctx)
	c.Stop()
	q.Close()
	if stopNATS != nil {
		stopNATS()
	}
	db.Close()
}

func addrToURL(addr string) string {
	if len(addr) > 0 && addr[0] == ':' {
		return "http://127.0.0.1" + addr
	}
	return "http://" + addr
}

func envOr(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}
