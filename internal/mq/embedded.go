package mq

import (
	"fmt"
	"os"
	"path/filepath"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
)

// EmbeddedNATS starts an in-process nats-server with JetStream file storage
// and returns its client URL. Development/embedded deployment only.
func EmbeddedNATS(storeDir, host string, port int) (string, func(), error) {
	if host == "" {
		host = "127.0.0.1"
	}
	if port == 0 {
		port = 4222
	}
	if storeDir == "" {
		storeDir = "./data/nats"
	}
	if err := os.MkdirAll(filepath.Join(storeDir, "jetstream"), 0755); err != nil {
		return "", nil, err
	}
	opts := &natsserver.Options{
		Host:      host,
		Port:      port,
		JetStream: true,
		StoreDir:  storeDir,
		NoSigs:    true,
		NoLog:     true,
	}
	ns, err := natsserver.NewServer(opts)
	if err != nil {
		return "", nil, err
	}
	go ns.Start()
	if !ns.ReadyForConnections(10 * time.Second) {
		ns.Shutdown()
		return "", nil, fmt.Errorf("embedded nats did not become ready")
	}
	url := fmt.Sprintf("nats://%s:%d", host, port)
	return url, ns.Shutdown, nil
}
