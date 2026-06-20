package main

import (
	"flag"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/geoproxy/geoproxy/internal/backend"
	"github.com/geoproxy/geoproxy/internal/crdt"
	"github.com/geoproxy/geoproxy/internal/proxy"
	"github.com/geoproxy/geoproxy/internal/server"
	"github.com/geoproxy/geoproxy/internal/snapshot"
	syncpkg "github.com/geoproxy/geoproxy/internal/sync"
	"github.com/geoproxy/geoproxy/internal/wal"
	"go.uber.org/zap"
	"gopkg.in/yaml.v3"
)

type Config struct {
	Proxy struct {
		ListenAddr string `yaml:"listen_addr"`
		ReplicaID  string `yaml:"replica_id"`
		Region     string `yaml:"region"`
	} `yaml:"proxy"`
	Backend struct {
		// Mode: "standalone" | "cluster" | "sentinel" | "" (auto).
		Mode       string   `yaml:"mode"`
		Addresses  []string `yaml:"addresses"`
		Addr       string   `yaml:"addr"` // legacy single-endpoint, kept for back-compat
		MasterName string   `yaml:"master_name"`
		Password   string   `yaml:"password"`
		DB         int      `yaml:"db"`
		PoolSize   int      `yaml:"pool_size"`
	} `yaml:"backend"`
	WAL struct {
		Dir string `yaml:"dir"`
	} `yaml:"wal"`
	Meta struct {
		Path string `yaml:"path"`
	} `yaml:"meta"`
	Sync struct {
		ListenAddr string   `yaml:"listen_addr"`
		Peers      []string `yaml:"peers"`
		// TLS protects the cross-region replication channel. In
		// production this MUST be set: WAL entries (including the
		// timestamp/vclock/origin tuple that drives LWW) flow over
		// this RPC; on a plaintext link an active attacker can flip
		// the LWW winner and silently rewrite global state.
		TLS struct {
			// Empty CertFile disables TLS (development only).
			CertFile string `yaml:"cert_file"`
			KeyFile  string `yaml:"key_file"`
			// CAFile is the bundle that signed peer certs.
			CAFile string `yaml:"ca_file"`
			// RequireClientCert turns on mTLS on the server side.
			RequireClientCert bool `yaml:"require_client_cert"`
			// VerifyReplicaID makes the server cross-check the
			// Hello.ReplicaId against the peer cert's identity
			// (SPIFFE/URI/DNS SAN or CN). Without this, anyone in
			// the trust domain can impersonate any replica.
			VerifyReplicaID bool `yaml:"verify_replica_id"`
			// ServerName overrides SNI for outbound dials.
			ServerName string `yaml:"server_name"`
		} `yaml:"tls"`
	} `yaml:"sync"`
	Snapshot struct {
		Dir         string `yaml:"dir"`           // optional override; defaults to <wal.dir>/../snapshot
		IntervalSec int    `yaml:"interval_sec"`  // 0 -> disabled
	} `yaml:"snapshot"`
}

func main() {
	cfgPath := flag.String("config", "config/geoproxy.yaml", "path to config")
	flag.Parse()

	logger, _ := zap.NewProduction()
	defer logger.Sync()

	b, err := os.ReadFile(*cfgPath)
	if err != nil {
		log.Fatalf("read config: %v", err)
	}
	var cfg Config
	if err := yaml.Unmarshal(b, &cfg); err != nil {
		log.Fatalf("parse config: %v", err)
	}

	be := backend.New(backend.Config{
		Mode:       backend.Mode(cfg.Backend.Mode),
		Addrs:      cfg.Backend.Addresses,
		Addr:       cfg.Backend.Addr,
		MasterName: cfg.Backend.MasterName,
		Password:   cfg.Backend.Password,
		DB:         cfg.Backend.DB,
		PoolSize:   cfg.Backend.PoolSize,
	})
	defer be.Close()

	vs, err := crdt.OpenVClockStore(cfg.Meta.Path)
	if err != nil {
		log.Fatalf("open vclock store: %v", err)
	}
	defer vs.Close()

	w, err := wal.Open(wal.Options{Dir: cfg.WAL.Dir})
	if err != nil {
		log.Fatalf("open wal: %v", err)
	}
	defer w.Close()

	router := proxy.NewRouter()
	disp := proxy.NewDispatcher(cfg.Proxy.ReplicaID, be, router, vs, w)
	if err := disp.Restore(); err != nil {
		log.Fatalf("dispatcher restore: %v", err)
	}

	syncSrv := &syncpkg.Server{
		Local: cfg.Proxy.ReplicaID, Region: cfg.Proxy.Region,
		Dispatcher: disp, WAL: w, Logger: logger,
	}

	// Wire up TLS for the sync RPC. We resolve both the server-side
	// (*tls.Config) and the per-peer client-side configs once here.
	tlsFiles := syncpkg.TLSFiles{
		CertFile:          cfg.Sync.TLS.CertFile,
		KeyFile:           cfg.Sync.TLS.KeyFile,
		CAFile:            cfg.Sync.TLS.CAFile,
		RequireClientCert: cfg.Sync.TLS.RequireClientCert,
		ServerName:        cfg.Sync.TLS.ServerName,
		VerifyReplicaID:   cfg.Sync.TLS.VerifyReplicaID,
	}
	srvTLS, err := tlsFiles.BuildServerTLS()
	if err != nil {
		log.Fatalf("sync TLS (server): %v", err)
	}
	syncSrv.TLS = srvTLS
	syncSrv.VerifyReplicaID = tlsFiles.VerifyReplicaID
	if srvTLS == nil {
		logger.Warn("sync TLS disabled — plaintext peer transport (use only in development)")
	}
	cliTLS, err := tlsFiles.BuildClientTLS()
	if err != nil {
		log.Fatalf("sync TLS (client): %v", err)
	}

	// Snapshot manager: serves FullSync to far-behind peers AND drives
	// periodic WAL compaction. The compact frontier is the intersection
	// of (snapshot.seq_up_to, min peer ack) — see Manager.MaintainOnce.
	snapDir := cfg.Snapshot.Dir
	if snapDir == "" {
		snapDir = filepath.Join(filepath.Dir(cfg.WAL.Dir), "snapshot")
	}
	snapMgr, err := snapshot.Open(snapshot.Options{
		Dir: snapDir, Region: cfg.Proxy.Region, LocalReplica: cfg.Proxy.ReplicaID,
		Backend: be, VStore: vs, WAL: w,
	})
	if err != nil {
		log.Fatalf("open snapshot manager: %v", err)
	}
	syncSrv.Snapshotter = snapMgr
	if cfg.Snapshot.IntervalSec > 0 {
		stopSnap := snapMgr.Run(time.Duration(cfg.Snapshot.IntervalSec)*time.Second,
			func(err error) { logger.Warn("snapshot maintain failed", zap.Error(err)) })
		defer stopSnap()
	}

	if cfg.Sync.ListenAddr != "" {
		if err := syncSrv.Listen(cfg.Sync.ListenAddr); err != nil {
			log.Fatalf("sync listen: %v", err)
		}
		logger.Info("sync server listening", zap.String("addr", syncSrv.Addr()))
		defer syncSrv.Shutdown()
	}

	for _, peer := range cfg.Sync.Peers {
		link := syncpkg.NewPeerLink(syncpkg.PeerLinkConfig{
			LocalReplica: cfg.Proxy.ReplicaID, LocalRegion: cfg.Proxy.Region,
			RemoteAddr: peer, Logger: logger, Dispatcher: disp, WAL: w,
			TLS: cliTLS,
		})
		link.Start()
		defer link.Stop()
	}

	srv := &server.Server{Addr: cfg.Proxy.ListenAddr, Dispatcher: disp, Logger: logger}
	if err := srv.Listen(); err != nil {
		log.Fatalf("listen: %v", err)
	}
	logger.Info("geoproxy listening", zap.String("addr", srv.BoundAddr()))
	defer srv.Shutdown()

	// Wait for signal.
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	<-sig
	logger.Info("geoproxy shutting down")
}
