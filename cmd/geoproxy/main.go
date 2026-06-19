package main

import (
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/geoproxy/geoproxy/internal/backend"
	"github.com/geoproxy/geoproxy/internal/crdt"
	"github.com/geoproxy/geoproxy/internal/proxy"
	syncpkg "github.com/geoproxy/geoproxy/internal/sync"
	"github.com/geoproxy/geoproxy/internal/server"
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
	} `yaml:"sync"`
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

	syncSrv := &syncpkg.Server{
		Local: cfg.Proxy.ReplicaID, Region: cfg.Proxy.Region,
		Dispatcher: disp, WAL: w, Logger: logger,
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
