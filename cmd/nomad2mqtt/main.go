package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"nomad2mqtt/internal/config"
	"nomad2mqtt/internal/consul"
	"nomad2mqtt/internal/engine"
	"nomad2mqtt/internal/health"
	"nomad2mqtt/internal/mqtt"
	"nomad2mqtt/internal/nomad"
)

type statusProvider struct {
	nomadClient   *nomad.Client
	consulWatcher *consul.Watcher
	consulEnabled bool
	mqttPub       *mqtt.Publisher
	eng           *engine.Engine
}

func (s statusProvider) NomadConnected() bool   { return s.nomadClient.Connected() }
func (s statusProvider) LastNomadIndex() uint64 { return s.nomadClient.LastIndex() }
func (s statusProvider) ConsulEnabled() bool    { return s.consulEnabled }
func (s statusProvider) ConsulConnected() bool {
	if s.consulWatcher == nil {
		return false
	}
	return s.consulWatcher.Connected()
}
func (s statusProvider) LastConsulIndex() uint64 {
	if s.consulWatcher == nil {
		return 0
	}
	return s.consulWatcher.LastIndex()
}
func (s statusProvider) MQTTConnected() bool                 { return s.mqttPub.Connected() }
func (s statusProvider) EngineStatus() engine.StatusSnapshot { return s.eng.Status() }

func main() {
	defaultCfgPath := os.Getenv("NOMAD2MQTT_CONFIG")
	if defaultCfgPath == "" {
		defaultCfgPath = "config.yaml"
	}
	configPath := flag.String("config", defaultCfgPath, "Path to YAML configuration file")
	flag.Parse()

	cfg, err := config.Load(*configPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to load config: %v\n", err)
		os.Exit(1)
	}

	logger := initLogger(cfg.Logging)
	logger.Info("starting nomad2mqtt",
		"nomad_addr", cfg.Nomad.Addr,
		"consul_enabled", cfg.Consul.Enabled,
		"mqtt_broker", cfg.MQTT.Broker,
		"listen_addr", cfg.Server.ListenAddr,
	)

	var eng *engine.Engine
	pub, err := mqtt.NewPublisher(cfg.MQTT, cfg.Alerts.TextTopic, func() {
		if eng != nil {
			eng.ResyncState()
		}
	}, logger)
	if err != nil {
		logger.Error("failed to initialize mqtt publisher", "err", err)
		os.Exit(1)
	}

	eng = engine.New(cfg.Alerts, engine.RealClock{}, pub, logger)
	nomadClient := nomad.NewClient(cfg.Nomad, logger)

	var consulWatcher *consul.Watcher
	if cfg.Consul.Enabled {
		consulWatcher = consul.NewWatcher(cfg.Consul, logger)
	}

	healthSrv := health.NewServer(cfg.Server.ListenAddr, statusProvider{
		nomadClient:   nomadClient,
		consulWatcher: consulWatcher,
		consulEnabled: cfg.Consul.Enabled,
		mqttPub:       pub,
		eng:           eng,
	}, logger)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		pub.Start(ctx)
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		nomadClient.Run(ctx, eng)
	}()

	if consulWatcher != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			consulWatcher.Run(ctx, eng)
		}()
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(5 * time.Minute)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				eng.Prune()
			}
		}
	}()

	go func() {
		if err := healthSrv.Start(); err != nil {
			logger.Error("http health server failed", "err", err)
		}
	}()

	<-ctx.Done()
	logger.Info("shutting down nomad2mqtt")

	eng.Close()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := healthSrv.Shutdown(shutdownCtx); err != nil {
		logger.Warn("http server shutdown error", "err", err)
	}
	pub.Shutdown(shutdownCtx)
	wg.Wait()
	logger.Info("shutdown complete")
}

func initLogger(cfg config.LoggingConfig) *slog.Logger {
	var level slog.Level
	switch strings.ToLower(cfg.Level) {
	case "debug":
		level = slog.LevelDebug
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		level = slog.LevelInfo
	}
	opts := &slog.HandlerOptions{Level: level}
	if strings.EqualFold(cfg.Format, "json") {
		return slog.New(slog.NewJSONHandler(os.Stdout, opts))
	}
	return slog.New(slog.NewTextHandler(os.Stdout, opts))
}

