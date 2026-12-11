package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"keyraft/internal/catalog"
	"keyraft/internal/delivery"
	"keyraft/internal/httpapi"
	"keyraft/internal/migrate"
	"keyraft/internal/physical"
	"keyraft/internal/registry"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	if err := run(ctx, logger, os.Args[1:]); err != nil {
		logger.Error("keyraft stopped", "error", err)
		os.Exit(1)
	}
}

type config struct {
	Role      string
	SourceURL string
	TargetURL string
	BrokerURL string
	Queue     string
	Address   string
	Token     string
}

func env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func settings(args []string) (config, error) {
	if len(args) != 1 {
		return config{}, fmt.Errorf("usage: keyraft {init|serve|publish|consume|ready}")
	}
	c := config{Role: args[0], SourceURL: os.Getenv("KEYRAFT_A_DSN"), TargetURL: os.Getenv("KEYRAFT_B_DSN"),
		BrokerURL: os.Getenv("KEYRAFT_AMQP"), Queue: env("KEYRAFT_QUEUE", "keyraft.projection"),
		Address: env("KEYRAFT_LISTEN", ":8080"), Token: os.Getenv("KEYRAFT_OPERATOR_TOKEN")}
	switch c.Role {
	case "ready":
		return c, nil
	case "serve":
		if len(c.Token) < 12 {
			return config{}, fmt.Errorf("KEYRAFT_OPERATOR_TOKEN must have at least 12 characters")
		}
	case "init", "consume", "publish":
	default:
		return config{}, fmt.Errorf("unknown role %q", c.Role)
	}
	if c.SourceURL == "" || c.TargetURL == "" || c.BrokerURL == "" {
		return config{}, fmt.Errorf("set KEYRAFT_A_DSN, KEYRAFT_B_DSN and KEYRAFT_AMQP")
	}
	if c.SourceURL == c.TargetURL {
		return config{}, fmt.Errorf("catalog and destination must use independent database instances")
	}
	return c, nil
}

func openPool(ctx context.Context, url, role string) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("invalid PostgreSQL configuration for %s", role)
	}
	cfg.ConnConfig.ConnectTimeout = 4 * time.Second
	cfg.ConnConfig.RuntimeParams["application_name"] = "keyraft-" + role
	cfg.ConnConfig.RuntimeParams["statement_timeout"] = "9000"
	cfg.ConnConfig.RuntimeParams["lock_timeout"] = "8500"
	cfg.ConnConfig.RuntimeParams["idle_in_transaction_session_timeout"] = "12000"
	cfg.MaxConns = 12
	cfg.MinConns = 1
	cfg.MaxConnIdleTime = 2 * time.Minute
	return pgxpool.NewWithConfig(ctx, cfg)
}

func run(ctx context.Context, log *slog.Logger, args []string) error {
	c, err := settings(args)
	if err != nil {
		return err
	}
	if c.Role == "ready" {
		return checkHTTP(ctx, c.Address)
	}
	a, err := openPool(ctx, c.SourceURL, c.Role+"-a")
	if err != nil {
		return err
	}
	defer a.Close()
	b, err := openPool(ctx, c.TargetURL, c.Role+"-b")
	if err != nil {
		return err
	}
	defer b.Close()
	stores := physical.Store{A: a, B: b}
	control := catalog.Store{Pool: a}
	broker := delivery.Broker{URL: c.BrokerURL, Queue: c.Queue}
	switch c.Role {
	case "init":
		setup, cancel := context.WithTimeout(ctx, 45*time.Second)
		defer cancel()
		if err := stores.Init(setup); err != nil {
			return err
		}
		if err := control.Init(setup); err != nil {
			return err
		}
		if err := broker.Init(setup); err != nil {
			return fmt.Errorf("initialize broker: %w", err)
		}
		log.Info("catalog, placement stores and projection queue initialized")
		return nil
	case "serve":
		reg := registry.Service{Catalog: control, Physical: stores}
		api := httpapi.Server{Registry: reg,
			Migration: migrate.Service{Catalog: control, Physical: stores}, Broker: broker,
			AdminToken: c.Token, Log: log, RequestTimeout: 9 * time.Second}
		collector := registry.LeaseCollector{Service: reg, Interval: 30 * time.Second,
			Budget: 4 * time.Second, Page: 200, MaxPages: 4, Log: log}
		go func() {
			if err := collector.Run(ctx); err != nil {
				log.Error("lease collector stopped", "error", err)
			}
		}()
		drainer := registry.MirrorDrainer{Service: reg, Interval: 250 * time.Millisecond, Batch: 256, Log: log}
		go func() {
			if err := drainer.Run(ctx); err != nil {
				log.Error("mirror drainer stopped", "error", err)
			}
		}()
		return serve(ctx, log, c.Address, api.Handler())
	default:
		w := delivery.Worker{Broker: broker, Catalog: control, Physical: stores, Log: log}
		return w.Run(ctx, c.Role)
	}
}

func checkHTTP(ctx context.Context, listen string) error {
	_, port, err := net.SplitHostPort(listen)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://127.0.0.1:"+port+"/readyz", nil)
	if err != nil {
		return err
	}
	response, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("readiness returned HTTP %d", response.StatusCode)
	}
	return nil
}

func serve(ctx context.Context, log *slog.Logger, address string, handler http.Handler) error {
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}
	server := &http.Server{
		Handler: handler, ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 8 * time.Second,
		WriteTimeout: 12 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 64 << 10,
	}
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	log.Info("gateway listening", "address", listener.Addr())
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 12*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			server.Close()
			return err
		}
		if err := <-done; !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	}
}
