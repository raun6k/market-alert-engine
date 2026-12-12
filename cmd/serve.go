package cmd

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"alertengine/api"
	"alertengine/app/alert"
	"alertengine/app/daily"
	"alertengine/app/engine"
	"alertengine/app/eval"
	"alertengine/app/indicator"
	"alertengine/app/marketdata"
	"alertengine/app/rule"
	"alertengine/platform/httpserver"
	"alertengine/platform/sqlite"
)

const shutdownTimeout = 10 * time.Second

func serveCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "serve",
		Short: "Run the API, the live stream and the daily worker",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := loadConfig()
			if err != nil {
				return err
			}
			slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: cfg.logLevel})))
			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			return serve(ctx, cfg)
		},
	}
}

// serve restores all state before it opens the port or the stream: a tick that
// met an empty engine would be lost or fire a rule again.
func serve(ctx context.Context, cfg config) (err error) {
	db, err := sqlite.Open(cfg.database)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()

	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConnsPerHost = 16
	client := &marketdata.Client{
		HTTP: &http.Client{Transport: transport}, BaseURL: cfg.restURL, Key: cfg.apiKey,
		Limiter: marketdata.NewLimiter(cfg.credits),
	}
	data := marketdata.NewService(ctx, client, db)
	catalogue := indicator.NewCatalogue()
	rules := &rule.Repository{DB: db, Parser: &rule.Parser{Indicators: catalogue, Endpoints: marketdata.FieldEndpoints()}}
	alerts, err := alert.NewRepository(db)
	if err != nil {
		return err
	}
	ticks, err := engine.New(ctx, db, alerts, rules)
	if err != nil {
		return err
	}
	dailyWorker := daily.NewWorker(db, rules, alerts, data)

	router := httpserver.New(
		api.Controller{},
		&rule.Controller{Service: &rule.Service{Rules: rules, Symbols: data, Activators: map[rule.Kind]rule.Activator{
			rule.Stream: ticks, rule.Daily: dailyWorker,
		}}},
		&alert.Controller{Alerts: alerts},
		&daily.Controller{Rules: rules, Data: data},
		&eval.Controller{Engine: ticks},
	)
	server := httpserver.Server(cfg.addr, router)
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", cfg.addr)
	if err != nil {
		return fmt.Errorf("open port: %w", err)
	}

	var workers sync.WaitGroup
	defer workers.Wait()
	defer cancel(nil) // runs first, so that the workers stop

	workers.Go(func() {
		select {
		case err := <-db.Fatal():
			cancel(err)
		case <-ctx.Done():
		}
	})
	workers.Go(func() { ticks.Run(ctx) })
	if cfg.stream {
		stream := &marketdata.Stream{HTTP: &http.Client{Transport: transport}, URL: cfg.streamURL, Key: cfg.apiKey, Sink: ticks}
		workers.Go(func() { stream.Run(ctx) })
	} else {
		slog.Warn("live stream is off; set STREAM_ENABLED=true to receive prices")
	}
	workers.Go(func() {
		// Credits spent before a restart still count, so ask before spending.
		if err := client.SyncUsage(ctx); err != nil && ctx.Err() == nil {
			slog.Warn("api usage unknown", "err", err)
		}
		if err := data.LoadCatalogue(ctx, catalogue); err != nil && ctx.Err() == nil {
			slog.Warn("indicator catalogue not loaded; parameters of API indicators are not checked", "err", err)
		}
		workers.Go(func() { dailyWorker.Run(ctx) })
		(&marketdata.Warmer{Engine: ticks, Data: data}).Run(ctx)
	})
	if cfg.pprofAddr != "" {
		workers.Go(func() { servePprof(ctx, cfg.pprofAddr) })
	}
	workers.Go(func() {
		<-ctx.Done()
		slog.Info("shutting down", "cause", context.Cause(ctx))
		stopCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
		defer stop()
		if err := server.Shutdown(stopCtx); err != nil {
			slog.Warn("requests cut off", "err", errors.Join(err, server.Close()))
		}
	})

	slog.Info("listening", "addr", listener.Addr().String())
	if err := server.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("serve: %w", err)
	}
	if cause := context.Cause(ctx); errors.Is(cause, sqlite.ErrCommitUnknown) {
		return cause // a non-zero exit, so that systemd restarts the engine
	}
	return nil
}

// servePprof serves profiles on an address of its own, which must be local: the
// public API has no authentication.
func servePprof(ctx context.Context, addr string) {
	host, _, err := net.SplitHostPort(addr)
	if ip := net.ParseIP(host); err != nil || ip == nil || !ip.IsLoopback() {
		slog.Error("PPROF_ADDR must be a loopback address such as 127.0.0.1:6060", "addr", addr)
		return
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	server := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	stop := context.AfterFunc(ctx, func() { _ = server.Close() })
	defer stop()
	if err := server.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		slog.Error("pprof", "err", err)
	}
}
