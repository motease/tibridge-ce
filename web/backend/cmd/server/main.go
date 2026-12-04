// Copyright 2026 TenSafe, Inc.

package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"dbnginx-web/backend/internal/api"
	"dbnginx-web/backend/internal/database"
	"dbnginx-web/backend/internal/service"
	"dbnginx-web/backend/internal/ticdc"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "hot-web" {
		runHotWeb(os.Args[2:])
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "tidb-worker" {
		if err := ticdc.RunTiDBWorker(os.Args[2:]); err != nil {
			fmt.Printf("[%s] [ERROR] [\"TiDB 原生同步失败\"] [error=%q]\n", time.Now().Format("2006/01/02 15:04:05.000 -07:00"), err.Error())
			os.Exit(1)
		}
		return
	}
	addr := flag.String("addr", defaultListenAddr, "HTTP listen address")
	uiDir := flag.String("ui-dir", "../frontend/dist", "Vue dist directory to serve when present")
	dbDriver := flag.String("db-driver", "", "optional metadata database driver: mysql, pgsql, sqlite")
	dbDSN := flag.String("db-dsn", "", "optional metadata database DSN")
	prometheusURL := flag.String("prometheus-url", "", "optional Prometheus HTTP API base URL")
	prometheusJob := flag.String("prometheus-job", "", "optional Prometheus logical job name")
	disableCaptcha := flag.Bool("disable-captcha", false, "disable login captcha for local development only")
	flag.Parse()

	initialUser, userConfigured := os.LookupEnv("DBNGINX_WEB_INITIAL_ADMIN_USERNAME")
	initialPassword, passwordConfigured := os.LookupEnv("DBNGINX_WEB_INITIAL_ADMIN_PASSWORD")
	os.Unsetenv("DBNGINX_WEB_INITIAL_ADMIN_PASSWORD") // Workers do not need the bootstrap credential.
	requireMetadata := userConfigured || passwordConfigured
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	db, storage := database.Open(ctx, database.FromEnv(*dbDriver, *dbDSN))
	if db != nil {
		defer db.Close()
	}
	if storage.Status == "error" {
		log.Printf("metadata database %s unavailable: %s", storage.Driver, storage.Error)
	} else {
		log.Printf("metadata database status: %s (%s)", storage.Status, storage.Driver)
	}

	store := service.NewStore(storage)
	initializeEdition(store)
	if *disableCaptcha || envBool("DBNGINX_WEB_DISABLE_CAPTCHA") {
		store.SetCaptchaDisabled(true)
		log.Printf("login captcha disabled for local development")
	}
	if err := store.UsePrometheus(service.PrometheusFromEnv(*prometheusURL, *prometheusJob)); err != nil {
		log.Printf("prometheus reader disabled: %s", err)
	}
	if db != nil && storage.Status == "connected" {
		repository := database.NewRepository(db, storage.Driver)
		err := repository.Migrate(ctx)
		if err == nil {
			err = store.UseRepositoryWithInitialAdmin(ctx, repository, initialUser, initialPassword)
		}
		if err != nil {
			if requireMetadata {
				log.Fatalf("metadata initialization failed: %s", err)
			}
			log.Printf("metadata initialization failed, using in-memory seed data: %s", err)
		}
	} else if requireMetadata {
		log.Fatal("管理员登录需要已连接的持久化元数据库")
	}
	handler, schedulerDone := api.NewServerWithLifecycle(ctx, store, *uiDir)
	httpServer := &http.Server{
		Addr:              *addr,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      60 * time.Second,
		IdleTimeout:       90 * time.Second,
	}

	serveAndShutdown(ctx, stop, httpServer, schedulerDone)
}

func serveAndShutdown(ctx context.Context, stop func(), httpServer *http.Server, schedulerDone <-chan struct{}) {
	log.Printf("dbnginx web api listening on %s", httpServer.Addr)
	serverErrors := make(chan error, 1)
	go func() {
		serverErrors <- httpServer.ListenAndServe()
	}()

	select {
	case err := <-serverErrors:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("http server stopped unexpectedly: %s", err)
		}
		// Even an HTTP bind/serve failure must cancel capture schedulers and
		// wait for their children. Returning here used to orphan appliers.
		stop()
	case <-ctx.Done():
		log.Printf("shutdown signal received; stopping schedulers and HTTP server")
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		log.Printf("graceful shutdown timed out: %s", err)
		if closeErr := httpServer.Close(); closeErr != nil {
			log.Printf("forced HTTP server close failed: %s", closeErr)
		}
	}
	select {
	case <-schedulerDone:
	case <-shutdownCtx.Done():
		log.Printf("scheduler shutdown timed out: %s", shutdownCtx.Err())
		return
	}
	log.Printf("dbnginx web api stopped cleanly")
}

func envBool(name string) bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv(name))) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}
