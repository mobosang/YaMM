package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"sbtg2cloud/dataplane/internal/cd2compat"
	"sbtg2cloud/dataplane/internal/control"
	"sbtg2cloud/dataplane/internal/router"
	"sbtg2cloud/dataplane/internal/strmio"
	"sbtg2cloud/dataplane/internal/traffic"
)

func main() {
	controlAddr := flag.String("control-addr", "127.0.0.1:18081", "Loopback control API listen address")
	cachePath := flag.String("cache-path", "/data/nova-link-cache/links.sqlite3", "Shared SQLite direct link cache path")
	stateDBPath := flag.String("state-db", "/data/state.sqlite3", "Shared SQLite main state database path")
	flag.Parse()

	var cache *cd2compat.LinkCache
	if *cachePath != "" {
		var err error
		cache, err = cd2compat.OpenLinkCache(*cachePath)
		if err != nil {
			log.Printf("sbtg-dataplane: warning: unable to open link cache (%v)", err)
		} else {
			defer func() { _ = cache.Close() }()
		}
	}

	cd2Svc := cd2compat.NewService(cache, nil)
	routerSvc := router.NewService(nil)
	trafficSampler := traffic.NewSampler(*stateDBPath, nil)
	downloader := strmio.NewDownloader(nil)
	watchers, err := strmio.NewWatcherManager(*stateDBPath)
	if err != nil {
		log.Fatal(err)
	}
	ctrl := &control.Server{
		CD2:        cd2Svc,
		Router:     routerSvc,
		Traffic:    trafficSampler,
		Downloader: downloader,
		Watchers:   watchers,
	}

	ctrlServer := &http.Server{
		Addr:              *controlAddr,
		Handler:           ctrl.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		log.Printf("sbtg-dataplane: control API listening on %s", *controlAddr)
		if err := ctrlServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("sbtg-dataplane: control server error: %v", err)
			stop()
		}
	}()

	<-ctx.Done()
	log.Printf("sbtg-dataplane: shutting down gracefully...")
	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	watchers.StopAll()
	trafficSampler.Stop()
	_ = routerSvc.Stop(shutCtx)
	_ = cd2Svc.Stop(shutCtx)
	_ = ctrlServer.Shutdown(shutCtx)
	os.Exit(0)
}
