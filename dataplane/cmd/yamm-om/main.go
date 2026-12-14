// yamm-om is an optional standalone, authenticated OM cache service.
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"sbtg2cloud/dataplane/internal/omcache"
)

func validKey(key string) bool {
	return len(key) >= 24 && len(key) <= 1024 && strings.IndexFunc(key, func(r rune) bool { return r < 33 || r > 126 }) < 0
}

func main() {
	addr := flag.String("addr", "127.0.0.1:8091", "HTTP listen address")
	root := flag.String("dir", "/data/om-cache", "OM index and assets directory")
	readOnly := flag.Bool("read-only", false, "serve an existing OM cache without accepting contributions")
	flag.Parse()
	key := strings.TrimSpace(os.Getenv("YAMM_OM_TOKEN"))
	admin := strings.TrimSpace(os.Getenv("YAMM_OM_ADMIN_TOKEN"))
	if admin != "" && (*readOnly || !validKey(admin) || admin == key) {
		log.Fatal("YAMM_OM_ADMIN_TOKEN requires a writable store and a distinct token of at least 24 characters")
	}
	if !validKey(key) {
		log.Fatal("Set YAMM_OM_TOKEN to an API key with at least 24 visible ASCII characters")
	}
	db, err := omcache.Open(*root, !*readOnly)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()
	srv := &http.Server{Addr: *addr, Handler: db.Handler(key, admin), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 30 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: 60 * time.Second}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	done := make(chan struct{})
	go func() {
		<-ctx.Done()
		shutdown, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		_ = srv.Shutdown(shutdown)
		close(done)
	}()
	log.Printf("YaMM OM listening on %s (read-only: %t)", *addr, *readOnly)
	if err = srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
	<-done
}
