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

func main() {
	addr := flag.String("addr", "127.0.0.1:8091", "HTTP listen address")
	root := flag.String("dir", "/data/om-cache", "OM index and assets directory")
	flag.Parse()
	read := strings.TrimSpace(os.Getenv("YAMM_OM_TOKEN"))
	write := strings.TrimSpace(os.Getenv("YAMM_OM_WRITE_TOKEN"))
	admin := strings.TrimSpace(os.Getenv("YAMM_OM_ADMIN_TOKEN"))
	if admin != "" && (write == "" || len(admin) < 24 || admin == write || admin == read) {
		log.Fatal("YAMM_OM_ADMIN_TOKEN requires a writable store and a distinct token of at least 24 characters")
	}
	if len(read) < 24 || (write != "" && (len(write) < 24 || write == read)) {
		log.Fatal("Set YAMM_OM_TOKEN and, optionally, a different YAMM_OM_WRITE_TOKEN (at least 24 characters each)")
	}
	db, err := omcache.Open(*root, write != "")
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()
	srv := &http.Server{Addr: *addr, Handler: db.Handler(read, write, admin), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 30 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: 60 * time.Second}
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
	log.Printf("YaMM OM listening on %s (read-only: %t)", *addr, write == "")
	if err = srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
	<-done
}
