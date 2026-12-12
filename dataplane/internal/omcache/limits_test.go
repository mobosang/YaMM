package omcache

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestSlidingWindowSharedThroughResetAndIsolatedByUser(t *testing.T) {
	s := openTest(t, t.TempDir(), true)
	now := time.Date(2026, 1, 10, 3, 0, 0, 800_000_000, time.UTC)
	s.now = func() time.Time { return now }
	a := apiTest{t, s.Handler("reader", "writer", "admin")}
	c := a.change("POST", "clients", `{"name":"first","qps":2,"write_qps":1,"writable":true}`, 201)
	other := a.change("POST", "clients", `{"name":"second","qps":1}`, 201)
	a.call("GET", "lookup", c.Read, "", 400)
	a.call("GET", lookupPath, c.Write, "", 403)
	a.call("GET", lookupPath, c.Read, "", 200)
	now = now.Add(400 * time.Millisecond)
	a.call("HEAD", lookupPath, c.Read, "", 200)
	rotated := a.change("POST", "clients/"+c.Client.ID+"/reset", "", 200)
	limited := a.call("GET", lookupPath, rotated.Read, "", 429)
	if limited.Header().Get("Retry-After") != "1" || limited.Header().Get("X-OM-Limit-Scope") != "lookup" {
		t.Fatal("bad delay")
	}
	a.call("GET", "access", rotated.Read, "", 200)
	a.call("GET", lookupPath, other.Read, "", 200)
	record, _ := json.Marshal(movie())
	path := "resources/" + movie().Fingerprint.SHA1
	a.call("PUT", path, rotated.Write, string(record), 204)
	a.call("PUT", path, rotated.Write, string(record), 429)
	a.call("GET", "assets/"+strings.Repeat("f", 64), rotated.Read, "", 404)
	now = now.Add(599 * time.Millisecond)
	a.call("GET", lookupPath, rotated.Read, "", 429)
	now = now.Add(time.Millisecond)
	a.call("GET", lookupPath, rotated.Read, "", 200)
	a.call("GET", lookupPath, rotated.Read, "", 429)
	for _, u := range a.users() {
		if u.ID == c.Client.ID && u.Used != 3 || u.ID == other.Client.ID && u.Used != 1 {
			t.Fatalf("wrong usage %+v", u)
		}
	}
}

func TestDailyResetAtShanghaiMidnight(t *testing.T) {
	s := openTest(t, t.TempDir(), true)
	now := time.Date(2026, 1, 10, 15, 59, 48, 0, time.UTC)
	s.now = func() time.Time { return now }
	a := apiTest{t, s.Handler("reader", "writer", "admin")}
	c := a.change("POST", "clients", `{"name":"x","daily_quota":1}`, 201)
	a.call("GET", lookupPath, c.Read, "", 200)
	w := a.call("GET", lookupPath, c.Read, "", 429)
	if w.Header().Get("Retry-After") != "12" || !strings.Contains(w.Body.String(), "daily_quota") {
		t.Fatal("wrong day boundary")
	}
	now = now.Add(12 * time.Second)
	if a.users()[0].Used != 0 {
		t.Fatal("previous day still counted")
	}
	a.call("GET", lookupPath, c.Read, "", 200)
	a.call("GET", lookupPath, c.Read, "", 429)
	a.call("PATCH", "clients/"+c.Client.ID, "admin", `{"daily_quota":2}`, 200)
	a.call("GET", lookupPath, c.Read, "", 200)
	if a.users()[0].Used != 2 {
		t.Fatal("lost usage on edit")
	}
}

func TestExhaustedDayWinsOverShortThrottles(t *testing.T) {
	s := openTest(t, t.TempDir(), true)
	now := time.Date(2026, 1, 10, 15, 0, 0, 0, time.UTC)
	s.now = func() time.Time { return now }
	a := apiTest{t, s.Handler("reader", "writer", "admin")}
	c := a.change("POST", "clients", `{"name":"daily","qps":1,"daily_quota":1}`, 201)
	a.call("GET", lookupPath, c.Read, "", 200)
	for _, global := range []bool{false, true} {
		if global {
			a.call("PUT", "admin/settings", "admin", `{"global_qps":1,"log_capacity":10}`, 200)
		}
		w := a.call("GET", lookupPath, c.Read, "", 429)
		if w.Header().Get("Retry-After") != "3600" || w.Header().Get("X-OM-Limit-Scope") != "lookup" {
			t.Fatalf("expected wait until midnight, got %s", w.Body.String())
		}
	}
}

func TestConcurrentLimitsCannotOverspend(t *testing.T) {
	s := openTest(t, t.TempDir(), true)
	now := time.Now()
	s.now = func() time.Time { return now }
	a := apiTest{t, s.Handler("reader", "writer", "admin")}
	for _, form := range []string{`{"name":"qps","qps":5}`, `{"name":"quota","qps":100,"daily_quota":5}`} {
		c := a.change("POST", "clients", form, 201)
		var wg sync.WaitGroup
		codes := make(chan int, 40)
		for i := 0; i < cap(codes); i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				codes <- request(a.h, "GET", "/api/om-cache/"+lookupPath, c.Read, "").Code
			}()
		}
		wg.Wait()
		close(codes)
		total := map[int]int{}
		for code := range codes {
			total[code]++
		}
		if total[200] != 5 || total[429] != 35 {
			t.Fatalf("%s: %v", form, total)
		}
		for _, row := range a.users() {
			if row.Used != 5 {
				t.Fatalf("overspent %+v", row)
			}
		}
	}
}

func TestTransferSlotsAreSeparateAndReleased(t *testing.T) {
	s := openTest(t, t.TempDir(), true)
	a := apiTest{t, s.Handler("reader", "writer", "admin")}
	c := a.change("POST", "clients", `{"name":"one","writable":true,"downloads":1,"uploads":1}`, 201)
	ctx := context.Background()
	u, rej, err := s.admit(ctx, c.Client, downloadOp)
	if err != nil || rej.seconds != 0 {
		t.Fatal(err, rej)
	}
	path := "assets/" + strings.Repeat("1", 64)
	a.call("GET", path, c.Read, "", 429)
	a.call("PUT", path, c.Write, "bad", 400)
	a.call("GET", lookupPath, c.Read, "", 200)
	s.meter.finish(u, requestLog{Operation: downloadOp, Status: 200})
	a.call("GET", path, c.Read, "", 404)
	a.call("GET", path, c.Read, "", 404)
}
