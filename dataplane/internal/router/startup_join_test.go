package router

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"
)

// A real pending range, with the CDN response held until the player has arrived.
func TestPlayerJoinsInFlightWarmBlock(t *testing.T) {
	const total, idx = 800000, 760000
	for _, pos := range []int64{0, idx} {
		head := syntheticMP4(total, idx)
		c := allowReads(t, head, total)
		key := [32]byte{4}
		length := int64(startupHead)
		if pos != 0 {
			length = total - pos
			c.block(context.Background(), key, testLocation, 0, startupHead, "warm")
		}
		upstream := c.cdn
		ready := make(chan struct{})
		release := make(chan struct{})
		c.cdn = roundTripFunc(func(r *http.Request) (*http.Response, error) {
			close(ready)
			<-release
			return upstream.RoundTrip(r)
		})
		done := make(chan struct{})
		go func() {
			defer close(done)
			c.block(context.Background(), key, testLocation, pos, length, "warm")
		}()
		<-ready
		var wg sync.WaitGroup
		const clients = 3
		for range clients {
			wg.Add(1)
			go func() {
				defer wg.Done()
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				resp := redirect()
				if !c.serveRange(ctx, resp, key, testLocation, pos, pos+63) || resp.StatusCode != 206 {
					t.Errorf("player at %d redirected during warmup", pos)
					return
				}
				buf, err := io.ReadAll(resp.Body)
				resp.Body.Close()
				if err != nil || len(buf) != 64 || pos == 0 && !bytes.Equal(buf, head[:64]) || pos > 0 && buf[0] != byte(pos%251) {
					t.Error("incorrect shared range")
				}
			}()
		}
		time.Sleep(15 * time.Millisecond)
		close(release)
		<-done
		wg.Wait()
		want := int64(1)
		if pos > 0 {
			want++
		}
		if c.status().Reads != want || c.status().Hits != clients {
			t.Error("duplicate read or missing hits")
		}
	}
}

func TestWarmJoinCannotBlockSeekOrUseWrongKey(t *testing.T) {
	c := allowReads(t, nil, 0)
	key := [32]byte{1}
	c.loading[blockKey{key, 0}] = make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for _, test := range []struct {
		ctx    context.Context
		key    [32]byte
		offset int64
	}{
		{ctx, key, 0}, {context.Background(), key, 55 << 20}, {context.Background(), [32]byte{2}, 0},
	} {
		before := time.Now()
		resp := redirect()
		if c.serveRange(test.ctx, resp, test.key, testLocation, test.offset, -1) || resp.Header.Get("Location") != testLocation || time.Since(before) > 100*time.Millisecond {
			t.Error("unexpected wait or modified redirect")
		}
	}
	if c.status().Reads != 0 {
		t.Fatal("cold seek generated a read")
	}
}
