package integration

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"ant-queen/internal/config"
	"ant-queen/internal/store"
)

// oneSlotKey is a key that may run one request at once, with its only slot taken; free gives the slot back.
func (f *fixture) oneSlotKey() (token string, free func()) {
	f.t.Helper()
	k, token, e := f.rt.Store.CreateKey(context.Background(), store.Key{Name: "one slot", Models: []string{"fast"}, RPM: 60, Concurrency: 1})
	if e != nil {
		f.t.Fatal(e)
	}
	free, e = f.rt.Quota.Acquire(context.Background(), k.ID, "running", k.RPM, k.Concurrency, time.Minute)
	if e != nil {
		f.t.Fatal(e)
	}
	return token, free
}

func TestRequestOverTheConcurrencyLimitWaits(t *testing.T) {
	f := newFixture(t, func(c *config.Config) { c.KeyQueue = config.KeyQueue{Wait: 2 * time.Second, Limit: 5} })
	token, free := f.oneSlotKey()
	time.AfterFunc(300*time.Millisecond, free)
	if status, body, _ := f.call("POST", "/v1/chat/completions", token, chat("fast", false), false); status != 200 {
		t.Fatal(status, string(body))
	}
}

func TestRequestOverTheConcurrencyLimitIsRefusedWithoutAQueue(t *testing.T) {
	f := newFixture(t, nil)
	token, free := f.oneSlotKey()
	defer free()
	if status, _, _ := f.call("POST", "/v1/chat/completions", token, chat("fast", false), false); status != 429 {
		t.Fatal(status)
	}
}

func TestCallerWhoLeavesTheQueueIsOnRecord(t *testing.T) {
	f := newFixture(t, func(c *config.Config) { c.KeyQueue = config.KeyQueue{Wait: 2 * time.Second, Limit: 5} })
	token, free := f.oneSlotKey()
	defer free()
	ctx, leave := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer leave()
	req, _ := http.NewRequestWithContext(ctx, "POST", f.server.URL+"/v1/chat/completions", strings.NewReader(chat("fast", false)))
	req.Header.Set("Authorization", "Bearer "+token)
	if resp, e := http.DefaultClient.Do(req); e == nil {
		resp.Body.Close()
		t.Fatal("answered", resp.StatusCode)
	}
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		var status int
		var code string
		e := f.rt.Store.DB.QueryRow(context.Background(), `SELECT http_status,error_code FROM requests WHERE state='rejected'`).Scan(&status, &code)
		if e == nil && status == 499 && code == "client_closed_request" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal(status, code, e)
		}
	}
	if f.calls.Load() != 0 {
		t.Fatal("the request reached the provider")
	}
}

func TestCallerSeesItsPlaceInTheQueue(t *testing.T) {
	f := newFixture(t, func(c *config.Config) { c.KeyQueue = config.KeyQueue{Wait: 2 * time.Second, Limit: 5} })
	token, free := f.oneSlotKey()
	done := make(chan int, 1)
	go func() {
		req, _ := http.NewRequest("POST", f.server.URL+"/v1/chat/completions", strings.NewReader(chat("fast", false)))
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("X-Queue-Ticket", "my-scan")
		resp, e := http.DefaultClient.Do(req)
		if e != nil {
			done <- 0
			return
		}
		resp.Body.Close()
		done <- resp.StatusCode
	}()
	position := func(key string) (int, string) {
		status, body, _ := f.call("GET", "/v1/queue/my-scan", key, "", false)
		return status, strings.TrimSpace(string(body))
	}
	for deadline := time.Now().Add(time.Second); ; time.Sleep(10 * time.Millisecond) {
		status, body := position(token)
		if status == 200 && body == `{"position":1}` {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal(status, body)
		}
	}
	if status, body := position(f.token); status != 200 || body != `{"position":0}` {
		t.Error("another key sees the request:", status, body)
	}
	if status, _ := position("wrong"); status != 401 {
		t.Error("without a key:", status)
	}
	free()
	if status := <-done; status != 200 {
		t.Fatal(status)
	}
	if status, body := position(token); status != 200 || body != `{"position":0}` {
		t.Error("after the answer:", status, body)
	}
}
