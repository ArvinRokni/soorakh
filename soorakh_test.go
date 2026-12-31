package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const (
	testAgentToken  = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	testClientToken = "cccccccccccccccccccccccccccccccc"
)

func TestOptionalRelayTokens(t *testing.T) {
	for _, tc := range []struct {
		name, agentToken, clientToken, header string
		agentStatus, clientStatus             int
	}{
		{"neither", "", "", "", http.StatusNotFound, http.StatusNotImplemented},
		{"agent only", testAgentToken, "", "", http.StatusUnauthorized, http.StatusNotImplemented},
		{"client only", "", testClientToken, "", http.StatusNotFound, http.StatusUnauthorized},
		{"ignore header without token", "", "", "wrong", http.StatusNotFound, http.StatusNotImplemented},
		{"reject wrong header", testAgentToken, testClientToken, "wrong", http.StatusUnauthorized, http.StatusUnauthorized},
		{"accept agent token", testAgentToken, testClientToken, testAgentToken, http.StatusNotFound, http.StatusUnauthorized},
		{"accept client token", testAgentToken, testClientToken, testClientToken, http.StatusUnauthorized, http.StatusNotImplemented},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler := newRelay(tc.agentToken, tc.clientToken, nil, defaultAppPrefix, defaultControlRoutes(), defaultQueueCapacity)
			for path, want := range map[string]int{"/_soorakh/unknown": tc.agentStatus, "/app/test": tc.clientStatus} {
				request := httptest.NewRequest(http.MethodPost, path, nil)
				request.Header.Set(versionHeader, wireVersion)
				request.Header.Set("Upgrade", "test")
				if tc.header != "" {
					request.Header.Set(tokenHeader, tc.header)
				}
				response := httptest.NewRecorder()
				handler.ServeHTTP(response, request)
				if response.Code != want {
					t.Errorf("%s got status %d, want %d", path, response.Code, want)
				}
			}
		})
	}
}

func testCipher(t *testing.T, value byte) *channelCipher {
	t.Helper()
	cipher, err := newChannelCipher(bytes.Repeat([]byte{value}, 32))
	if err != nil {
		t.Fatal(err)
	}
	return cipher
}

func testRelay(t *testing.T, cipher *channelCipher) *httptest.Server {
	t.Helper()
	server := httptest.NewUnstartedServer(newRelay(testAgentToken, testClientToken, cipher, defaultAppPrefix, defaultControlRoutes(), defaultQueueCapacity))
	if cipher != nil {
		server.EnableHTTP2 = true
		server.StartTLS()
	} else {
		server.Start()
	}
	t.Cleanup(server.Close)
	return server
}

func testAgent(server *httptest.Server, backend string, cipher *channelCipher) *agent {
	trust := server.Client().Transport.(*http.Transport).TLSClientConfig
	return &agent{
		routes: defaultControlRoutes(),
		relay:  server.URL, backend: backend, token: testAgentToken, cipher: cipher,
		local: newHTTPClient(nil), control: newHTTPClient(trust),
	}
}

func startAgent(t *testing.T, server *httptest.Server, model http.Handler, cipher *channelCipher, workers int) {
	t.Helper()
	upstream := httptest.NewServer(model)
	t.Cleanup(upstream.Close)
	a := testAgent(server, upstream.URL, cipher)
	ctx, cancel := context.WithCancel(context.Background())
	finished := make(chan error, 1)
	go func() { finished <- a.run(ctx, workers) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-finished:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(5 * time.Second):
			t.Error("agent did not stop")
		}
	})
}

func clientRequest(ctx context.Context, server *httptest.Server, method, path string, body io.Reader) (*http.Response, error) {
	request, err := http.NewRequestWithContext(ctx, method, server.URL+path, body)
	if err != nil {
		return nil, err
	}
	request.Header.Set(tokenHeader, testClientToken)
	request.Header.Set("Authorization", "Bearer llm-token")
	if server.TLS == nil {
		request.Header.Set("Connection", "X-Private-Hop")
		request.Header.Set("X-Private-Hop", "private")
	}
	return server.Client().Do(request)
}

func TestHTTPRelay(t *testing.T) {
	for _, mode := range []string{"plain", "encrypted"} {
		t.Run(mode, func(t *testing.T) {
			var cipher *channelCipher
			if mode == "encrypted" {
				cipher = testCipher(t, 1)
			}
			server := testRelay(t, cipher)
			startAgent(t, server, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.RequestURI != "/v1/orders?q=a%2Fb" || r.Method != http.MethodPost ||
					r.Header.Get("Authorization") != "Bearer llm-token" ||
					r.Header.Get(tokenHeader) != "" || r.Header.Get("X-Private-Hop") != "" {
					t.Error("LLM received incorrect path, method, or headers")
				}
				body, err := io.ReadAll(r.Body)
				if err != nil {
					t.Error(err)
				}
				w.Header().Add("Set-Cookie", "a=1")
				w.Header().Add("Set-Cookie", "b=2")
				w.WriteHeader(http.StatusCreated)
				_, _ = w.Write(body)
			}), cipher, 2)

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			payload := []byte{0, 0xff, 1}
			response, err := clientRequest(ctx, server, http.MethodPost, "/app/v1/orders?q=a%2Fb", bytes.NewReader(payload))
			if err != nil {
				t.Fatal(err)
			}
			defer response.Body.Close()
			result, err := io.ReadAll(response.Body)
			if err != nil || response.StatusCode != http.StatusCreated || !bytes.Equal(result, payload) ||
				strings.Join(response.Header.Values("Set-Cookie"), ",") != "a=1,b=2" {
				t.Fatalf("unexpected result: status=%d body=%q cookies=%v err=%v",
					response.StatusCode, result, response.Header.Values("Set-Cookie"), err)
			}
		})
	}
}

func TestRequestLogs(t *testing.T) {
	var output bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&output, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	t.Run("exchange", func(t *testing.T) {
		server := testRelay(t, nil)
		backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet {
				w.WriteHeader(http.StatusCreated)
				return
			}
			_, _ = io.WriteString(w, strings.Repeat("x", maxBody+1))
		}))
		defer backend.Close()
		a := testAgent(server, backend.URL, nil)
		defer a.control.CloseIdleConnections()
		defer a.local.CloseIdleConnections()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		for _, tc := range []struct {
			method string
			status int
		}{
			{http.MethodGet, http.StatusCreated},
			{http.MethodPost, http.StatusBadGateway},
		} {
			done := make(chan error, 1)
			go func() {
				response, err := clientRequest(ctx, server, tc.method, "/app/private-path?q=secret-query", strings.NewReader("private-payload"))
				if err != nil {
					done <- err
					return
				}
				_, err = io.Copy(io.Discard, response.Body)
				response.Body.Close()
				if response.StatusCode != tc.status {
					err = fmt.Errorf("status=%d, want %d", response.StatusCode, tc.status)
				}
				done <- err
			}()
			if err := a.process(ctx); err != nil {
				t.Fatal(err)
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		}
	})

	logs := output.String()
	for _, status := range []int{http.StatusCreated, http.StatusBadGateway} {
		pattern := fmt.Sprintf(`msg="relay request" request_id=([0-9a-f]{32}) method=\w+ status=%d outcome=completed`, status)
		match := regexp.MustCompile(pattern).FindStringSubmatch(logs)
		if match == nil || !strings.Contains(logs, fmt.Sprintf(`msg="agent upload accepted" request_id=%s status=%d`, match[1], status)) {
			t.Errorf("missing matching relay and agent logs for status %d:\n%s", status, logs)
		}
	}
	if !strings.Contains(logs, "reason=body_too_large") {
		t.Errorf("missing backend failure reason:\n%s", logs)
	}
	for _, secret := range []string{testClientToken, testAgentToken, "llm-token", "private-path", "secret-query", "private-payload"} {
		if strings.Contains(logs, secret) {
			t.Fatal("request data leaked into logs")
		}
	}
}

func TestRelayQueueCapacity(t *testing.T) {
	r := newRelay("", "", nil, defaultAppPrefix, defaultControlRoutes(), 1)
	body, writer := io.Pipe()
	defer body.Close()
	defer writer.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	first := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		r.ServeHTTP(first, httptest.NewRequestWithContext(ctx, http.MethodPost, "/app/test", body))
		close(done)
	}()
	reading := make(chan error, 1)
	go func() {
		_, err := io.WriteString(writer, "first")
		reading <- err
	}()
	select {
	case err := <-reading:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("relay did not start reading the first request")
	}

	extraBody := strings.NewReader("extra")
	extra := httptest.NewRecorder()
	r.ServeHTTP(extra, httptest.NewRequest(http.MethodPost, "/app/test", extraBody))
	if extra.Code != http.StatusServiceUnavailable || extra.Body.String() != "Relay queue is full\n" || extraBody.Len() != len("extra") {
		t.Fatalf("full queue returned HTTP %d, body %q, with %d unread request bytes", extra.Code, extra.Body, extraBody.Len())
	}

	writer.Close()
	select {
	case <-done:
		if first.Code != http.StatusServiceUnavailable || first.Body.String() != "No worker became available on the agent\n" {
			t.Fatalf("queued request returned HTTP %d, body %q", first.Code, first.Body)
		}
		if len(r.queueSlots) != 0 {
			t.Fatal("queue slot was not released after timeout")
		}
	case <-ctx.Done():
		t.Fatal("queued request did not expire")
	}
}

func TestParallelStreaming(t *testing.T) {
	const workers = 33
	for _, mode := range []string{"plain", "encrypted"} {
		t.Run(mode, func(t *testing.T) {
			var cipher *channelCipher
			if mode == "encrypted" {
				cipher = testCipher(t, 2)
			}
			server := testRelay(t, cipher)
			release := make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			var calls atomic.Int32
			startAgent(t, server, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if r.Header.Get("Authorization") != "Bearer llm-token" {
					t.Error("LLM received the wrong token")
				}
				body, err := io.ReadAll(r.Body)
				if err != nil || r.Method != http.MethodPost || string(body) != `{"stream":true}` {
					t.Error("LLM received the wrong streaming request")
				}
				w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
				fmt.Fprintf(w, "data: %s\n\n", r.URL.Query().Get("id"))
				_ = http.NewResponseController(w).Flush()
				select {
				case <-release:
					fmt.Fprint(w, "data: [DONE]\n\n")
				case <-r.Context().Done():
				}
			}), cipher, workers)
			defer unblock()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			type started struct {
				response *http.Response
				err      error
			}
			first := make(chan started, workers)
			for i := range workers {
				go func() {
					res, err := clientRequest(ctx, server, http.MethodPost, fmt.Sprintf("/app/v1/stream?id=%d", i),
						strings.NewReader(`{"stream":true}`))
					if err == nil {
						expected := fmt.Sprintf("data: %d\n\n", i)
						buffer := make([]byte, len(expected))
						_, err = io.ReadFull(res.Body, buffer)
						if err == nil && (string(buffer) != expected || res.StatusCode != http.StatusOK) {
							err = fmt.Errorf("invalid first event: %q, HTTP %d", buffer, res.StatusCode)
						}
					}
					first <- started{res, err}
				}()
			}
			var streams []*http.Response
			for range workers {
				result := <-first
				if result.response != nil {
					defer result.response.Body.Close()
				}
				if result.err != nil {
					t.Fatal(result.err)
				}
				streams = append(streams, result.response)
			}
			startedWaiting := time.Now()
			extra, err := clientRequest(ctx, server, http.MethodPost, "/app/v1/stream?id=excess",
				strings.NewReader(`{"stream":true}`))
			if err != nil {
				t.Fatal(err)
			}
			extra.Body.Close()
			if extra.StatusCode != http.StatusServiceUnavailable || calls.Load() != workers {
				t.Fatalf("overload returned HTTP %d, backend calls %d", extra.StatusCode, calls.Load())
			}
			if elapsed := time.Since(startedWaiting); elapsed < queueTimeout {
				t.Fatalf("overload returned after %s, want at least %s", elapsed, queueTimeout)
			}
			unblock()
			for _, response := range streams {
				body, err := io.ReadAll(response.Body)
				if err != nil || string(body) != "data: [DONE]\n\n" {
					t.Fatalf("wrong end of stream: %q, %v", body, err)
				}
			}
		})
	}
}

func TestMismatchedEncryptionFailsClosed(t *testing.T) {
	server := testRelay(t, testCipher(t, 3))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, cipher := range []*channelCipher{nil, testCipher(t, 4)} {
		agent := testAgent(server, "", cipher)
		_, err := agent.poll(ctx)
		agent.control.CloseIdleConnections()
		if !errors.Is(err, errAgentConfiguration) {
			t.Fatalf("unexpected error: %v", err)
		}
	}
}

func TestEncryptedStreamChecksFinalRecordAndIntegrity(t *testing.T) {
	cipher := testCipher(t, 4)
	var wire bytes.Buffer
	if err := cipher.writeStream(&wire, strings.NewReader("body"), []byte("metadata"), "test-context"); err != nil {
		t.Fatal(err)
	}
	packet := wire.Bytes()
	tampered := bytes.Clone(packet)
	tampered[len(tampered)-1] ^= 1
	for _, invalid := range [][]byte{tampered, packet[:len(packet)-1]} {
		reader, err := cipher.openStream(bytes.NewReader(invalid), "test-context")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := io.ReadAll(reader); !errors.Is(err, errInvalidCiphertext) {
			t.Fatalf("corrupted stream was accepted: %v", err)
		}
	}
}
