package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"
)

var validToken = regexp.MustCompile(`^[A-Za-z0-9_-]{32,}$`)

func isHex(value string) bool {
	_, err := hex.DecodeString(value)
	return err == nil
}

func parseOrigin(value string) (string, error) {
	u, err := url.Parse(value)
	if err != nil || u.Hostname() == "" || u.User != nil ||
		(u.Scheme != "https" && u.Scheme != "http") || (u.Path != "" && u.Path != "/") ||
		u.ForceQuery || u.RawQuery != "" || strings.Contains(value, "#") {
		return "", errors.New("provide an HTTP(S) origin with no path or credentials")
	}
	return u.Scheme + "://" + u.Host, nil
}

func loadCipher() (*channelCipher, error) {
	keyHex, present := os.LookupEnv("SOORAKH_CRYPTO_KEY")
	if !present {
		return nil, nil
	}
	key, err := hex.DecodeString(keyHex)
	if err != nil || len(key) != 32 {
		return nil, errors.New("SOORAKH_CRYPTO_KEY must be exactly 64 hex characters")
	}
	return newChannelCipher(key)
}

func relayCertificates(path string) (*tls.Config, error) {
	config := &tls.Config{MinVersion: tls.VersionTLS12}
	if path == "" {
		return config, nil
	}
	pem, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read --relay-ca: %w", err)
	}
	config.RootCAs = x509.NewCertPool()
	if !config.RootCAs.AppendCertsFromPEM(pem) {
		return nil, errors.New("--relay-ca does not contain a PEM certificate")
	}
	return config, nil
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" {
		fmt.Fprintln(os.Stderr, "Usage: soorakh agent RELAY_URL [--backend URL] [--concurrency N] [flags]")
		fmt.Fprintln(os.Stderr, "       soorakh relay [flags]")
		return nil
	}
	role, args := args[0], args[1:]
	options := flag.NewFlagSet("soorakh "+role, flag.ContinueOnError)
	routes := defaultControlRoutes()
	routes.registerFlags(options)
	switch role {
	case "agent":
		backend := options.String("backend", "http://127.0.0.1:8080", "local HTTP(S) backend origin")
		workers := options.Int("concurrency", defaultWorkers, "maximum simultaneous requests handled by the agent")
		ca := options.String("relay-ca", "", "PEM certificate trusted for the HTTPS relay")
		if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
			// Accept the existing RELAY_URL-before-options command line.
			args = append(append([]string(nil), args[1:]...), args[0])
		}
		if err := options.Parse(args); err != nil {
			return err
		}
		if err := routes.validate(); err != nil {
			return err
		}
		if options.NArg() != 1 || *workers < 1 {
			return errors.New("provide one relay URL and a concurrency of at least 1")
		}
		relayURL, err := parseOrigin(options.Arg(0))
		if err != nil {
			return fmt.Errorf("relay URL: %w", err)
		}
		backendURL, err := parseOrigin(*backend)
		if err != nil {
			return fmt.Errorf("--backend: %w", err)
		}
		agentToken, cipher, err := agentSettings()
		if err != nil {
			return err
		}
		if (*ca != "" || cipher != nil) && !strings.HasPrefix(relayURL, "https://") {
			return errors.New("--relay-ca and SOORAKH_CRYPTO_KEY require an HTTPS relay URL")
		}
		trust, err := relayCertificates(*ca)
		if err != nil {
			return err
		}
		a := &agent{
			routes: routes, relay: relayURL, backend: backendURL, token: agentToken, cipher: cipher,
			control: newHTTPClient(trust), local: newHTTPClient(nil),
		}
		return a.run(ctx, *workers)
	case "relay":
		appPrefix := options.String("app-prefix", defaultAppPrefix, "public forwarding path prefix")
		queueCapacity := options.Int("queue-capacity", defaultQueueCapacity, "maximum requests awaiting dispatch to an agent worker")
		address := options.String("listen", "127.0.0.1", "listen address")
		port := options.Int("port", 8080, "listen port")
		cert := options.String("cert", "", "HTTPS certificate chain in PEM format")
		key := options.String("key", "", "HTTPS private key in PEM format")
		if err := options.Parse(args); err != nil {
			return err
		}
		if err := routes.validate(); err != nil {
			return err
		}
		if err := validateAppPrefix(*appPrefix, routes.prefix); err != nil {
			return err
		}
		if *queueCapacity < 1 {
			return errors.New("--queue-capacity must be at least 1")
		}
		if options.NArg() != 0 || *port < 1 || *port > 65535 || (*cert == "") != (*key == "") {
			return errors.New("provide a valid port and use --cert and --key together")
		}
		agentToken, cipher, err := agentSettings()
		if err != nil {
			return err
		}
		clientToken, present := os.LookupEnv("SOORAKH_CLIENT_TOKEN")
		if present && (!validToken.MatchString(clientToken) || clientToken == agentToken) {
			return errors.New("set SOORAKH_CLIENT_TOKEN to a separate URL-safe token of at least 32 characters")
		}
		server := &http.Server{
			Addr:              net.JoinHostPort(*address, strconv.Itoa(*port)),
			Handler:           newRelay(agentToken, clientToken, cipher, *appPrefix, routes, *queueCapacity),
			ReadHeaderTimeout: 10 * time.Second,
			IdleTimeout:       90 * time.Second,
			MaxHeaderBytes:    128 << 10,
			TLSConfig:         &tls.Config{MinVersion: tls.VersionTLS12},
			BaseContext:       func(net.Listener) context.Context { return ctx },
		}
		slog.Info("relay starting", "listen", server.Addr, "tls", *cert != "",
			"encrypted", cipher != nil, "agent_auth", agentToken != "", "client_auth", clientToken != "")
		if err := serve(ctx, server, *cert, *key); err != nil {
			return fmt.Errorf("relay: %w", err)
		}
		slog.Info("relay stopped")
		return nil
	default:
		return fmt.Errorf("unknown role %q; use agent or relay", role)
	}
}

func agentSettings() (string, *channelCipher, error) {
	token, present := os.LookupEnv("SOORAKH_AGENT_TOKEN")
	if present && !validToken.MatchString(token) {
		return "", nil, errors.New("set SOORAKH_AGENT_TOKEN to a URL-safe token of at least 32 characters")
	}
	cipher, err := loadCipher()
	return token, cipher, err
}

func serve(ctx context.Context, server *http.Server, cert, key string) error {
	stopped := make(chan error, 1)
	go func() {
		if cert != "" {
			stopped <- server.ListenAndServeTLS(cert, key)
			return
		}
		stopped <- server.ListenAndServe()
	}()
	select {
	case err := <-stopped:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			_ = server.Close()
			return err
		}
		return nil
	}
}

func main() {
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, nil)))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil && !errors.Is(err, flag.ErrHelp) {
		slog.Error("soorakh failed", "error", err)
		os.Exit(1)
	}
}
