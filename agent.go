package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log"
	"mime"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

var errAgentConfiguration = errors.New("The relay rejected the agent token, protocol, encryption key, or encryption mode")

type agent struct {
	routes  controlRoutes
	cipher  *channelCipher
	relay   string
	backend string
	token   string
	control *http.Client
	local   *http.Client
}

func newHTTPClient(tlsConfig *tls.Config) *http.Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.DisableCompression = true
	transport.Proxy = nil
	transport.MaxIdleConnsPerHost = 2 * maxConcurrency
	transport.ResponseHeaderTimeout = 30 * time.Second
	if tlsConfig != nil {
		transport.TLSClientConfig = tlsConfig
	}
	return &http.Client{
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

func (a *agent) run(ctx context.Context, workers int) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer a.control.CloseIdleConnections()
	defer a.local.CloseIdleConnections()
	var group sync.WaitGroup
	failures := make(chan error, 1)
	for range workers {
		group.Add(1)
		go func() {
			defer group.Done()
			for ctx.Err() == nil {
				err := a.process(ctx)
				if err == nil {
					continue
				}
				if errors.Is(err, errAgentConfiguration) {
					select {
					case failures <- err:
					default:
					}
					cancel()
					return
				}
				if ctx.Err() != nil {
					return
				}
				log.Printf("Relay exchange failed: %v", err)
				timer := time.NewTimer(2 * time.Second)
				select {
				case <-timer.C:
				case <-ctx.Done():
				}
				timer.Stop()
			}
		}()
	}
	group.Wait()
	select {
	case err := <-failures:
		return err
	default:
		return nil
	}
}

func (a *agent) post(ctx context.Context, path string, body io.Reader) (*http.Response, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, a.relay+path, body)
	if err != nil {
		return nil, err
	}
	if a.token != "" {
		request.Header.Set(tokenHeader, a.token)
	}
	request.Header.Set(versionHeader, wireVersion)
	if a.cipher != nil {
		request.Header.Set(cryptoHeader, cryptoVersion)
	}
	request.Header.Set("Content-Type", "application/octet-stream")
	response, err := a.control.Do(request)
	if err != nil {
		return nil, err
	}
	switch response.StatusCode {
	case http.StatusUnauthorized, http.StatusForbidden, http.StatusConflict:
		response.Body.Close()
		return nil, errAgentConfiguration
	}
	if response.Header.Get(versionHeader) != wireVersion {
		response.Body.Close()
		if response.StatusCode >= 500 || response.StatusCode == http.StatusTooManyRequests {
			return nil, fmt.Errorf("gateway returned HTTP %d", response.StatusCode)
		}
		return nil, errAgentConfiguration
	}
	return response, nil
}

func (a *agent) poll(ctx context.Context) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	var challenge, proof []byte
	if a.cipher != nil {
		challenge = make([]byte, 32)
		rand.Read(challenge)
		proof = a.cipher.seal(challenge, []byte(pollProof))
	}
	response, err := a.post(ctx, a.routes.pollPath(), bytes.NewReader(proof))
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	if a.cipher == nil && response.StatusCode == http.StatusNoContent {
		return nil, nil
	}
	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("poll returned HTTP %d", response.StatusCode)
	}
	packet, err := readBounded(response.Body, maxPacket)
	if err != nil {
		return nil, err
	}
	return a.cipher.open(packet, append([]byte(pollReply), challenge...))
}

func (a *agent) process(ctx context.Context) error {
	packet, err := a.poll(ctx)
	if err != nil || len(packet) == 0 {
		return err
	}
	var job requestMetadata
	body := bytes.NewReader(packet)
	if err := decodeMetadata(body, &job); err != nil {
		return err
	}
	resource, err := url.ParseRequestURI(job.Target)
	if err != nil || !strings.HasPrefix(job.Target, "/") || strings.Contains(job.Target, "#") ||
		resource.IsAbs() || resource.Host != "" ||
		len(job.ID) != 32 || !isHex(job.ID) || body.Len() > maxBody {
		return errors.New("invalid request from the relay")
	}
	localCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	request, err := http.NewRequestWithContext(localCtx, job.Method, a.backend+job.Target, body)
	if err != nil {
		return a.sendError(ctx, job.ID, http.StatusBadGateway, "Invalid backend request")
	}
	request.Header = forwardHeaders(job.Header, false)
	response, err := a.local.Do(request)
	if err != nil {
		if timeout, ok := err.(interface{ Timeout() bool }); ok && timeout.Timeout() {
			return a.sendError(ctx, job.ID, http.StatusGatewayTimeout, "Backend timed out")
		}
		return a.sendError(ctx, job.ID, http.StatusBadGateway, "Backend unavailable")
	}
	defer response.Body.Close()
	metadata := responseMetadata{
		Status: response.StatusCode,
		Header: forwardHeaders(response.Header, job.Method == http.MethodHead),
	}
	mediaType, _, _ := mime.ParseMediaType(response.Header.Get("Content-Type"))
	if job.Method != http.MethodHead && supportsStream(response.StatusCode) && mediaType == "text/event-stream" {
		return a.sendStream(ctx, job.ID, metadata, response.Body)
	}
	if response.StatusCode < 200 {
		return a.sendError(ctx, job.ID, http.StatusBadGateway, "Invalid backend response")
	}
	timer := time.AfterFunc(10*time.Second, cancel)
	reply, err := readBounded(response.Body, maxBody)
	timer.Stop()
	if err != nil {
		if localCtx.Err() != nil {
			return a.sendError(ctx, job.ID, http.StatusGatewayTimeout, "Backend timed out")
		}
		return a.sendError(ctx, job.ID, http.StatusBadGateway, "Backend unavailable or response too large")
	}
	return a.sendResult(ctx, job.ID, metadata, reply)
}

func (a *agent) sendError(ctx context.Context, id string, status int, message string) error {
	return a.sendResult(ctx, id, responseMetadata{
		Status: status, Header: http.Header{"Content-Type": {"text/plain"}},
	}, []byte(message))
}

func (a *agent) sendResult(ctx context.Context, id string, metadata responseMetadata, body []byte) error {
	packet, err := encodePacket(metadata, body)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	response, err := a.post(ctx, a.routes.resultPrefix()+id, bytes.NewReader(a.cipher.seal(packet, []byte(resultReply+id))))
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusNoContent && response.StatusCode != http.StatusGone {
		return fmt.Errorf("result upload returned HTTP %d", response.StatusCode)
	}
	_, _ = io.Copy(io.Discard, response.Body)
	return nil
}

func (a *agent) sendStream(ctx context.Context, id string, metadata responseMetadata, body io.Reader) error {
	packet, err := encodePacket(metadata, nil)
	if err != nil {
		return err
	}
	var upload io.Reader = io.MultiReader(bytes.NewReader(packet), body)
	if a.cipher != nil {
		reader, writer := io.Pipe()
		defer reader.Close()
		go func() {
			writer.CloseWithError(a.cipher.writeStream(writer, body, packet, streamReply+id))
		}()
		upload = reader
	}
	response, err := a.post(ctx, a.routes.streamPrefix()+id, upload)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusNoContent && response.StatusCode != http.StatusGone {
		return fmt.Errorf("stream upload returned HTTP %d", response.StatusCode)
	}
	_, _ = io.Copy(io.Discard, response.Body)
	return nil
}
