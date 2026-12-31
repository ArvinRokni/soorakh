package main

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"
)

const (
	maxBody         = 1 << 20
	maxMetadata     = 64 << 10
	maxPacket       = maxBody + maxMetadata + 128
	streamChunkSize = 32 << 10
	maxConcurrency  = 32
	defaultWorkers  = 8
	queueTimeout    = 2 * time.Second
	responseTimeout = 35 * time.Second
	pollTimeout     = 20 * time.Second
	streamIdle      = 120 * time.Second

	tokenHeader   = "X-Soorakh-Token"
	versionHeader = "X-Soorakh-Protocol"
	cryptoHeader  = "X-Soorakh-Encryption"
	wireVersion   = "go-v1"
	cryptoVersion = "xchacha20poly1305-v1"
	pollPath      = "/_soorakh/poll"
	resultPrefix  = "/_soorakh/result/"
	streamPrefix  = "/_soorakh/stream/"
	pollProof     = "soorakh-go-v1/poll-proof"
	pollReply     = "soorakh-go-v1/poll-reply/"
	resultReply   = "soorakh-go-v1/result/"
	streamReply   = "soorakh-go-v1/stream/"
)

type requestMetadata struct {
	ID     string
	Method string
	Target string
	Header http.Header
}

type responseMetadata struct {
	Status int
	Header http.Header
}

func encodePacket(metadata any, body []byte) ([]byte, error) {
	head, err := json.Marshal(metadata)
	if err != nil {
		return nil, err
	}
	if len(head) > maxMetadata || len(body) > maxBody {
		return nil, errors.New("HTTP message is too large")
	}
	packet := make([]byte, 4, 4+len(head)+len(body))
	binary.BigEndian.PutUint32(packet, uint32(len(head)))
	packet = append(packet, head...)
	return append(packet, body...), nil
}

func decodeMetadata(reader io.Reader, metadata any) error {
	var prefix [4]byte
	if _, err := io.ReadFull(reader, prefix[:]); err != nil {
		return err
	}
	size := binary.BigEndian.Uint32(prefix[:])
	if size == 0 || size > maxMetadata {
		return errors.New("invalid metadata size")
	}
	head := make([]byte, size)
	if _, err := io.ReadFull(reader, head); err != nil {
		return err
	}
	return json.Unmarshal(head, metadata)
}

func readBounded(reader io.Reader, limit int64) ([]byte, error) {
	body, err := io.ReadAll(io.LimitReader(reader, limit+1))
	if err == nil && int64(len(body)) > limit {
		return nil, &http.MaxBytesError{Limit: limit}
	}
	return body, err
}

func forwardHeaders(header http.Header, keepLength bool) http.Header {
	cloned := make(http.Header, len(header))
	for name, values := range header {
		key := http.CanonicalHeaderKey(name)
		cloned[key] = append(cloned[key], values...)
	}
	for _, line := range cloned.Values("Connection") {
		for _, name := range strings.Split(line, ",") {
			cloned.Del(strings.TrimSpace(name))
		}
	}
	for _, name := range []string{
		"Connection", "Keep-Alive", "Proxy-Authenticate", "Proxy-Authorization",
		"Proxy-Connection", "Te", "Trailer", "Transfer-Encoding", "Upgrade", "Expect", "Host",
		"Forwarded", "X-Forwarded-For", "X-Forwarded-Host", "X-Forwarded-Port", "X-Forwarded-Proto",
		tokenHeader, versionHeader, cryptoHeader, "X-Soorakh-Status",
	} {
		cloned.Del(name)
	}
	if !keepLength {
		cloned.Del("Content-Length")
	}
	return cloned
}

func copyHeaders(dst, src http.Header) {
	for name, values := range src {
		dst[name] = values
	}
}
