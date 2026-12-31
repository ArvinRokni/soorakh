package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"io"
	"mime"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type relay struct {
	routes      controlRoutes
	appPrefix   string
	cipher      *channelCipher
	agentToken  string
	clientToken string
	waiting     chan *relayJob
	slots       chan struct{}
	jobs        sync.Map
}

type relayJob struct {
	packet   []byte
	reply    chan relayReply
	done     <-chan struct{}
	accepted atomic.Bool
}

type relayReply struct {
	metadata responseMetadata
	body     []byte
	stream   io.Reader
	finished chan bool
}

func newRelay(agentToken, clientToken string, cipher *channelCipher, appPrefix string, routes controlRoutes) *relay {
	return &relay{
		routes: routes, appPrefix: appPrefix,
		cipher: cipher, agentToken: agentToken, clientToken: clientToken,
		waiting: make(chan *relayJob), slots: make(chan struct{}, maxConcurrency),
	}
}

func authorized(request *http.Request, token string) bool {
	return token == "" || subtle.ConstantTimeCompare([]byte(request.Header.Get(tokenHeader)), []byte(token)) == 1
}

func (r *relay) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	if strings.HasPrefix(req.RequestURI, r.appPrefix+"/") {
		r.proxy(w, req)
		return
	}
	if req.Method != http.MethodPost || !strings.HasPrefix(req.URL.Path, r.routes.prefix+"/") {
		http.NotFound(w, req)
		return
	}
	w.Header().Set(versionHeader, wireVersion)
	if !authorized(req, r.agentToken) {
		http.Error(w, "Invalid relay token", http.StatusUnauthorized)
		return
	}
	mode := ""
	if r.cipher != nil {
		mode = cryptoVersion
	}
	if req.Header.Get(versionHeader) != wireVersion || req.Header.Get(cryptoHeader) != mode {
		http.Error(w, "Agent protocol or encryption mode does not match the relay", http.StatusConflict)
		return
	}
	switch {
	case req.URL.Path == r.routes.pollPath():
		r.poll(w, req)
	case strings.HasPrefix(req.URL.Path, r.routes.resultPrefix()):
		r.upload(w, req, strings.TrimPrefix(req.URL.Path, r.routes.resultPrefix()), false)
	case strings.HasPrefix(req.URL.Path, r.routes.streamPrefix()):
		r.upload(w, req, strings.TrimPrefix(req.URL.Path, r.routes.streamPrefix()), true)
	default:
		http.NotFound(w, req)
	}
}

func (r *relay) proxy(w http.ResponseWriter, req *http.Request) {
	if !authorized(req, r.clientToken) {
		http.Error(w, "Invalid relay token", http.StatusUnauthorized)
		return
	}
	if req.Method == http.MethodConnect || req.Header.Get("Upgrade") != "" {
		http.Error(w, "HTTP upgrades are unavailable", http.StatusNotImplemented)
		return
	}
	select {
	case r.slots <- struct{}{}:
		defer func() { <-r.slots }()
	default:
		http.Error(w, "Relay is busy", http.StatusServiceUnavailable)
		return
	}

	control := http.NewResponseController(w)
	_ = control.SetReadDeadline(time.Now().Add(10 * time.Second))
	body, err := readBounded(req.Body, maxBody)
	_ = control.SetReadDeadline(time.Time{})
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			http.Error(w, "Request body too large", http.StatusRequestEntityTooLarge)
		} else {
			http.Error(w, "Could not read request body", http.StatusRequestTimeout)
		}
		return
	}
	var identifier [16]byte
	rand.Read(identifier[:])
	id := hex.EncodeToString(identifier[:])
	packet, err := encodePacket(requestMetadata{
		ID: id, Method: req.Method, Target: req.RequestURI[len(r.appPrefix):],
		Header: forwardHeaders(req.Header, false),
	}, body)
	if err != nil {
		http.Error(w, "Request headers too large", http.StatusRequestHeaderFieldsTooLarge)
		return
	}

	jobCtx, cancel := context.WithCancel(req.Context())
	defer cancel()
	job := &relayJob{packet: packet, reply: make(chan relayReply, 1), done: jobCtx.Done()}
	r.jobs.Store(id, job)
	defer r.jobs.Delete(id)
	timer := time.NewTimer(queueTimeout)
	defer timer.Stop()
	deadline := time.Now().Add(responseTimeout)
	select {
	case r.waiting <- job:
	case <-timer.C:
		http.Error(w, "No worker became available on the agent", http.StatusServiceUnavailable)
		return
	case <-jobCtx.Done():
		return
	}
	timer.Reset(time.Until(deadline))
	var reply relayReply
	select {
	case reply = <-job.reply:
	case <-timer.C:
		http.Error(w, "No response from the agent before the deadline", http.StatusGatewayTimeout)
		return
	case <-jobCtx.Done():
		return
	}
	copyHeaders(w.Header(), forwardHeaders(reply.metadata.Header, req.Method == http.MethodHead))
	if reply.stream == nil {
		w.WriteHeader(reply.metadata.Status)
		_, _ = w.Write(reply.body)
		return
	}
	streamToClient(w, reply)
}

func (r *relay) poll(w http.ResponseWriter, req *http.Request) {
	var challenge []byte
	control := http.NewResponseController(w)
	if r.cipher != nil {
		_ = control.SetReadDeadline(time.Now().Add(10 * time.Second))
		proof, err := readBounded(req.Body, 128)
		_ = control.SetReadDeadline(time.Time{})
		if err == nil {
			challenge, err = r.cipher.open(proof, []byte(pollProof))
		}
		if err != nil || len(challenge) != 32 {
			http.Error(w, "Invalid agent encryption proof", http.StatusForbidden)
			return
		}
	}
	timer := time.NewTimer(pollTimeout)
	defer timer.Stop()
	var packet []byte
	select {
	case job := <-r.waiting:
		packet, job.packet = job.packet, nil
	case <-timer.C:
		if r.cipher == nil {
			w.Header().Set("Cache-Control", "no-store")
			w.WriteHeader(http.StatusNoContent)
			return
		}
	case <-req.Context().Done():
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/octet-stream")
	_ = control.SetWriteDeadline(time.Now().Add(10 * time.Second))
	_, _ = w.Write(r.cipher.seal(packet, append([]byte(pollReply), challenge...)))
}

func (r *relay) upload(w http.ResponseWriter, req *http.Request, id string, streaming bool) {
	value, exists := r.jobs.Load(id)
	if !exists {
		closeUpload(w, req, http.StatusGone)
		return
	}
	job := value.(*relayJob)
	control := http.NewResponseController(w)
	_ = control.SetReadDeadline(time.Now().Add(10 * time.Second))
	var reply relayReply
	var reader io.Reader
	var streamReader *idleReader
	var err error
	if streaming {
		streamReader = &idleReader{reader: req.Body, control: control, timeout: 10 * time.Second}
		reader = streamReader
		if r.cipher != nil {
			reader, err = r.cipher.openStream(reader, streamReply+id)
		}
	} else {
		var packet []byte
		packet, err = readBounded(req.Body, maxPacket)
		if err == nil {
			packet, err = r.cipher.open(packet, []byte(resultReply+id))
		}
		reader = bytes.NewReader(packet)
	}
	if err == nil {
		err = decodeMetadata(reader, &reply.metadata)
	}
	if err != nil || reply.metadata.Status < 200 || reply.metadata.Status > 599 {
		closeUpload(w, req, http.StatusBadRequest)
		return
	}
	if streaming {
		mediaType, _, _ := mime.ParseMediaType(reply.metadata.Header.Get("Content-Type"))
		if mediaType != "text/event-stream" || !supportsStream(reply.metadata.Status) {
			closeUpload(w, req, http.StatusBadRequest)
			return
		}
		reply.stream = reader
		reply.finished = make(chan bool, 1)
		streamReader.timeout = streamIdle
	} else {
		reply.body, err = readBounded(reader, maxBody)
		if err != nil {
			closeUpload(w, req, http.StatusBadRequest)
			return
		}
		_ = control.SetReadDeadline(time.Time{})
	}
	if !job.accepted.CompareAndSwap(false, true) {
		closeUpload(w, req, http.StatusGone)
		return
	}
	select {
	case <-job.done:
		closeUpload(w, req, http.StatusGone)
		return
	default:
		job.reply <- reply
	}
	if streaming {
		select {
		case ok := <-reply.finished:
			if !ok {
				closeUpload(w, req, http.StatusGone)
				return
			}
		case <-job.done:
			closeUpload(w, req, http.StatusGone)
			return
		case <-req.Context().Done():
			return
		}
	}
	_ = control.SetReadDeadline(time.Time{})
	w.WriteHeader(http.StatusNoContent)
}

func closeUpload(w http.ResponseWriter, req *http.Request, status int) {
	if req.ProtoMajor == 1 {
		w.Header().Set("Connection", "close")
		_ = http.NewResponseController(w).EnableFullDuplex()
	}
	http.Error(w, http.StatusText(status), status)
}

type idleReader struct {
	reader  io.Reader
	control *http.ResponseController
	timeout time.Duration
}

func (r *idleReader) Read(p []byte) (int, error) {
	_ = r.control.SetReadDeadline(time.Now().Add(r.timeout))
	return r.reader.Read(p)
}

func supportsStream(status int) bool {
	return status >= 200 && status < 300 && status != http.StatusNoContent && status != http.StatusResetContent
}

func streamToClient(w http.ResponseWriter, reply relayReply) {
	complete := false
	defer func() { reply.finished <- complete }()
	control := http.NewResponseController(w)
	w.Header().Set("X-Accel-Buffering", "no")
	if w.Header().Get("Cache-Control") == "" {
		w.Header().Set("Cache-Control", "no-cache, no-transform")
	}
	_ = control.SetWriteDeadline(time.Now().Add(streamIdle))
	w.WriteHeader(reply.metadata.Status)
	if err := control.Flush(); err != nil {
		panic(http.ErrAbortHandler)
	}
	data := make([]byte, streamChunkSize)
	for {
		n, err := reply.stream.Read(data)
		if n > 0 {
			_ = control.SetWriteDeadline(time.Now().Add(streamIdle))
			if _, writeErr := w.Write(data[:n]); writeErr != nil {
				panic(http.ErrAbortHandler)
			}
			if flushErr := control.Flush(); flushErr != nil {
				panic(http.ErrAbortHandler)
			}
		}
		if err == io.EOF {
			complete = true
			_ = control.SetWriteDeadline(time.Time{})
			return
		}
		if err != nil {
			panic(http.ErrAbortHandler)
		}
	}
}
