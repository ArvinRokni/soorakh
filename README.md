# Soorakh

[فارسی](README.fa.md)

Soorakh forwards HTTP requests to a private service through a public relay. An agent next to the service polls the relay over an outbound connection, so the host running the service needs no inbound connection from the relay. Soorakh forwards ordinary HTTP responses and streams Server-Sent Events (SSE), including responses from OpenAI-compatible APIs.

```text
Client ── HTTP request ──> Relay <── outbound polling ── Agent
  C                          B                           A
                                                         │
                                                         └──> Private HTTP service
```

## Build

Build with Go 1.26 or later from the repository root. Use `-o soorakh.exe` on Windows.

```sh
go build -trimpath -o soorakh .
```

Copy the executable built for each server's operating system and architecture to the relay and agent hosts. Go is needed only on the build machine.

## Quick start on one machine

The commands below use a POSIX shell, OpenSSL, and curl. Start an HTTP service on `127.0.0.1:8080` and choose a path it serves, such as `/health`.

In a terminal, generate two tokens and start the relay and agent in the background.

```sh
export SOORAKH_AGENT_TOKEN="$(openssl rand -hex 32)"
export SOORAKH_CLIENT_TOKEN="$(openssl rand -hex 32)"
./soorakh relay --port 8081 &
relay_pid=$!
./soorakh agent http://127.0.0.1:8081 --backend http://127.0.0.1:8080 &
agent_pid=$!
```

From the same terminal, call the relay. It strips `/app` before forwarding the request.

```sh
curl --fail-with-body -H "X-Soorakh-Token: $SOORAKH_CLIENT_TOKEN" \
  http://127.0.0.1:8081/app/health
```

Stop the two processes with `kill "$agent_pid" "$relay_pid"` when you're done.

## Deploy with HTTPS

Each token is optional. If `SOORAKH_AGENT_TOKEN` is unset on the relay, its agent endpoints accept requests without a token. If `SOORAKH_CLIENT_TOKEN` is unset on the relay, `/app/` accepts requests without a token. An explicitly empty value is invalid.

Set `SOORAKH_AGENT_TOKEN` on the relay and agent hosts. Set a separate `SOORAKH_CLIENT_TOKEN` on the relay and client hosts. Each token must be at least 32 characters and use only letters, digits, `-`, or `_`.

Start the relay with a certificate valid for its public hostname.

```sh
./soorakh relay --listen 0.0.0.0 --port 8443 --cert fullchain.pem --key privkey.pem
```

Start the agent next to the private service, using the relay's HTTPS origin.

```sh
./soorakh agent https://relay.example.com:8443 --backend http://127.0.0.1:8080
```

Clients send `X-Soorakh-Token` to `https://relay.example.com:8443/app/<path>`. Use the same Soorakh release for both the agent and relay. If a reverse proxy on the relay host terminates TLS, keep Soorakh bound to loopback and point agents and clients at the proxy's HTTPS origin.

For a self-signed certificate, give the agent `--relay-ca relay-cert.pem` and pass `--cacert relay-cert.pem` to curl. Use the public certificate and a URL whose hostname or IP appears in the certificate's Subject Alternative Name.

To enable application-layer encryption in addition to HTTPS, generate a key with `openssl rand -hex 32`, set the same `SOORAKH_CRYPTO_KEY` on the relay and agent, and restart both. Soorakh encrypts and authenticates forwarded request and response data on the agent–relay connection with XChaCha20-Poly1305. The relay can read the forwarded data.

## OpenAI-compatible streaming

Point `--backend` at the API's origin, for example `http://127.0.0.1:8000`. Set the client's base URL to `https://relay.example.com:8443/app/v1` and send `X-Soorakh-Token` alongside the API's own `Authorization` header.

```sh
curl -N https://relay.example.com:8443/app/v1/chat/completions \
  -H "X-Soorakh-Token: $SOORAKH_CLIENT_TOKEN" \
  -H "Authorization: Bearer $LLM_API_KEY" \
  -H 'Content-Type: application/json' \
  --data '{"model":"YOUR_MODEL","messages":[{"role":"user","content":"Hello"}],"stream":true}'
```

If a reverse proxy sits in front of the relay, disable response buffering for `/app/` and request buffering for `/_soorakh/stream/`. Set proxy timeouts to allow long-lived streams.

## Limits

- Request bodies and ordinary response bodies are limited to 1 MiB each. Successful `text/event-stream` responses are streamed.
- The agent defaults to 8 concurrent requests and accepts `--concurrency` values from 1 to 32. A relay accepts up to 32 concurrent requests.
- The relay returns `503` if no agent worker picks up the request within 2 seconds. A request has up to 35 seconds from entering the queue for a response to start. An active stream may be idle for up to 120 seconds.
- The relay delivers each request at most once. A `504` can still mean that the private service received and processed the request.

## Tests

```sh
go test ./...
```
