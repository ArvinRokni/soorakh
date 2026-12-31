# Soorakh

[فارسی](README.fa.md)

Soorakh forwards HTTP requests to a private service through a public relay. An agent next to the service polls the relay over an outbound connection, so the host running the service needs no inbound connection from the relay. Soorakh forwards ordinary HTTP responses and streams Server-Sent Events (SSE), including responses from OpenAI-compatible APIs.

```text
Client ── HTTP request ──> Relay <── outbound polling ── Agent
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

### Local HTTP with a sample backend

Start a sample backend in a separate terminal. Keep it running for this example and the HTTPS example below.

```sh
demo_dir=$(mktemp -d)
printf 'soorakh-ok\n' > "$demo_dir/health"
python3 -m http.server 8080 --bind 127.0.0.1 --directory "$demo_dir"
```

Run the quick start above in another terminal. The request to `/app/health` should return `soorakh-ok`. Stop the relay and agent before switching scenarios.

### Local HTTPS with a self-signed certificate

With the sample backend still on port 8080, run the following in a shell from the repository root.

```sh
tls_dir=$(mktemp -d)
openssl req -x509 -newkey rsa:2048 -nodes -days 1 \
  -subj '/CN=localhost' -addext 'subjectAltName=IP:127.0.0.1' \
  -keyout "$tls_dir/key.pem" -out "$tls_dir/cert.pem"
export SOORAKH_AGENT_TOKEN="$(openssl rand -hex 32)"
export SOORAKH_CLIENT_TOKEN="$(openssl rand -hex 32)"
./soorakh relay --port 8443 --cert "$tls_dir/cert.pem" --key "$tls_dir/key.pem" &
relay_pid=$!
./soorakh agent https://127.0.0.1:8443 --relay-ca "$tls_dir/cert.pem" \
  --backend http://127.0.0.1:8080 &
agent_pid=$!
```

After the relay starts and the agent connects, run this in the same shell. Expect `soorakh-ok`. Stop the sample backend with Ctrl+C when finished.

```sh
curl --fail-with-body --cacert "$tls_dir/cert.pem" \
  -H "X-Soorakh-Token: $SOORAKH_CLIENT_TOKEN" https://127.0.0.1:8443/app/health
kill "$agent_pid" "$relay_pid"
```

## Command-line reference

| Command | Role |
| --- | --- |
| `soorakh agent RELAY_URL [flags]` | Polls the relay over an outbound connection and forwards requests to the local backend. Supply exactly one relay URL. The flags may also precede the URL. |
| `soorakh relay [flags]` | Listens for client requests under `/app/` and passes them to the agent. Takes no positional arguments. |
| `soorakh` | Prints the general usage help when run without arguments. |

| Command | Flag or argument | Default | Description |
| --- | --- | --- | --- |
| All | `-h`, `--help` | | Prints general usage before a command or command-specific help after `agent` or `relay`. |
| `agent` | `RELAY_URL` | Required | Relay origin, for example `https://relay.example.com:8443`. An HTTP(S) origin accepts a hostname or IP and optional port and trailing slash. Paths, credentials, query strings and fragments are invalid. |
| `agent` | `--backend URL` | `http://127.0.0.1:8080` | Origin of the service to forward requests to. Uses the same HTTP(S) origin rules as `RELAY_URL`. |
| `agent` | `--concurrency N` | `8` | Maximum number of requests the agent handles concurrently. Accepts positive integers. |
| `agent` | `--relay-ca PEM` | System trust store | Uses the specified PEM certificate file as the agent's trust roots for the relay connection. The URL must use HTTPS, and the certificate must match its hostname or IP. |
| `relay` | `--listen ADDRESS` | `127.0.0.1` | Address to bind. Use `0.0.0.0` to listen on all IPv4 interfaces. |
| `relay` | `--port PORT` | `8080` | Listening port. Accepts integers from `1` through `65535`. |
| `relay` | `--queue-capacity N` | `64` | Maximum number of requests the relay can read or hold while awaiting dispatch to an agent worker. Accepts positive integers. |
| `relay` | `--cert PEM` | Unset | Path to the PEM certificate chain for HTTPS. Supply it together with `--key`. |
| `relay` | `--key PEM` | Unset | Path to the PEM private key matching the certificate. Supply it together with `--cert`. |

Flags that take a value accept both `--port 8443` and `--port=8443` forms. A single leading dash also works, for example `-port 8443`.

### Environment variables

All three variables are optional. An explicitly empty value is invalid. Tokens must contain at least 32 characters using only ASCII letters, digits, `-` or `_`.

| Variable | Set on | When set | When unset on the relay |
| --- | --- | --- | --- |
| `SOORAKH_AGENT_TOKEN` | Agent and relay | Set the same token on both. The agent sends it as `X-Soorakh-Token` and the relay checks it on agent endpoints. | Agent endpoints accept requests without a token. |
| `SOORAKH_CLIENT_TOKEN` | Relay | Clients send the matching value as `X-Soorakh-Token` on requests to `/app/`. Use a different value from the agent token when both are configured. | `/app/` accepts requests without a token. |
| `SOORAKH_CRYPTO_KEY` | Agent and relay | Set the same 64-character hexadecimal key on both. Enables application-layer encryption and requires an HTTPS relay URL on the agent. | Application-layer encryption is disabled. Leave the variable unset on the agent as well. |

### Custom paths

Use `--app-prefix` on the relay to change the client-facing prefix. Set the same control prefix and endpoint names on both processes. The defaults are `/app`, `/_soorakh`, `poll`, `result`, and `stream`.

```sh
./soorakh relay --port 8081 --app-prefix /api/gateway --control-prefix /ops/channel \
  --poll-endpoint fetch --result-endpoint reply --stream-endpoint events &
./soorakh agent http://127.0.0.1:8081 --backend http://127.0.0.1:8080 \
  --control-prefix /ops/channel --poll-endpoint fetch --result-endpoint reply --stream-endpoint events &
curl --fail-with-body -H "X-Soorakh-Token: $SOORAKH_CLIENT_TOKEN" \
  http://127.0.0.1:8081/api/gateway/health
```

Prefixes start with `/` and have no trailing slash. The public and control prefixes must not overlap. Endpoint names must be distinct single segments. Segments accept letters, digits, underscores, and hyphens. If you use a reverse proxy, forward both prefixes and update any buffering rules to match the new paths.

### Connection modes

| Mode | Relay configuration | Agent configuration |
| --- | --- | --- |
| Direct HTTP | Omit `--cert` and `--key`. | Use an `http://` relay URL. |
| Direct HTTPS | Supply both `--cert` and `--key`. | Use an `https://` relay URL. Supply `--relay-ca` if the relay's certificate needs a custom trust root. |
| HTTPS through a reverse proxy | Run the relay over HTTP on loopback and terminate TLS at the proxy. | Use the proxy's `https://` URL. |
| HTTPS with application-layer encryption | Use direct or proxied HTTPS and set `SOORAKH_CRYPTO_KEY`. | Use an `https://` URL and set the same key. Encryption applies to the agent–relay connection. |

## Deploy with HTTPS

For a public relay, configure both tokens using the environment variable table above.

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

### Separate hosts with TLS at a reverse proxy

On the relay host, configure both tokens and start the relay on loopback. Configure your reverse proxy on the same host to serve `https://relay.example.com` and forward all paths to `http://127.0.0.1:8081` without rewriting them.

```sh
./soorakh relay --listen 127.0.0.1 --port 8081
```

On the private host, set the same `SOORAKH_AGENT_TOKEN` and start the agent next to the backend.

```sh
./soorakh agent https://relay.example.com --backend http://127.0.0.1:8080
```

From a client with `SOORAKH_CLIENT_TOKEN` set, check the backend’s `/health` endpoint. Substitute the actual public hostname and a path served by your backend.

```sh
curl --fail-with-body -H "X-Soorakh-Token: $SOORAKH_CLIENT_TOKEN" \
  https://relay.example.com/app/health
```

## OpenAI-compatible streaming

Point `--backend` at the API's origin, for example `http://127.0.0.1:8000`. Set the client's base URL to `https://relay.example.com:8443/app/v1` and send `X-Soorakh-Token` alongside the API's own `Authorization` header.

| Model configuration | How it works |
| --- | --- |
| Available models | The backend determines which model IDs are available. If it exposes `GET /v1/models`, query it through the relay at `GET /app/v1/models`. |
| Model selection | Replace `YOUR_MODEL` with a model ID accepted by the backend. Soorakh forwards the request body with the supplied `model` value. |

```sh
curl -N https://relay.example.com:8443/app/v1/chat/completions \
  -H "X-Soorakh-Token: $SOORAKH_CLIENT_TOKEN" \
  -H "Authorization: Bearer $LLM_API_KEY" \
  -H 'Content-Type: application/json' \
  --data '{"model":"YOUR_MODEL","messages":[{"role":"user","content":"Hello"}],"stream":true}'
```

If a reverse proxy sits in front of the relay, disable response buffering for `/app/` and request buffering for `/_soorakh/stream/`. Set proxy timeouts to allow long-lived streams.

## Logs and troubleshooting

Both commands write timestamped logs to standard error. Append `2>> relay.log` or `2>> agent.log` to the corresponding command to keep the logs in a file.

To verify the connection, send a request through `/app/` and look for `agent upload accepted` and `relay request` with the same `request_id`. Check the HTTP `status` and the relay's `outcome`. The relay also records total and queue time in milliseconds. A stream uses `stream=true`, and its relay outcome is logged when it ends. A cancelled request may have `status=0` if no headers were sent.

For a relay-generated 503, look for `queue_full` or `no_agent_worker`. For a 502 or 504, match the ID to the agent logs to check for a backend failure or a failed upload. The relay records protocol and authentication rejections, and the agent records its first successful poll. Request paths, query strings, headers, bodies, token values, and key contents are omitted.

## Limits

- Request bodies and ordinary response bodies are limited to 1 MiB each. Successful `text/event-stream` responses are streamed.
- The agent defaults to 8 concurrent requests. Set `--concurrency` to any positive integer to change the worker count.
- The relay reserves a queue slot before reading the request body. A full queue returns `503` immediately. Once the body is read, the relay returns `503` if no agent worker picks up the request within 2 seconds. A response must start within 35 seconds of the body being read. An active stream may be idle for up to 120 seconds.
- The relay delivers each request at most once. A `504` can still mean that the private service received and processed the request.

## Tests

```sh
go test ./...
```
