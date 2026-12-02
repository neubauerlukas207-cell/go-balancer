# go-balancer

[![CI](https://github.com/neubauerlukas207-cell/go-balancer/actions/workflows/ci.yml/badge.svg)](https://github.com/neubauerlukas207-cell/go-balancer/actions/workflows/ci.yml)

HTTP (L7) reverse proxy a load balancer v Go **jen se standardní knihovnou**. Umí round-robin, least-connections a vážené rozdělování, aktivní health checky s exponenciálním backoffem, **circuit breaker** pro každý backend, opakování idempotentních požadavků na jiném backendu, graceful shutdown a metriky pro Prometheus.

```
$ ./bin/balancer -config examples/balancer.json &
$ for i in 1 2 3 4; do curl -s localhost:8080/hello; done
a GET /hello (request #1)
b GET /hello (request #1)
a GET /hello (request #2)
b GET /hello (request #2)

$ kill $PID_A                                        # výpadek backendu a
$ for i in 1 2 3 4 5; do curl -s localhost:8080/hello; done   # klient chybu nevidí
b GET /hello (request #3)
b GET /hello (request #4)
b GET /hello (request #5)
b GET /hello (request #6)
b GET /hello (request #7)

$ curl -s localhost:9090/metrics | grep -E 'upstream|breaker_state'
balancer_upstream_requests_total{backend="a",code="200"} 2
balancer_upstream_requests_total{backend="a",code="error"} 3
balancer_upstream_requests_total{backend="b",code="200"} 7
balancer_circuit_breaker_state{backend="a"} 1
balancer_circuit_breaker_state{backend="b"} 0
```

## Jak to funguje

```
                  ┌───────────────────────────── go-balancer ─────────────────────────────┐
 klient ──HTTP──► │ Proxy ──► Pool.Pick ──► Strategy (RR / least-conn / weighted)          │ ──► backend a
                  │   │          │                                                         │ ──► backend b
                  │   │          └─ jen backendy: zdravé ∧ breaker pustí ∧ ještě nezkoušené│ ──► backend c
                  │   ├─ chyba spojení / 502/503/504 → Breaker.Failure, retry jinde        │
                  │   └─ odpověď → Breaker.Success, streamování klientovi                   │
                  │                                                                        │
                  │ HealthChecker: goroutina na backend, GET /healthz, backoff 1×,2×,4×…   │
                  │ Admin :9090 → /metrics (Prometheus), /status (JSON), /healthz          │
                  └────────────────────────────────────────────────────────────────────────┘
```

| Část | Soubor | Co dělá |
|---|---|---|
| Strategie | `internal/balancer/strategy.go` | round-robin s atomickým čítačem; least-connections s rotací při shodě; **smooth weighted round-robin** (jako nginx: váhy 5,1,1 → `aabacaa`, ne `aaaaabc`) |
| Pool | `internal/balancer/pool.go` | vybere jen dostupné backendy a rezervuje je v breakeru; v half-open stavu vyhraje zkušební požadavek jen jeden volající |
| Circuit breaker | `internal/balancer/breaker.go` | closed → po N chybách po sobě open → po timeoutu half-open (jeden zkušební požadavek) → closed / znovu open |
| Health checky | `internal/balancer/health.go` | hystereze (backend spadne po `unhealthy_threshold` neúspěších, vrátí se po `healthy_threshold` úspěších), mrtvý backend se zkouší s exponenciálním backoffem až do `max_backoff` |
| Proxy | `internal/balancer/proxy.go` | přepis URL, `X-Forwarded-For/Host/Proto`, odstranění hop-by-hop hlaviček (i těch jmenovaných v `Connection`), streamování odpovědí neznámé délky s flush |
| Metriky | `internal/metrics/` | vlastní minimální klient: counter, histogram, gauge počítaný při scrapu; textový formát 0.0.4 |
| Server | `internal/balancer/balancer.go` | dva listenery (proxy + admin), graceful shutdown, konec health checků |

### Kdy se požadavek opakuje

| Situace | GET, HEAD, PUT, DELETE, OPTIONS | POST, PATCH |
|---|---|---|
| spojení se nepodařilo navázat (backend požadavek nikdy neviděl) | retry na jiném backendu | **retry** |
| spojení spadlo po odeslání požadavku | retry | 502 – backend mohl požadavek provést |
| backend vrátil 502 / 503 / 504 | retry, když selžou všechny → poslední odpověď backendu | odpověď backendu |
| backend vrátil 500 nebo 4xx | předá se klientovi (chyba aplikace, ne výpadek) | předá se |
| žádný backend není dostupný | 503 | 503 |

Tělo požadavku se kvůli opakování drží v paměti do `retry.max_body_bytes` (výchozí 1 MiB). Větší tělo se streamuje rovnou na backend a takový požadavek se už neopakuje. Každý backend se v rámci jednoho požadavku zkusí nejvýš jednou.

### Graceful shutdown

Na `SIGINT`/`SIGTERM` balancer zavře listenery (nová spojení jsou odmítnuta), počká na rozběhnuté požadavky nejvýš `timeouts.shutdown`, ukončí health checky a zavře nečinná spojení na backendy. Druhý signál proces ukončí hned.

## Konfigurace

JSON (YAML by potřeboval knihovnu mimo standardní). Neznámé klíče jsou chyba, takže překlep nepropadne tiše na výchozí hodnotu, a validace hlásí všechny problémy najednou.

```json
{
  "listen": ":8080",
  "admin_listen": ":9090",
  "strategy": "weighted",
  "backends": [
    { "name": "a", "url": "http://10.0.0.1:9001", "weight": 3 },
    { "name": "b", "url": "http://10.0.0.2:9001" }
  ],
  "health_check":    { "path": "/healthz", "interval": "5s", "timeout": "2s", "max_backoff": "1m",
                       "healthy_threshold": 2, "unhealthy_threshold": 3 },
  "circuit_breaker": { "failure_threshold": 5, "open_timeout": "30s" },
  "retry":           { "max_attempts": 3, "max_body_bytes": 1048576 },
  "timeouts":        { "dial": "3s", "response_header": "30s", "shutdown": "15s" }
}
```

Všechno kromě `backends[].url` má výchozí hodnotu (ta jsou uvedená výše). `balancer -check -config x.json` jen ověří konfiguraci.

### Metriky

| Metrika | Typ | Popis |
|---|---|---|
| `balancer_requests_total{code}` | counter | odpovědi klientům |
| `balancer_request_duration_seconds` | histogram | celková doba požadavku včetně retry |
| `balancer_upstream_requests_total{backend,code}` | counter | jednotlivé pokusy; `code="error"` = bez odpovědi |
| `balancer_retries_total` | counter | opakované pokusy |
| `balancer_health_checks_total{backend,result}` | counter | výsledky health checků |
| `balancer_circuit_breaker_transitions_total{backend,to}` | counter | změny stavu breakeru |
| `balancer_backend_up{backend}` | gauge | 1 = prochází health checky |
| `balancer_backend_active_requests{backend}` | gauge | rozběhnuté požadavky |
| `balancer_circuit_breaker_state{backend}` | gauge | 0 closed, 1 open, 2 half-open |

## Spuštění

Potřeba je Go 1.26+.

```bash
go build -o bin/ ./cmd/...                         # balancer + dummy backend
./bin/dummy -addr :9001 -name a &
./bin/dummy -addr :9002 -name b &
./bin/balancer -config examples/balancer.json
```

Nebo v Dockeru (balancer + dva backendy, váhy 3:1):

```bash
docker compose up --build
curl localhost:8080/
curl localhost:9090/metrics
```

## Testy

```bash
go test -race ./...
./scripts/smoke.sh        # po go build -o bin/ ./cmd/...
```

Testy běží proti skutečným `httptest` backendům přes skutečný HTTP stack:

- **Rozložení zátěže** – přesné pořadí round-robinu, váhy 3:1 dají přesně 300/100, least-connections pošle na „zaseknutý“ backend jen 1 z 10 požadavků (round-robin by poslal 5).
- **Výpadek backendu** – mrtvý backend (connection refused) i backend vracející 503: klient dostane vždy 200, breaker se otevře přesně po `failure_threshold` chybách a pak už se na mrtvý backend nechodí; health check backend vyřadí a backoff opravdu zředí sondy.
- **Návrat backendu** – po opravě ho health checky vrátí do rotace (znovu přesně 5 z 10), breaker po `open_timeout` pustí jeden zkušební požadavek a zavře se (testováno s řízenými hodinami).
- **Retry sémantika** – POST se po odeslání neopakuje, po connection refused ano; tělo PUT se při opakování pošle znovu celé; velké chunked tělo se streamuje bez retry; 500 se neopakuje a nepočítá se jako výpadek.
- **Souběh** – 32 goroutin × 50 požadavků pro každou strategii pod `-race`, přesné součty pro round-robin i váhy, čítače rozběhnutých požadavků se vrátí na 0.
- **Graceful shutdown** – po zrušení kontextu se listener zavře, rozběhnutý požadavek doběhne s 200 a `Serve` vrátí `nil`; když nedoběhne, vyprší `timeouts.shutdown`.
- **Proxy a metriky** – přepis cesty a hlaviček, odstranění hop-by-hop hlaviček, flush streamované odpovědi, přesný výstup formátu Prometheus včetně escapování.

Že testy něco hlídají, jsem ověřil zanesenými chybami (např. `>=` místo `>` v ladění vážené strategie, breaker, který se po úspěchu nezavře, retry i pro POST) – pokaždé spadly.

CI (GitHub Actions) spouští `gofmt`, `go vet`, testy s `-race`, smoke test (2 dummy backendy + balancer, střídání přes `curl`, výpadek backendu, metriky, SIGTERM) a sestaví Docker image, který otestuje přes `docker compose`.

## Omezení a další kroky

Nepodporuje WebSockety (`Upgrade`) ani HTTP trailery, TLS se ukončuje jinde (na backendy `https` umí), konfigurace se nenačítá znovu za běhu a není sticky session. Dalšími kroky by byly hot reload konfigurace přes `SIGHUP`, consistent hashing pro sticky sessions a rate limiting na klienta.
