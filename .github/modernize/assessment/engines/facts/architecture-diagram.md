# Architecture Diagram

Fluxgate is a Go gateway between streaming clients and LLM providers. These diagrams show the deployed request path, the optional operations stack, and how the main Go packages work together.

## Application Architecture

<!-- mermaid-checked: no \n, no em-dash/en-dash, no {} in labels, subgraphs are id["label"], arrows are |"label"|, all subgraphs closed by end, ids unique -->
```mermaid
flowchart TD
    subgraph AClients["Clients and test traffic"]
        AClient["LLM client"]
        ALoadgen["Load generator"]
    end

    subgraph AConfig["Configuration"]
        AFile[("YAML config file")]
        AEnv["Environment overrides"]
        AValidated["Defaults and validation"]
    end

    subgraph AGateway["Fluxgate process"]
        AMain["Startup and wiring"]
        APublic["Public listener HTTP1 and h2c"]
        AMiddleware["Request ID recovery tracing logs"]
        AHandler["Chat completion handler"]
        AHTTPError["HTTP JSON errors"]
        AAdmin["Admin listener"]
        AAdminRoutes["Metrics health readiness pprof"]
    end

    subgraph AAdmission["Admission and upstream routing"]
        ADecode["Decode and validate request"]
        ATenant["Extract tenant identity"]
        AEstimate["Estimate prompt and reserve output"]
        ALimiter["RPM and TPM limiter"]
        AState[("In-memory tenant buckets")]
        ALease["Token lease and final accounting"]
        ARouter["Priority router and pre-token failover"]
        ABreaker["Per-upstream circuit breakers"]
        ACodec["Provider codecs and SSE scanner"]
        AStream["Committed canonical event stream"]
    end

    subgraph ADelivery["Client stream delivery"]
        ARing["Pooled per-request event ring"]
        APump["Backpressure and write pump"]
        AResponse["OpenAI-style SSE response"]
    end

    subgraph AProviders["Inference endpoints"]
        AOpenAI["OpenAI provider"]
        AAnthropic["Anthropic provider"]
        AGemini["Gemini provider"]
        AMock["Mock providers for tests"]
    end

    subgraph AObservability["Monitoring and tracing"]
        ARegistry["Dedicated Prometheus registry"]
        ABufferCounters["Process-wide buffer counters"]
        AProm[("Prometheus time series")]
        AGrafana["Grafana dashboard"]
        ATrace["OpenTelemetry tracing"]
        ACollector["OTLP collector and Jaeger"]
    end

    subgraph AOptional["Optional rate store"]
        ARedis[("Redis Lua backend")]
    end

    AFile -->|"YAML settings"| AValidated
    AEnv -->|"environment settings"| AValidated
    AValidated -->|"validated config"| AMain
    AMain -->|"starts"| APublic
    AMain -->|"starts"| AAdmin
    AMain -->|"creates"| ALimiter
    AMain -->|"creates"| ARouter
    AMain -->|"creates"| ARegistry
    AMain -->|"sets up"| ATrace

    AClient -->|"chat request"| APublic
    ALoadgen -->|"benchmark traffic"| APublic
    APublic -->|"wraps request"| AMiddleware
    AMiddleware -->|"calls route"| AHandler
    AHandler -->|"decode body"| ADecode
    ADecode -->|"valid request"| ATenant
    ATenant -->|"tenant identity"| AEstimate
    AEstimate -->|"prompt and output estimate"| ALimiter
    ALimiter -->|"checks and updates"| AState
    ALimiter -->|"returns reservation"| ALease
    ALimiter -->|"rejects with headers"| AHTTPError
    AHandler -->|"writes pre-stream error"| AHTTPError
    AHTTPError -->|"HTTP response"| AClient

    AHandler -->|"admitted request"| ARouter
    ARouter -->|"gets permit"| ABreaker
    ARouter -->|"encodes and scans provider stream"| ACodec
    ACodec -->|"provider request"| AOpenAI
    ACodec -->|"provider request"| AAnthropic
    ACodec -->|"provider request"| AGemini
    ARouter -.->|"test endpoint"| AMock
    AOpenAI -->|"SSE frames"| ACodec
    AAnthropic -->|"SSE frames"| ACodec
    AGemini -->|"SSE frames"| ACodec
    AMock -->|"test SSE frames"| ACodec
    ACodec -->|"canonical events"| AStream
    ARouter -->|"pins selected provider"| AStream

    AHandler -->|"starts stream pump"| APump
    APump -->|"runs producer"| AStream
    AStream -->|"pushes events"| ARing
    ARing -->|"pops events"| APump
    APump -->|"writes and flushes"| AResponse
    AResponse -->|"streamed response"| AClient
    AHandler -->|"commits measured usage"| ALease
    ALease -->|"refunds unused TPM"| AState

    AAdmin -->|"serves admin routes"| AAdminRoutes
    AAdminRoutes -->|"exposes metrics"| ARegistry
    AProm -->|"scrapes metrics"| AAdminRoutes
    AGrafana -->|"queries"| AProm
    ARing -->|"updates buffer counters"| ABufferCounters
    APump -->|"updates buffer counters"| ABufferCounters
    ARegistry -->|"reads buffer counters"| ABufferCounters
    ARegistry -->|"reads limiter stats"| ALimiter
    ARegistry -->|"reads breaker state"| ABreaker
    ATrace -->|"exports traces when configured"| ACollector

    ALimiter -.->|"optional build-tag backend only"| ARedis
```

### Technology Stack Summary

| Layer | Technology | Version | Purpose |
|---|---|---:|---|
| Runtime | Go | 1.26.0 | Gateway, router, limiter, streaming, and test tools |
| HTTP | Go `net/http` | Go 1.26.0 | HTTP/1.1, h2c, streaming handlers, and transports |
| Configuration | `gopkg.in/yaml.v3` | 3.0.1 | YAML parsing, defaults, environment overrides, and validation |
| Provider streams | Go implementation | - | OpenAI, Anthropic, and Gemini request and SSE codecs |
| Rate limiting | In-memory sharded buckets | - | Per-tenant RPM and TPM admission with usage reconciliation |
| Optional rate limiting | `go-redis/v9` and Redis | 9.21.0 and 7 | Lua-backed shared buckets; not wired into gateway configuration |
| Metrics | Prometheus Go client | 1.25.0 | Dedicated registry and scrape endpoint |
| Tracing | OpenTelemetry and OTLP HTTP exporter | 1.48.0 | W3C trace context and optional trace export |
| Operations stack | Prometheus, Grafana, Jaeger | 2.55.1, 11.3.0, 1.62.0 | Optional Docker Compose monitoring and trace viewing |

### Data Storage & External Services

Fluxgate has no application database. The running gateway keeps tenant rate-limit buckets in memory, so that state is local to one process and is lost on restart. A Redis Lua limiter exists behind a build tag for tests, but the gateway currently creates the in-memory limiter. YAML files and environment variables provide configuration and API-key values; unknown YAML fields are rejected. The gateway extracts a tenant identity but does not verify the token secret, so deployments need a trusted authentication layer in front. Inference calls go to configured OpenAI, Anthropic, or Gemini endpoints; mock upstreams are used for tests and benchmarks. In the optional Compose stack, Prometheus scrapes the admin listener, Grafana reads Prometheus, and an OTLP endpoint can send traces to Jaeger.

### Key Architectural Decisions

- Provider codecs turn different upstream formats into one canonical event stream and an OpenAI-style client response.
- Failover is limited to the time before the first upstream content or tool event. After that, the stream stays with one provider.
- Each stream has a pooled ring and a write-deadline pump. Slow clients cause upstream cancellation; note that one oversized first event can currently exceed the ring's configured byte budget.

## Component Relationships

<!-- mermaid-checked: no \n, no em-dash/en-dash, no {} in labels, subgraphs are id["label"], arrows are -->|"label"|, all subgraphs closed by end, ids unique -->
```mermaid
flowchart LR
    subgraph CRuntime["Startup and HTTP"]
        cMain["cmd fluxgate"]
        cConfig["internal config"]
        cHTTPX["internal httpx"]
        cServer["Public and admin servers"]
        cMiddleware["Proxy middleware"]
        cHandler["Proxy handler"]
        cAdmin["Admin mux"]
    end

    subgraph CRequest["Admission and routing"]
        cProtocol["Protocol model and codecs"]
        cLimiter["Rate limiter"]
        cLease["Usage lease"]
        cRouter["Upstream router"]
        cBreaker["Circuit breaker"]
        cStream["Committed stream"]
    end

    subgraph CDelivery["Streaming and backpressure"]
        cRing["Pooled event ring"]
        cPump["Write and flush pump"]
        cBufferCounters["Process-wide buffer counters"]
    end

    subgraph CObserve["Observability"]
        cMetrics["Prometheus metrics"]
        cTracing["OpenTelemetry tracing"]
    end

    cMain -->|"loads and validates"| cConfig
    cMain -->|"creates"| cServer
    cMain -->|"configures protocols"| cHTTPX
    cMain -->|"creates"| cLimiter
    cMain -->|"creates"| cRouter
    cMain -->|"creates"| cMetrics
    cMain -->|"sets up"| cTracing
    cMain -->|"wires public handler"| cHandler
    cMain -->|"wires admin routes"| cAdmin

    cServer -->|"serves public requests"| cMiddleware
    cMiddleware -->|"wraps"| cHandler
    cMiddleware -.->|"extracts trace context"| cTracing
    cAdmin -->|"exposes registry and health routes"| cMetrics

    cHandler -->|"parses canonical request"| cProtocol
    cHandler -->|"acquires reservation"| cLimiter
    cLimiter -->|"creates"| cLease
    cHandler -->|"opens upstream stream"| cRouter
    cRouter -->|"requests permit"| cBreaker
    cRouter -->|"encodes and decodes"| cProtocol
    cRouter -->|"returns selected stream"| cStream
    cRouter -.->|"injects trace context"| cTracing

    cHandler -->|"starts delivery"| cPump
    cPump -->|"runs producer"| cStream
    cStream -->|"pushes canonical events"| cRing
    cRing -->|"provides next event"| cPump
    cHandler -->|"commits usage at exit"| cLease
    cLease -->|"reconciles bucket"| cLimiter

    cHandler -.->|"records request and TTFT"| cMetrics
    cRouter -.->|"records attempts and failovers"| cMetrics
    cHandler -.->|"records stream outcome"| cMetrics
    cPump -.->|"updates"| cBufferCounters
    cRing -.->|"updates"| cBufferCounters
    cMetrics -.->|"reads buffer counters"| cBufferCounters
    cMetrics -.->|"calls Stats"| cLimiter
    cMetrics -.->|"reads breaker views"| cBreaker
```

### Component Inventory

| Component | Layer | Type | Responsibility |
|---|---|---|---|
| `cmd/fluxgate` | Startup | Composition root | Loads configuration, builds dependencies, starts listeners, and drains on shutdown |
| `internal/config` | Configuration | Go package | Applies defaults, reads YAML and environment values, and validates settings |
| `internal/httpx` | HTTP | Go package | Selects HTTP/1.1 and h2c protocols and applies HTTP/2 limits |
| `internal/proxy` middleware | Ingress | HTTP middleware | Adds request IDs, recovers panics, extracts trace context, and logs requests |
| `internal/proxy` handler | Ingress | HTTP handler | Decodes requests, identifies tenants, acquires a lease, routes, and reconciles usage |
| `internal/protocol` | Protocol | Model and codecs | Defines canonical requests and events; translates provider SSE formats |
| `internal/ratelimit` Sharded | Admission | In-memory backend | Reserves RPM and TPM in sharded per-tenant buckets |
| `internal/ratelimit` Lease | Admission | Accounting object | Makes commit or cancel idempotent and reconciles estimated versus actual usage |
| `internal/ratelimit` Redis | Optional storage | Build-tag backend | Runs atomic Redis Lua reserve and commit scripts; not selected by the gateway |
| `internal/router` Router | Routing | Upstream coordinator | Tries providers by priority before the first event and owns per-upstream transports |
| `internal/router` Breaker | Routing | State machine | Tracks provider health and permits limited half-open probes |
| `internal/router` Stream | Streaming | Stream owner | Reads canonical events, tracks usage, cancels upstream work, and watches idle time |
| `internal/buffer` Ring | Backpressure | Pooled queue | Buffers events per request, coalesces text, and bounds ordinary queue growth |
| `internal/buffer` Run | Backpressure | Stream pump | Writes and flushes client SSE with deadlines, cancels slow streams, and joins the producer |
| `internal/telemetry` Metrics | Observability | Prometheus registry | Exposes request, stream, buffer, rate-limit, and breaker measurements |
| `internal/telemetry` tracing | Observability | OpenTelemetry setup | Extracts and injects W3C trace context and optionally exports OTLP traces |
| `cmd/mock-upstream` and `cmd/loadgen` | Test support | Test services and driver | Simulate provider behavior and generate streaming, slow-reader, and abort traffic |
