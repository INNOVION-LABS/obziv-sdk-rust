<p align="center">
  <a href="https://obziv.com">
    <img src="https://raw.githubusercontent.com/INNOVION-LABS/obziv-sdk-rust/main/.github/assets/banner.svg" alt="Obziv Rust SDK" width="100%" />
  </a>
</p>

<p align="center">
  <a href="https://github.com/INNOVION-LABS/obziv-sdk-rust/releases"><img src="https://img.shields.io/github/v/release/INNOVION-LABS/obziv-sdk-rust?style=flat-square&color=D8CBB3&labelColor=1E1E1C" alt="Release" /></a>
  <a href="https://github.com/INNOVION-LABS/obziv-sdk-rust/actions/workflows/publish.yml"><img src="https://img.shields.io/github/actions/workflow/status/INNOVION-LABS/obziv-sdk-rust/publish.yml?style=flat-square&label=CI&labelColor=1E1E1C" alt="CI" /></a>
  <a href="https://docs.obziv.com/sdks/rust"><img src="https://img.shields.io/badge/docs-docs.obziv.com-D8CBB3?style=flat-square&labelColor=1E1E1C" alt="Docs" /></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-48C78E?style=flat-square&labelColor=1E1E1C" alt="MIT License" /></a>
</p>

Official lightweight Rust SDK for [Obziv](https://obziv.com): Axum, Actix-web, Rocket, and Tower HTTP tracing, SQL query spans, external HTTP calls, background jobs, structured logs, metrics, and zero-overhead `#[track_caller]` source location attribution.

## Features

- **Distributed Tracing & W3C `traceparent`**: Automatic end-to-end trace propagation across HTTP servers, outbound requests, and background workers.
- **Exact Source Attribution**: Captures caller `file_path:line_number` and local source context (`+/-5` lines) on database, HTTP, and error spans so issues jump straight to the offending line.
- **Automatic PII & Secret Redaction**: Strips passwords, API keys, bearer tokens, cookies, and sensitive query parameters before leaving your service.
- **Non-Blocking Async Batching**: Bounded in-memory queue with background flushing and graceful shutdown so telemetry never slows down user requests.
- **Zero-Config Production Defaults**: Defaults to `https://ingest.obziv.com` and reads `OBZIV_API_KEY`, `OBZIV_SERVICE_NAME`, and `OBZIV_ENVIRONMENT` from environment variables.

## Prerequisites: Get Your API Key

Before installing, you need an Obziv project API key (`OBZIV_API_KEY`):

1. Create a free account at [obziv.com/register](https://obziv.com/register) (or sign in at [obziv.com/login](https://obziv.com/login)).
2. Create a project inside your workspace.
3. Open **Project -> API Keys & Ingestion** and generate an API key (`obz_live_...`).
4. Set `OBZIV_API_KEY` in your environment before starting your app.

## Installation

```toml
# Cargo.toml (crates.io)
[dependencies]
obziv = "0.1.1"

# Or install directly from GitHub v0.1.1 tag
[dependencies]
obziv = { git = "https://github.com/INNOVION-LABS/obziv-sdk-rust", tag = "v0.1.1" }
```

## Quickstart

```rust
use std::collections::HashMap;
use obziv::{Client, Config};

fn main() {
    let client = Client::init(Config::from_env());

    let mut headers = HashMap::new();
    headers.insert("x-forwarded-for".into(), "203.0.113.10".into());

    let (status, _body) = client.trace_http_request("GET", "/orders/42", &headers, None, || {
        let _ = client.trace_db("postgresql", "SELECT * FROM orders WHERE id = $1", || {
            Ok::<_, String>("row")
        });
        let _ = client.trace_external("POST", "https://api.stripe.com/v1/charges", || {
            Ok::<_, String>("ok")
        });
        (200, "ok".to_string())
    });

    assert_eq!(status, 200);
    client.record_metric("orders.processed", 1.0, "count", "counter", HashMap::new());
    client.close();
}
```

## Configuration

| Environment Variable | Required | Default | Description |
| --- | --- | --- | --- |
| `OBZIV_API_KEY` | Yes | - | Project API key (`obz_live_...`) from your Obziv dashboard |
| `OBZIV_SERVICE_NAME` | No | App default | Logical service name displayed in Obziv |
| `OBZIV_ENVIRONMENT` | No | `production` | Environment name (`production`, `staging`, `development`) |
| `OBZIV_INGEST_URL` | No | `https://ingest.obziv.com` | Collector endpoint URL |

## Documentation & Support

- Full SDK reference: [docs.obziv.com/sdks/rust](https://docs.obziv.com/sdks/rust)
- Issues & feature requests: [GitHub Issues](https://github.com/INNOVION-LABS/obziv-sdk-rust/issues)
- Security disclosures: `security@obziv.com`

## License

MIT License. See [LICENSE](LICENSE) for details.
