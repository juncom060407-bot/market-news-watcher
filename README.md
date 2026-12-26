# market-news-watcher

A deterministic, safe-Rust (`#![forbid(unsafe_code)]`) CLI that polls public RSS 2.0 and Atom feeds concurrently, suppresses repeat stories across sources, and writes one JSONL event per matching story to stdout—with optional replay-resistant HMAC-signed webhook delivery and atomic state persistence.

```mermaid
flowchart LR
    F[Concurrent Fetch<br/>Semaphore + ETag/304<br/>8 MiB streaming cap] --> P[Parse XML<br/>roxmltree 200k node cap]
    P --> D[Normalize & Dedup<br/>URL + Title + ID fallback]
    D --> R[Rule Filter<br/>Tickers / Keywords / Exclusions]
    R --> N[Notify<br/>stdout JSONL + signed Webhook<br/>Retry-After / no redirects]
    N -->|commit only after delivery| S[(Atomic State 0o600<br/>fsync + rename)]
```

## Quick start

Use stable Rust with Cargo. Run these commands from the project root.

```sh
cargo run -- --config config.example.toml --dry-run
cargo run -- --config config.example.toml --validate-config
```

The first command contacts the public feeds and prints any new matches. It may produce no events. Validation checks the TOML and rule references offline, without opening the state file, reading a secret, or fetching feeds.

For a reproducible offline example, save this as `config.toml` and run `cargo run -- --config config.toml --dry-run --once`.

```toml
[[feeds]]
name = "Example"
url = "tests/fixtures/rss.xml"

[[rules]]
name = "Company news"
priority = "high"
tickers = ["NVDA"]
include_keywords = ["earnings"]
exclude_keywords = ["sponsored"]
```

The fixture produces one JSON line with a fresh state file. The other two items have no positive match or contain an exclusion.

```json
{"source":"Example","title":"NVDA reports earnings","link":"https://example.com/report?utm_source=feed","id":"report-1","published":"Fri, 02 Jan 2026 15:00:00 GMT","summary":"Revenue & outlook","matches":[{"name":"Company news","priority":"high","reasons":["ticker:NVDA","keyword:earnings"]}]}
```

## Running the watcher

```sh
cargo build --release
./target/release/market-news-watcher --version
./target/release/market-news-watcher --config config.toml --once --state-file ./state/seen.json
./target/release/market-news-watcher --config config.toml --once --strict
./target/release/market-news-watcher --config config.toml --interval-secs 300
```

- **Single poll (default / `--once`)**: exits `0` when delivery succeeds. If **all** configured feeds fail to fetch, or any webhook delivery fails, it exits non-zero. If only a subset of feeds fail, it logs `partial_feed_failure` to stderr and exits `0` by default (so a transient single-publisher outage does not page cron jobs), or exits non-zero when `--strict` is passed.
- **Daemon mode (`--interval-secs N`)**: polls immediately and waits `N` seconds between completed polls. Handles `SIGINT` and Unix `SIGTERM` cleanly, exiting immediately during sleep or right after the in-flight poll and atomic state save complete.
- **Dry runs (`--dry-run`)**: read existing state, print new matches, and keep changes in memory only. They never write state, create a state directory, read the signing secret, or send a webhook.

## Configuration

[config.example.toml](config.example.toml) pairs SEC and Federal Reserve press releases with a source-specific policy rule and a company rule. Place global settings before the first table. Each `[[feeds]]` entry needs a unique name and an HTTP(S) URL, local file path, or absolute `file://` URL (useful for offline fixture testing). Unknown TOML fields are rejected (`deny_unknown_fields`).

| Setting | Default | Meaning |
| --- | --- | --- |
| `state_file` | `./state/seen.json` | Persistent deduplication keys and HTTP validators. The CLI override takes precedence. |
| `ttl_secs` | `604800` | Positive key lifetime in seconds, seven days by default. |
| `timeout_secs` | `15` | Timeout per HTTP request, from 1 to 86400 seconds. |
| `max_concurrency` | `4` | Maximum simultaneous feed fetches, from 1 to 1024. |
| `user_agent` | Program name and version | HTTP User-Agent for feeds and webhooks. |
| `extra_tracking_params` | `[]` | Additional exact query names to remove, case-insensitive. |
| `emit_unmatched` | `false` | Emit unmatched items with an empty matches array. |
| `webhook_url` | Disabled | Optional HTTP(S) POST destination (credentials in URL rejected). |
| `secret_env` | Unset | Name of the environment variable holding the HMAC secret. |
| `max_attempts` | `3` | Total attempts per webhook, including the first, from 1 to 10. |

### Rules

Give each `[[rules]]` entry a unique `name`. Configure at least one rule unless `emit_unmatched` is enabled. A story produces one event with all matching rules in configuration order. Priority is metadata (`high`, `normal` by default, or `low`).

1. If `sources` is nonempty, the feed name must match an entry exactly.
2. Any `exclude_keywords` hit vetoes that rule. Keywords are case-insensitive substrings of the title or summary.
3. A single ticker **or** include keyword is sufficient. Ticker matching ignores case and checks word boundaries (`NVDA` and `$NVDA` match, while `ANVDA`, `NVDAX` and `NVDA_2` do not).
4. With both positive lists empty, the rule accepts everything that passed the first two checks (`reasons: ["all"]`).

### Delivery and security

Keep secrets out of TOML and version control. To sign requests, supply `NEWS_WEBHOOK_SECRET` through the process environment and configure:

```toml
webhook_url = "https://example.com/webhook"
secret_env = "NEWS_WEBHOOK_SECRET"
```

- **Replay-resistant HMAC-SHA256**: each signed request includes `X-Watcher-Timestamp` (Unix seconds) and `X-Signature-256: sha256=<hex>`, computed over `"{timestamp}.{raw_json_body}"` (without the JSONL newline). Receivers should verify the signature against the raw bytes and reject stale timestamps.
- **No redirects**: webhook HTTP redirects are disabled (`Policy::none()`) so a compromised or misconfigured endpoint cannot bounce signed payloads or secrets elsewhere.
- **Retries & `Retry-After`**: network errors, HTTP `429`, and `5xx` responses retry up to `max_attempts`. Integer-second `Retry-After` headers are respected (capped at 60 s); otherwise exponential backoff starts at 100 ms. Other non-2xx responses fail immediately.
- **Delivery-before-commit**: a failed webhook delivery does **not** record the item in `seen` and clears that feed's `ETag`/`Last-Modified` validators so the next poll cannot hide the missed alert behind a `304 Not Modified`.

### State and determinism

- **Deterministic ordering**: fetches run concurrently under a semaphore, but results are awaited and processed in configuration order and then document order.
- **Streaming size & XML caps**: HTTP feeds enforce an 8 MiB ceiling while streaming chunks (protecting against chunked responses without `Content-Length`), and `roxmltree` caps XML parsing at 200,000 nodes with entity expansion disabled.
- **Deduplication**: a previously seen normalized HTTP(S) URL **or** normalized title suppresses a story. URL normalization strips fragments and tracking parameters (`utm_*`, `fbclid`, `gclid`, plus `extra_tracking_params`), trims trailing slashes, and sorts remaining query pairs. When neither URL nor alphanumeric title yields a key, dedup falls back to `id:<sha256>` (or `summary:<sha256>`).
- **Atomic private state**: state is written via `BufWriter` to a temporary file in the same directory with POSIX mode `0o600`, `fsync`ed, atomically renamed, and followed by a directory `fsync`. Corrupt state files fail startup instead of being silently reset.

## Failure modes & verified invariants

| Failure mode / threat | Guaranteed behavior | Verifying test |
| --- | --- | --- |
| Chunked HTTP feed > 8 MiB (no `Content-Length`) | Aborted mid-stream without OOM; non-zero exit | `chunked_feed_exceeding_8_mib_is_rejected_without_oom` |
| Webhook `429` / permanent delivery failure | Respects integer `Retry-After` (60 s cap); ETag & `seen` stay uncommitted so next poll retries | `webhook_429_respects_retry_after_and_permanent_failure_preserves_etag` |
| Partial vs total feed failure | Partial warns to stderr & exits `0` (exits `1` with `--strict`); total failure exits `1` | `partial_feed_failure_warns_by_default_and_fails_with_strict` |
| Signed webhook replay / tampering | `X-Watcher-Timestamp` + `HMAC-SHA256("{ts}.{body}")` verified; redirects disabled | `signed_webhook_retries_and_reuses_http_validators` |
| Feed item with symbol-only title & no link | Falls back to `id:<sha256>` so item is still deduplicated | `dedup::tests::falls_back_to_id_when_url_and_title_keys_are_absent` |
| Corrupt or partial state file | Startup fails closed; file is not overwritten | `state::tests::corrupt_or_partial_state_is_rejected` |

## Development

```sh
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
cargo build --release
```

Tests use local XML fixtures, temporary directories, and loopback HTTP servers—no external network access required.

## License

[MIT](LICENSE)
