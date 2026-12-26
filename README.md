# market-news-watcher

A deterministic, safe-Rust (`#![forbid(unsafe_code)]`) CLI that polls public RSS 2.0 and Atom feeds concurrently, suppresses repeat stories across sources, and writes one JSONL event per matching story to stdout—with optional replay-resistant HMAC-signed webhook delivery and atomic state persistence.

```mermaid
flowchart LR
    F[Concurrent Fetch<br/>Sliding window + ETag/304<br/>8 MiB streaming cap] --> P[Parse XML<br/>roxmltree 200k node cap]
    P --> D[Normalize & Dedup<br/>URL + Title + ID fallback]
    D --> R[Rule Filter<br/>Tickers / Keywords / Exclusions]
    R --> N[Notify<br/>stdout JSONL + signed Webhook<br/>Retry-After / no redirects]
    N -->|commit only after delivery| S[(Atomic State 0o600<br/>fsync + rename)]
```

## Three-minute offline demo

Use Rust 1.89 or newer for `File::try_lock`. From the project root, run the bundled [demo configuration](config.demo.toml) with the locked dependencies cached locally.

```sh
cargo run --locked -- --config config.demo.toml --dry-run --once
```

The local RSS fixture has three stories. One matches the company rule, one has no matching terms and one is excluded as sponsored. The demo uses a separate state path, `state/demo.json`. With no previous writes there, every dry run prints [one JSONL line](tests/fixtures/demo.jsonl) and leaves the filesystem state unchanged.

```json
{"event_id":"url:b5dd7b3544e71e3fdaa4de500991cebd8b9066043a883d7bd4152876d59e1514","source":"Example","title":"NVDA reports earnings","link":"https://example.com/report?utm_source=feed","id":"report-1","published":"Fri, 02 Jan 2026 15:00:00 GMT","summary":"Revenue & outlook","matches":[{"name":"Company news","priority":"high","reasons":["ticker:NVDA","keyword:earnings"]}]}
```

To check the public-feed configuration offline, run `cargo run --locked -- --config config.example.toml --validate-config`. Validation checks the TOML and rule references without opening state, reading a secret or fetching feeds. Copy the example to `config.toml` and edit it for the following commands.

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

Use trusted, canonical feed URLs. Feed redirects are disabled by default for SSRF protection. This prevents a feed from redirecting requests to an internal service. Configured URLs are still contacted directly. Only `200 OK` supplies a feed body. A `304 Not Modified` is valid only after sending `If-None-Match` or `If-Modified-Since`. Other responses, including `206 Partial Content`, fail the fetch.

Keep secrets out of TOML and version control. To sign requests, supply `NEWS_WEBHOOK_SECRET` through the process environment and configure its name alongside the destination.

```toml
webhook_url = "https://example.com/webhook"
secret_env = "NEWS_WEBHOOK_SECRET"
```

- **At-least-once delivery** means receivers can see duplicates. A lost acknowledgement or a failed state save can cause redelivery. Every JSON event has an `event_id`, also sent as `X-Watcher-Event-Id`. Retries and restarts reuse the same ID for the same primary deduplication key (normalized URL, then title, ID or summary). Items without a key use a hash of the raw title and link. IDs do not change when the local TTL expires.
- **Verify before processing.** Check `X-Watcher-Timestamp` (Unix seconds) for freshness. Compute HMAC-SHA256 over the timestamp bytes, a literal dot and the raw JSON body without the JSONL newline. Strip the `sha256=` prefix from `X-Signature-256`, decode the hex tag and call `mac.verify_slice(&tag)` for constant-time verification. Require the ID header to match the signed body's `event_id`.
- **Deduplicate by `event_id`.** Store the ID atomically with the receiver's side effects and acknowledge already processed IDs with a 2xx response. Choose a retention period that covers possible redeliveries.
- **Webhook redirects are disabled.** Network errors, HTTP `429` and `5xx` responses retry up to `max_attempts`. Integer-second `Retry-After` headers take precedence (60 s cap). Otherwise exponential backoff starts at 100 ms. Other non-2xx responses fail immediately.
- **Failed deliveries** leave the item uncommitted and clear the feed's validators. A later poll can retry while the item remains available in the feed.

### State and determinism

- **Single writer.** Before reading state, the watcher takes an exclusive OS lock on `<state_file>.lock` (for example, `seen.json.lock`) for its lifetime. A second writer fails immediately. The lock file can remain after exit. Dry runs skip locking.
- **Deterministic ordering.** A sliding window bounds running and buffered feed tasks together at `max_concurrency`. Results are consumed in configuration order, then document order.
- **Streaming size & XML caps**: HTTP feeds enforce an 8 MiB ceiling while streaming chunks (protecting against chunked responses without `Content-Length`), and `roxmltree` caps XML parsing at 200,000 nodes with entity expansion disabled.
- **Deduplication**: a previously seen normalized HTTP(S) URL **or** normalized title suppresses a story. URL normalization strips fragments and tracking parameters (`utm_*`, `fbclid`, `gclid`, plus `extra_tracking_params`), trims trailing slashes, and sorts remaining query pairs. When neither URL nor alphanumeric title yields a key, dedup falls back to `id:<sha256>` (or `summary:<sha256>`).
- **Atomic private state**: state is written via `BufWriter` to a temporary file in the same directory with POSIX mode `0o600`, `fsync`ed, atomically renamed, and followed by a directory `fsync`. Corrupt state files fail startup instead of being silently reset.

## Failure modes & verified invariants

| Failure mode / threat | Guaranteed behavior | Verifying test |
| --- | --- | --- |
| Chunked HTTP feed > 8 MiB (no `Content-Length`) | Aborted mid-stream without OOM; non-zero exit | `chunked_feed_exceeding_8_mib_is_rejected_without_oom` |
| Webhook `429` / permanent delivery failure | Respects integer `Retry-After` (60 s cap); ETag & `seen` stay uncommitted so next poll retries | `webhook_429_respects_retry_after_and_permanent_failure_preserves_etag` |
| Partial vs total feed failure | Partial warns to stderr & exits `0` (exits `1` with `--strict`); total failure exits `1` | `partial_feed_failure_warns_by_default_and_fails_with_strict` |
| Signed webhook retry | Timestamp and HMAC cover each POST, and restart reuses validators | `signed_delivery_retries_and_conditional_restart` |
| Positive `Retry-After` | Retry waits five virtual seconds for a five-second header | `notifier::tests::positive_retry_after_delays_the_next_post` |
| Lost response or failed save | Redelivery keeps the same ID | `lost_response_retries_with_the_same_event_id`, `failed_state_save_redelivers_the_same_event_id_after_restart` |
| Termination during startup | First poll saves state before exiting | `sigterm_during_first_poll_exits_after_saving_state` |
| Concurrent writers | Only one writer holds the lock | `state_lock_excludes_writers_but_allows_dry_runs` |
| Redirect, unsolicited 304 or partial body | Fetch fails without following redirects | `feeds_reject_redirects_unsolicited_304_and_partial_content` |
| Slow first feed | Window stays bounded and preserves order | `fetches_are_bounded_and_config_order_breaks_ties` |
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
