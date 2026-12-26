# market-news-watcher

A small Rust CLI that polls public RSS 2.0 and Atom feeds, suppresses repeat stories across sources, and writes one JSON event per matching story to stdout. An optional webhook delivers the same JSON by HTTP POST.

```mermaid
flowchart LR
    A[Fetch] --> B[Parse] --> C[Normalize/Dedup] --> D[Rule Filter] --> E[Atomic State & Notify]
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
./target/release/market-news-watcher --config config.toml --interval-secs 300
```

A single poll is the default. Use either `--once` or `--interval-secs N`. Periodic mode starts immediately and waits N seconds after each completed poll. Stop with Ctrl+C. Relative paths resolve from the current working directory.

**Dry runs** read existing state, print new matches and keep changes in memory only. They never write state, create a state directory, read the signing secret, or send a webhook. Feed requests still run. For a fresh preview, pass `--state-file` with an unused path.

## Configuration

[config.example.toml](config.example.toml) pairs SEC and Federal Reserve press releases with a source-specific policy rule and a company rule. Place global settings before the first table. Each `[[feeds]]` entry needs a unique name and a URL, file path or absolute `file://` URL. Use a descriptive User-Agent and follow each publisher's access guidelines.

| Setting | Default | Meaning |
| --- | --- | --- |
| `state_file` | `./state/seen.json` | Persistent deduplication keys and HTTP validators. The CLI override takes precedence. |
| `ttl_secs` | `604800` | Positive key lifetime in seconds, seven days by default. |
| `timeout_secs` | `15` | Timeout per HTTP request, from 1 to 86400 seconds. |
| `max_concurrency` | `4` | Maximum simultaneous feed fetches, from 1 to 1024. |
| `user_agent` | Program name and version | HTTP User-Agent for feeds and webhooks. |
| `extra_tracking_params` | `[]` | Additional exact query names to remove, case-insensitive. |
| `emit_unmatched` | `false` | Emit unmatched items with an empty matches array. |
| `webhook_url` | Disabled | Optional POST destination. |
| `secret_env` | Unset | Name of the environment variable holding the HMAC secret. |
| `max_attempts` | `3` | Total attempts per webhook, including the first, from 1 to 10. |

### Rules

Give each `[[rules]]` entry a unique `name`. Configure at least one rule unless `emit_unmatched` is enabled. A story produces one event with all matching rules in configuration order. Priority is metadata (`high`, `normal` by default, or `low`).

1. If `sources` is nonempty, the feed name must match an entry exactly.
2. Any `exclude_keywords` hit vetoes that rule. Keywords are case-insensitive substrings of the title or summary.
3. A single ticker **or** include keyword is sufficient. Ticker matching ignores case and checks word boundaries. `NVDA` and `$NVDA` match, while `ANVDA`, `NVDAX` and `NVDA_2` do not. Letters, digits and underscores count as word characters.
4. With both positive lists empty, the rule accepts everything that passed the first two checks. Its reason is `all`. Other matches list each matching ticker followed by each matching keyword.

### Delivery and security

Keep secrets out of TOML and version control. To sign requests, supply `NEWS_WEBHOOK_SECRET` through the process environment and set these global options, replacing the placeholder destination with a trusted HTTPS endpoint.

```toml
webhook_url = "https://example.com/webhook"
secret_env = "NEWS_WEBHOOK_SECRET"
```

A configured secret must be present and nonempty for live delivery. Omit `secret_env` for unsigned requests. The `X-Signature-256` header contains `sha256=<hex>`, the lowercase HMAC-SHA256 of the raw JSON body without the JSONL newline. Verify the original bytes before parsing. Webhook redirects are disabled.

Network failures, HTTP 429 and 5xx responses trigger exponential backoff starting at 100 ms. Other non-2xx responses fail immediately. With a webhook enabled, the watcher writes stdout after a successful POST. A failed notification leaves the item eligible for another poll and clears that feed's HTTP validators. A single poll exits nonzero on delivery failure. Periodic mode logs the failure and continues.

### State and determinism

- Fetches run concurrently. Processing follows feed configuration order and then document order. An unmatched item that produces no event leaves later sources eligible.
- HTTP feeds reuse ETag and Last-Modified across restarts. A 304 skips parsing. The parser accepts UTF-8 XML up to 8 MiB and 200,000 nodes. RSS IDs fall back to links. Atom uses alternate links and falls back to the update time when the publication time is absent. Dates retain the publisher's format.
- A previously seen URL **or** title suppresses a story. HTTP(S) URL keys normalize scheme, host and trailing slashes, remove fragments and tracking parameters (`utm_*`, `fbclid`, `gclid` and configured extras), then sort remaining query pairs. Title keys use SHA-256 after removing punctuation and symbols, collapsing whitespace and lowercasing. Empty keys are skipped. Event links retain tracking parameters.
- Keys expire at the start of a poll based on first observation. Duplicates do not extend existing timestamps. An unchanged HTTP feed can keep returning 304 after keys expire.
- A missing state file starts empty. Invalid state and configuration errors stop the process. Use a single writer per state file. At poll completion, the watcher flushes a buffered temporary file in the same directory, syncs it and atomically renames it. Unix writes use mode `0o600` and sync the directory.
- Delivery and the state file cannot be updated in one transaction. A crash after delivery or a lost acknowledgement can produce duplicates. Receivers should handle repeats. Individual fetch and parse errors go to stderr and do not stop other feeds.

## Development

```sh
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
cargo build --release
```

Tests use local XML fixtures, temporary directories and loopback HTTP servers. No public feed or external webhook is required.

## License

[MIT](LICENSE)
