use hmac::{Hmac, Mac};
use market_news_watcher::state::State;
use serde_json::Value;
use sha2::Sha256;
use std::{
    collections::HashMap,
    fs,
    path::Path,
    process::{Command, Output},
    sync::{Arc, Mutex},
};
use tempfile::tempdir;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    time::{sleep, timeout, Duration},
};

const RSS: &str = include_str!("fixtures/rss.xml");
const ATOM: &str = include_str!("fixtures/atom.xml");
const TEST_INPUT: &str = "synthetic test input";
const MODIFIED: &str = "Fri, 02 Jan 2026 15:00:00 GMT";

fn cli(dir: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_market-news-watcher"));
    command
        .current_dir(dir)
        .env("NO_PROXY", "*")
        .env("no_proxy", "*")
        .env_remove("NEWS_WEBHOOK_SECRET")
        .args(["--config", "test.toml"]);
    command
}

fn success(output: Output) -> Vec<Value> {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect()
}

#[test]
fn local_files_preserve_order_and_dedup_after_restart() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    fs::write(root.join("feed.xml"), RSS).unwrap();
    let atom_path = root.join("other feed.xml");
    fs::write(&atom_path, ATOM).unwrap();
    let atom_url = url::Url::from_file_path(atom_path).unwrap();
    fs::write(
        root.join("test.toml"),
        format!(
            r#"
        [[feeds]]
        name = "first"
        url = "feed.xml"
        [[feeds]]
        name = "second"
        url = "{atom_url}"
        [[rules]]
        name = "alerts"
        include_keywords = ["earnings", "rate"]
        exclude_keywords = ["sponsored"]
    "#
        ),
    )
    .unwrap();
    let run = || {
        cli(root)
            .args(["--once", "--state-file", "seen.json"])
            .output()
            .unwrap()
    };
    let events = success(run());
    assert_eq!(events.len(), 2);
    assert_eq!(events[0]["source"], "first");
    assert_eq!(events[1]["source"], "second");
    assert_eq!(events[1]["title"], "Interest rate decision");
    assert!(!root.join("state").exists());
    assert!(root.join("seen.json").exists());
    assert!(success(run()).is_empty());
}

#[test]
fn state_lock_excludes_writers_but_allows_dry_runs() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    fs::write(root.join("feed.xml"), RSS).unwrap();
    fs::write(
        root.join("test.toml"),
        "state_file = 'seen.json'
        emit_unmatched = true
        [[feeds]]
        name = 'local'
        url = 'feed.xml'",
    )
    .unwrap();
    let lock = fs::File::create(root.join("seen.json.lock")).unwrap();
    lock.try_lock().unwrap();
    let rejected = cli(root).output().unwrap();
    assert!(!rejected.status.success());
    assert!(String::from_utf8_lossy(&rejected.stderr).contains("locked by another process"));
    assert_eq!(
        success(cli(root).arg("--dry-run").output().unwrap()).len(),
        3
    );
    assert!(!root.join("seen.json").exists());
    drop(lock);
    assert_eq!(success(cli(root).output().unwrap()).len(), 3);
}

#[test]
fn invalid_config_and_corrupt_state_fail_closed() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    fs::write(root.join("test.toml"), "max_concurrency = 0").unwrap();
    let invalid = cli(root).arg("--validate-config").output().unwrap();
    assert!(!invalid.status.success());
    assert!(String::from_utf8_lossy(&invalid.stderr).contains("max_concurrency"));
    fs::write(
        root.join("test.toml"),
        r#"
        emit_unmatched = true
        state_file = "seen.json"
        [[feeds]]
        name = "local"
        url = "feed.xml"
    "#,
    )
    .unwrap();
    fs::write(root.join("seen.json"), "{").unwrap();
    assert!(cli(root)
        .arg("--validate-config")
        .status()
        .unwrap()
        .success());
    let bad_state = cli(root).output().unwrap();
    assert!(!bad_state.status.success());
    assert!(String::from_utf8_lossy(&bad_state.stderr).contains("corrupt state"));
    assert_eq!(fs::read_to_string(root.join("seen.json")).unwrap(), "{");
}

#[test]
fn feed_errors_are_isolated_and_unmatched_items_are_optional() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    fs::write(root.join("feed.xml"), RSS).unwrap();
    fs::write(
        root.join("test.toml"),
        r#"
        emit_unmatched = true
        [[feeds]]
        name = "missing"
        url = "absent.xml"
        [[feeds]]
        name = "local"
        url = "feed.xml"
    "#,
    )
    .unwrap();
    let output = cli(root).arg("--dry-run").output().unwrap();
    assert!(String::from_utf8_lossy(&output.stderr).contains("missing"));
    let events = success(output);
    assert_eq!(events.len(), 3);
    assert_eq!(events[0]["matches"], serde_json::json!([]));
}

#[derive(Debug)]
struct Request {
    line: String,
    headers: HashMap<String, String>,
    body: Vec<u8>,
}

impl Request {
    fn event_id(&self) -> &str {
        let id = &self.headers["x-watcher-event-id"];
        assert!(!id.is_empty());
        assert_eq!(
            serde_json::from_slice::<Value>(&self.body).unwrap()["event_id"],
            *id
        );
        id
    }
}

async fn read_request(stream: &mut TcpStream) -> Request {
    let mut input = BufReader::new(stream);
    let mut line = String::new();
    input.read_line(&mut line).await.unwrap();
    let mut headers = HashMap::new();
    loop {
        let mut field = String::new();
        input.read_line(&mut field).await.unwrap();
        if field == "\r\n" {
            break;
        }
        let (name, value) = field.split_once(':').unwrap();
        headers.insert(name.to_ascii_lowercase(), value.trim().to_owned());
    }
    let size = headers
        .get("content-length")
        .map_or(0, |v| v.parse().unwrap());
    let mut body = vec![0; size];
    input.read_exact(&mut body).await.unwrap();
    Request {
        line,
        headers,
        body,
    }
}

async fn mock(root: &Path, statuses: &'static [&'static str]) -> Arc<Mutex<Vec<Request>>> {
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = server.local_addr().unwrap();
    fs::write(
        root.join("test.toml"),
        format!(
            r#"
        timeout_secs = 2
        user_agent = "watcher-test"
        webhook_url = "http://{addr}/hook"
        secret_env = "NEWS_WEBHOOK_SECRET"
        [[feeds]]
        name = "wire"
        url = "http://{addr}/rss"
        [[rules]]
        name = "companies"
        priority = "high"
        tickers = ["NVDA"]
        include_keywords = ["earnings"]
        exclude_keywords = ["sponsored"]
    "#
        ),
    )
    .unwrap();
    let history = Arc::new(Mutex::new(Vec::new()));
    let requests = history.clone();
    tokio::spawn(async move {
        let mut replies = statuses.iter().copied();
        loop {
            let (mut stream, _) = server.accept().await.unwrap();
            let request = read_request(&mut stream).await;
            let (status, fields, body) = if request.line.starts_with("GET /rss ") {
                if request.headers.contains_key("if-none-match") {
                    ("304 Not Modified", String::new(), "")
                } else {
                    (
                        "200 OK",
                        format!("ETag: \"v1\"\r\nLast-Modified: {MODIFIED}\r\n"),
                        RSS,
                    )
                }
            } else {
                (
                    replies.next().unwrap_or("204 No Content"),
                    String::new(),
                    "",
                )
            };
            requests.lock().unwrap().push(request);
            if status == "disconnect" {
                continue;
            }
            let response = format!("HTTP/1.1 {status}\r\n{fields}Connection: close\r\nContent-Length: {}\r\n\r\n{body}",body.len());
            stream.write_all(response.as_bytes()).await.unwrap();
        }
    });
    history
}

fn signed_poll(root: &Path) -> Output {
    cli(root)
        .env("NEWS_WEBHOOK_SECRET", TEST_INPUT)
        .arg("--once")
        .output()
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn signed_delivery_retries_and_conditional_restart() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let history = mock(root, &["503 Unavailable", "429 Too Many Requests"]).await;
    let events = success(signed_poll(root));
    assert_eq!(events.len(), 1);
    let hit = &events[0]["matches"][0];
    assert_eq!(hit["name"], "companies");
    assert_eq!(hit["priority"], "high");
    assert_eq!(
        hit["reasons"],
        serde_json::json!(["ticker:NVDA", "keyword:earnings"])
    );
    assert!(success(signed_poll(root)).is_empty());
    let requests = history.lock().unwrap();
    assert_eq!(requests.len(), 5);
    assert_eq!(requests[0].headers["user-agent"], "watcher-test");
    for request in &requests[1..4] {
        assert!(request.line.starts_with("POST /hook "));
        assert_eq!(request.event_id(), events[0]["event_id"]);
        assert_eq!(request.headers["content-type"], "application/json");
        let ts = request
            .headers
            .get("x-watcher-timestamp")
            .expect("missing x-watcher-timestamp");
        assert!(ts.parse::<u64>().is_ok(), "invalid timestamp {ts}");
        let mut mac = Hmac::<Sha256>::new_from_slice(TEST_INPUT.as_bytes()).unwrap();
        mac.update(ts.as_bytes());
        mac.update(b".");
        mac.update(&request.body);
        let expected = format!("sha256={:x}", mac.finalize().into_bytes());
        assert_eq!(request.headers["x-signature-256"], expected);
        assert_eq!(
            serde_json::from_slice::<Value>(&request.body).unwrap(),
            events[0]
        );
        assert_eq!(request.body, requests[1].body);
    }
    assert_eq!(requests[4].headers["if-none-match"], "\"v1\"");
    assert_eq!(requests[4].headers["if-modified-since"], MODIFIED);
    let state = State::load(&root.join("state/seen.json")).unwrap();
    assert_eq!(
        state.validators.values().next().unwrap().etag.as_deref(),
        Some("\"v1\"")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dry_run_uses_no_secret_sends_nothing_and_writes_nothing() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let history = mock(root, &[]).await;
    let dry = || cli(root).args(["--dry-run", "--once"]).output().unwrap();
    assert_eq!(success(dry()).len(), 1);
    assert!(!root.join("state").exists());
    let path = root.join("state/seen.json");
    State::default().save(&path).unwrap();
    let before = fs::read(&path).unwrap();
    assert_eq!(success(dry()).len(), 1);
    assert_eq!(fs::read(&path).unwrap(), before);
    let requests = history.lock().unwrap();
    assert_eq!(requests.len(), 2);
    assert!(requests.iter().all(|r| r.line.starts_with("GET /rss ")));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lost_response_retries_with_the_same_event_id() {
    let dir = tempdir().unwrap();
    let history = mock(dir.path(), &["disconnect", "204 No Content"]).await;
    let events = success(signed_poll(dir.path()));
    let requests = history.lock().unwrap();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[1].event_id(), requests[2].event_id());
    assert_eq!(requests[2].event_id(), events[0]["event_id"]);
}

#[tokio::test]
async fn failed_state_save_redelivers_the_same_event_id_after_restart() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = server.local_addr().unwrap();
    fs::write(
        root.join("test.toml"),
        format!(
            "webhook_url = 'http://{addr}/hook'
            [[feeds]]
            name = 'local'
            url = 'feed.xml'
            [[rules]]
            name = 'news'
            tickers = ['NVDA']"
        ),
    )
    .unwrap();
    let path = root.join("state/seen.json");
    let mut ids = Vec::new();
    for first in [true, false] {
        let xml = if first {
            RSS.to_owned()
        } else {
            RSS.replace("utm_source=feed", "utm_source=other")
        };
        fs::write(root.join("feed.xml"), xml).unwrap();
        let mut command = cli(root);
        let run = tokio::task::spawn_blocking(move || command.output().unwrap());
        let (mut stream, _) = timeout(Duration::from_secs(5), server.accept())
            .await
            .unwrap()
            .unwrap();
        let request = read_request(&mut stream).await;
        ids.push(request.event_id().to_owned());
        if first {
            // Block the atomic rename after loading state, before acknowledging delivery.
            fs::create_dir(&path).unwrap();
        }
        stream
            .write_all(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let output = run.await.unwrap();
        if first {
            assert!(!output.status.success());
            assert!(String::from_utf8_lossy(&output.stderr).contains("cannot save state"));
            fs::remove_dir(&path).unwrap();
        } else {
            assert_eq!(success(output)[0]["event_id"], ids[0]);
        }
    }
    assert_eq!(ids[0], ids[1]);
    assert!(!State::load(&path).unwrap().seen.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn exhausted_retries_leave_item_and_validators_uncommitted() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let history = mock(root, &["disconnect", "500 Error", "500 Error"]).await;
    assert!(!signed_poll(root).status.success());
    assert_eq!(history.lock().unwrap().len(), 4);
    assert_eq!(
        State::load(&root.join("state/seen.json")).unwrap(),
        State::default()
    );
    assert_eq!(success(signed_poll(root)).len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn missing_secret_fails_before_fetch_and_bad_request_is_not_retried() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let history = mock(root, &["400 Bad Request"]).await;
    assert!(!cli(root).output().unwrap().status.success());
    assert!(history.lock().unwrap().is_empty());
    assert!(!signed_poll(root).status.success());
    assert_eq!(history.lock().unwrap().len(), 2);
}

async fn accept_feed(server: &TcpListener) -> (String, TcpStream) {
    let (mut stream, _) = server.accept().await.unwrap();
    let request = read_request(&mut stream).await;
    assert!(request.line.starts_with("GET /"));
    (request.line, stream)
}

async fn respond_with_rss(mut stream: TcpStream) {
    let response = format!(
        "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{RSS}",
        RSS.len()
    );
    stream.write_all(response.as_bytes()).await.unwrap();
}

async fn single_http_feed(root: &Path) -> TcpListener {
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = server.local_addr().unwrap();
    fs::write(
        root.join("test.toml"),
        format!(
            "emit_unmatched = true
            timeout_secs = 5
            [[feeds]]
            name = 'wire'
            url = 'http://{addr}/rss'"
        ),
    )
    .unwrap();
    server
}

#[cfg(unix)]
#[tokio::test]
async fn sigterm_during_first_poll_exits_after_saving_state() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let server = single_http_feed(root).await;
    let mut child = cli(root)
        .args(["--interval-secs", "60"])
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let result = timeout(Duration::from_secs(5), async {
        let (_, stream) = accept_feed(&server).await;
        assert!(State::lock(&root.join("state/seen.json")).is_err());
        assert!(Command::new("kill")
            .arg("-TERM")
            .arg(child.id().to_string())
            .status()
            .unwrap()
            .success());
        sleep(Duration::from_millis(50)).await;
        assert!(child.try_wait().unwrap().is_none());
        respond_with_rss(stream).await;
        while child.try_wait().unwrap().is_none() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    if result.is_err() {
        let _ = child.kill();
    }
    let output = child.wait_with_output().unwrap();
    result.unwrap();
    assert_eq!(output.status.code(), Some(0));
    let events = success(output);
    assert_eq!(events.len(), 3);
    let saved = State::load(&root.join("state/seen.json")).unwrap();
    assert!(saved
        .seen
        .contains_key(events[0]["event_id"].as_str().unwrap()));
}

#[tokio::test]
async fn feeds_reject_redirects_unsolicited_304_and_partial_content() {
    for status in ["302 Found", "304 Not Modified", "206 Partial Content"] {
        let dir = tempdir().unwrap();
        let server = single_http_feed(dir.path()).await;
        let mut command = cli(dir.path());
        let run = tokio::task::spawn_blocking(move || command.output().unwrap());
        let (_, mut stream) = timeout(Duration::from_secs(5), accept_feed(&server))
            .await
            .unwrap();
        let body = if status.starts_with("206") { RSS } else { "" };
        let response = format!(
            "HTTP/1.1 {status}\r\nLocation: /target\r\nETag: \"unexpected\"\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(response.as_bytes()).await.unwrap();
        let output = tokio::select! {
            result = run => result.unwrap(),
            _ = server.accept() => panic!("redirect target contacted"),
        };
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains(status));
        assert!(output.stdout.is_empty());
        assert_eq!(
            State::load(&dir.path().join("state/seen.json")).unwrap(),
            State::default()
        );
    }
}

#[tokio::test]
async fn fetches_are_bounded_and_config_order_breaks_ties() {
    let dir = tempdir().unwrap();
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = server.local_addr().unwrap();
    let mut config = String::from("max_concurrency = 2\ntimeout_secs = 5\nemit_unmatched = true\n");
    for index in 1..=4 {
        config.push_str(&format!(
            "\n[[feeds]]\nname = 'wire{index}'\nurl = 'http://{addr}/{index}'\n"
        ));
    }
    fs::write(dir.path().join("test.toml"), config).unwrap();
    let mut command = cli(dir.path());
    let run = tokio::task::spawn_blocking(move || command.arg("--dry-run").output().unwrap());
    timeout(Duration::from_secs(4), async {
        let mut pair = [accept_feed(&server).await, accept_feed(&server).await];
        pair.sort_by(|a, b| a.0.cmp(&b.0));
        let [(one, first), (two, second)] = pair;
        assert!(one.starts_with("GET /1 "));
        assert!(two.starts_with("GET /2 "));
        assert!(timeout(Duration::from_millis(100), server.accept())
            .await
            .is_err());
        respond_with_rss(second).await;
        // A completed but unconsumed response still occupies a window slot.
        assert!(timeout(Duration::from_millis(100), server.accept())
            .await
            .is_err());
        respond_with_rss(first).await;
        for _ in 0..2 {
            respond_with_rss(accept_feed(&server).await.1).await;
        }
    })
    .await
    .unwrap();
    let events = success(run.await.unwrap());
    assert_eq!(events.len(), 3);
    assert!(events.iter().all(|event| event["source"] == "wire1"));
}

#[tokio::test]
async fn periodic_dry_run_reuses_in_memory_validators() {
    use std::process::Stdio;
    let dir = tempdir().unwrap();
    let history = mock(dir.path(), &[]).await;
    let mut child = cli(dir.path())
        .args(["--dry-run", "--interval-secs", "1"])
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let polled = timeout(Duration::from_secs(6), async {
        while history.lock().unwrap().len() < 2 {
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await;
    child.kill().unwrap();
    let output = child.wait_with_output().unwrap();
    polled.unwrap();
    assert_eq!(
        history.lock().unwrap()[1].headers["if-none-match"],
        "\"v1\""
    );
    assert_eq!(String::from_utf8(output.stdout).unwrap().lines().count(), 1);
    assert!(!dir.path().join("state").exists());
}

#[tokio::test]
async fn chunked_feed_exceeding_8_mib_is_rejected_without_oom() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let server = tokio::spawn(async move {
        if let Ok((mut stream, _)) = listener.accept().await {
            let mut reader = BufReader::new(&mut stream);
            let mut line = String::new();
            while reader.read_line(&mut line).await.unwrap_or(0) > 0 {
                if line == "\r\n" {
                    break;
                }
                line.clear();
            }
            let _ = stream
                .write_all(
                    b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nContent-Type: application/xml\r\n\r\n",
                )
                .await;
            // Stream 9 MiB in 256 KiB chunks (no Content-Length header).
            let chunk_size = 256 * 1024;
            let header = format!("{chunk_size:x}\r\n");
            let payload = vec![b'a'; chunk_size];
            for _ in 0..36 {
                if stream.write_all(header.as_bytes()).await.is_err()
                    || stream.write_all(&payload).await.is_err()
                    || stream.write_all(b"\r\n").await.is_err()
                {
                    break;
                }
            }
            let _ = stream.write_all(b"0\r\n\r\n").await;
        }
    });

    fs::write(
        root.join("test.toml"),
        format!(
            r#"
        emit_unmatched = true
        [[feeds]]
        name = "huge"
        url = "http://{addr}/feed.xml"
    "#
        ),
    )
    .unwrap();

    let out = tokio::task::spawn_blocking({
        let root = root.to_path_buf();
        move || cli(&root).arg("--once").output().unwrap()
    })
    .await
    .unwrap();
    server.abort();
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("exceeds 8 MiB"), "stderr={stderr}");
}

#[tokio::test]
async fn partial_feed_failure_warns_by_default_and_fails_with_strict() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    fs::write(root.join("good.xml"), RSS).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        for _ in 0..4 {
            if let Ok((mut stream, _)) = listener.accept().await {
                let mut reader = BufReader::new(&mut stream);
                let mut line = String::new();
                while reader.read_line(&mut line).await.unwrap_or(0) > 0 {
                    if line == "\r\n" {
                        break;
                    }
                    line.clear();
                }
                let _ = stream
                    .write_all(b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\n\r\n")
                    .await;
            }
        }
    });

    fs::write(
        root.join("test.toml"),
        format!(
            r#"
        emit_unmatched = true
        [[feeds]]
        name = "good"
        url = "good.xml"
        [[feeds]]
        name = "broken"
        url = "http://{addr}/fail.xml"
    "#
        ),
    )
    .unwrap();

    // Default mode: partial failure exits 0 with structured stderr warning.
    let out = tokio::task::spawn_blocking({
        let root = root.to_path_buf();
        move || cli(&root).args(["--once", "--dry-run"]).output().unwrap()
    })
    .await
    .unwrap();
    assert!(
        out.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(String::from_utf8_lossy(&out.stderr).contains("partial_feed_failure"));

    // --strict mode: partial failure exits non-zero.
    let strict_out = tokio::task::spawn_blocking({
        let root = root.to_path_buf();
        move || {
            cli(&root)
                .args(["--once", "--dry-run", "--strict"])
                .output()
                .unwrap()
        }
    })
    .await
    .unwrap();
    assert!(!strict_out.status.success());

    // All feeds failing: exits non-zero even without --strict.
    fs::write(
        root.join("test.toml"),
        format!(
            r#"
        emit_unmatched = true
        [[feeds]]
        name = "broken"
        url = "http://{addr}/fail.xml"
    "#
        ),
    )
    .unwrap();
    let all_fail = tokio::task::spawn_blocking({
        let root = root.to_path_buf();
        move || cli(&root).args(["--once", "--dry-run"]).output().unwrap()
    })
    .await
    .unwrap();
    server.abort();
    assert!(!all_fail.status.success());
    assert!(String::from_utf8_lossy(&all_fail.stderr).contains("all 1 feeds failed"));
}

#[tokio::test]
async fn webhook_429_respects_retry_after_and_permanent_failure_preserves_etag() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    // Serve RSS with ETag "e1", and fail all webhook attempts with 429 + Retry-After: 0.
    let hook_attempts = Arc::new(Mutex::new(0usize));
    let attempts_clone = hook_attempts.clone();
    let server = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let mut reader = BufReader::new(&mut stream);
            let mut req_line = String::new();
            if reader.read_line(&mut req_line).await.unwrap_or(0) == 0 {
                continue;
            }
            let mut content_len = 0usize;
            loop {
                let mut line = String::new();
                if reader.read_line(&mut line).await.unwrap_or(0) == 0 || line == "\r\n" {
                    break;
                }
                if let Some((k, v)) = line.split_once(':') {
                    if k.eq_ignore_ascii_case("content-length") {
                        content_len = v.trim().parse().unwrap_or(0);
                    }
                }
            }
            if content_len > 0 {
                let mut body = vec![0u8; content_len];
                let _ = reader.read_exact(&mut body).await;
            }
            if req_line.starts_with("GET /feed.xml ") {
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nETag: \"e1\"\r\nContent-Length: {}\r\n\r\n{}",
                    RSS.len(),
                    RSS
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            } else if req_line.starts_with("POST /hook ") {
                *attempts_clone.lock().unwrap() += 1;
                let _ = stream
                    .write_all(
                        b"HTTP/1.1 429 Too Many Requests\r\nRetry-After: 0\r\nContent-Length: 0\r\n\r\n",
                    )
                    .await;
            }
        }
    });

    fs::write(
        root.join("test.toml"),
        format!(
            r#"
        max_attempts = 2
        webhook_url = "http://{addr}/hook"
        [[feeds]]
        name = "wire"
        url = "http://{addr}/feed.xml"
        [[rules]]
        name = "nvda"
        tickers = ["NVDA"]
    "#
        ),
    )
    .unwrap();

    let out = tokio::task::spawn_blocking({
        let root = root.to_path_buf();
        move || cli(&root).arg("--once").output().unwrap()
    })
    .await
    .unwrap();
    server.abort();
    assert!(!out.status.success());
    assert_eq!(*hook_attempts.lock().unwrap(), 2);

    // State must NOT store ETag "e1" or mark the failed item seen, so next poll retries.
    let state = State::load(&root.join("state/seen.json")).unwrap();
    assert!(state.validators.is_empty());
    assert!(state.seen.is_empty());
}
