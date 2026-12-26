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
        assert_eq!(request.headers["content-type"], "application/json");
        let mut mac = Hmac::<Sha256>::new_from_slice(TEST_INPUT.as_bytes()).unwrap();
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

async fn accept_feed(server: &TcpListener) -> TcpStream {
    let (mut stream, _) = server.accept().await.unwrap();
    assert!(read_request(&mut stream).await.line.starts_with("GET /"));
    stream
}

async fn respond_with_rss(mut stream: TcpStream) {
    let response = format!(
        "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{RSS}",
        RSS.len()
    );
    stream.write_all(response.as_bytes()).await.unwrap();
}

#[tokio::test]
async fn fetches_are_bounded_and_config_order_breaks_ties() {
    use tokio::time::{timeout, Duration};
    let dir = tempdir().unwrap();
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = server.local_addr().unwrap();
    let mut config = String::from("max_concurrency = 2\ntimeout_secs = 5\nemit_unmatched = true\n");
    for index in 1..=3 {
        config.push_str(&format!(
            "\n[[feeds]]\nname = 'wire{index}'\nurl = 'http://{addr}/{index}'\n"
        ));
    }
    fs::write(dir.path().join("test.toml"), config).unwrap();
    let mut command = cli(dir.path());
    let run = tokio::task::spawn_blocking(move || command.arg("--dry-run").output().unwrap());
    timeout(Duration::from_secs(4), async {
        let first = accept_feed(&server).await;
        let second = accept_feed(&server).await;
        assert!(timeout(Duration::from_millis(100), server.accept())
            .await
            .is_err());
        respond_with_rss(second).await;
        respond_with_rss(accept_feed(&server).await).await;
        respond_with_rss(first).await;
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
    use tokio::time::{sleep, timeout, Duration};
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
