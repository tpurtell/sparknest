//! End-to-end CLI tests for `nest config ls|get|set|reset` against a local
//! Unix-socket `/v1/settings` server, verifying ADR-056 / ADR-123
//! `wal-checkpoint-secs` parsing, duration suffixes, range validation, and reset.

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use nest_types::Setting;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::path::Path;
use std::process::Command;
use std::sync::{Arc, Mutex};
use tokio::net::UnixListener;

fn nest_bin() -> &'static str {
    env!("CARGO_BIN_EXE_nest")
}

fn json_resp(status: StatusCode, body: Value) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(Full::new(Bytes::from(serde_json::to_vec(&body).unwrap())))
        .unwrap()
}

fn settings_payload(overrides: &HashMap<String, u64>) -> Value {
    let all: Vec<Value> = Setting::ALL
        .iter()
        .map(|s| {
            let (min, max) = s.range();
            let value = overrides
                .get(s.name())
                .copied()
                .unwrap_or_else(|| s.default_value());
            json!({
                "name": s.name(),
                "value": value,
                "host": Value::Null,
                "default": s.default_value(),
                "set": overrides.contains_key(s.name()),
                "unit": s.unit(),
                "min": min,
                "max": max,
                "about": s.about(),
            })
        })
        .collect();
    json!({ "settings": all })
}

async fn handle(
    req: Request<hyper::body::Incoming>,
    state: Arc<Mutex<HashMap<String, u64>>>,
) -> Result<Response<Full<Bytes>>, std::convert::Infallible> {
    let method = req.method().clone();
    let path = req.uri().path().to_string();
    if method == Method::GET && path == "/v1/settings" {
        let map = state.lock().unwrap();
        return Ok(json_resp(StatusCode::OK, settings_payload(&map)));
    }
    if let Some(name) = path.strip_prefix("/v1/settings/") {
        let Some(s) = Setting::parse(name) else {
            return Ok(json_resp(
                StatusCode::NOT_FOUND,
                json!({ "error": format!("no setting {name:?}") }),
            ));
        };
        if method == Method::PUT {
            let bytes = req.into_body().collect().await.unwrap().to_bytes();
            let body: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
            let Some(v) = body.get("value").and_then(Value::as_u64) else {
                return Ok(json_resp(
                    StatusCode::BAD_REQUEST,
                    json!({ "error": format!("{} takes a number ({})", s.name(), s.unit()) }),
                ));
            };
            let (min, max) = s.range();
            if !(min..=max).contains(&v) {
                return Ok(json_resp(
                    StatusCode::BAD_REQUEST,
                    json!({ "error": format!("{name} must be {min}..={max} {}", s.unit()) }),
                ));
            }
            state.lock().unwrap().insert(name.to_string(), v);
            return Ok(json_resp(
                StatusCode::OK,
                json!({ "name": name, "value": v }),
            ));
        }
        if method == Method::DELETE {
            state.lock().unwrap().remove(name);
            return Ok(json_resp(
                StatusCode::OK,
                json!({ "name": name, "value": s.default_value() }),
            ));
        }
    }
    Ok(json_resp(
        StatusCode::NOT_FOUND,
        json!({ "error": format!("unexpected {method} {path}") }),
    ))
}

async fn run_cli(sock: &Path, args: &[&str]) -> (bool, String, String) {
    let sock = sock.to_path_buf();
    let args: Vec<String> = args.iter().map(|s| (*s).to_string()).collect();
    tokio::task::spawn_blocking(move || {
        let out = Command::new(nest_bin())
            .env_remove("SPARKNEST_CONFIG")
            .env_remove("SPARKNEST_SOCKET")
            .arg("--socket")
            .arg(&sock)
            .args(&args)
            .output()
            .expect("spawn nest binary");
        (
            out.status.success(),
            String::from_utf8_lossy(&out.stdout).into_owned(),
            String::from_utf8_lossy(&out.stderr).into_owned(),
        )
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn nest_config_ls_get_set_reset_wal_checkpoint_secs() {
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("api.sock");
    let listener = UnixListener::bind(&sock).unwrap();
    let state: Arc<Mutex<HashMap<String, u64>>> = Arc::new(Mutex::new(HashMap::new()));
    let srv_state = state.clone();
    let server = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let st = srv_state.clone();
            tokio::spawn(async move {
                let _ = http1::Builder::new()
                    .serve_connection(
                        TokioIo::new(stream),
                        service_fn(move |r| handle(r, st.clone())),
                    )
                    .await;
            });
        }
    });

    // ls includes wal-checkpoint-secs with default 30 s.
    let (ok, out, err) = run_cli(&sock, &["config", "ls"]).await;
    assert!(ok, "ls failed: {err}");
    assert!(
        out.contains("wal-checkpoint-secs") && out.contains("30 s") && out.contains("(default)"),
        "{out}"
    );

    // get --json reports exact metadata.
    let (ok, out, err) = run_cli(&sock, &["--json", "config", "get", "wal-checkpoint-secs"]).await;
    assert!(ok, "get failed: {err}");
    let v: Value = serde_json::from_str(&out).unwrap();
    let row = &v["settings"][0];
    assert_eq!(row["name"], "wal-checkpoint-secs");
    assert_eq!(row["value"], 30);
    assert_eq!(row["default"], 30);
    assert_eq!(row["set"], false);
    assert_eq!(row["unit"], "s");
    assert_eq!(row["min"], 1);
    assert_eq!(row["max"], 3600);

    // set accepts bare seconds and s/m/h/exact-ms duration suffixes.
    for (input, expect) in [
        ("45", 45u64),
        ("30s", 30),
        ("5m", 300),
        ("1h", 3600),
        ("1000ms", 1),
    ] {
        let (ok, out, err) = run_cli(
            &sock,
            &["--json", "config", "set", "wal-checkpoint-secs", input],
        )
        .await;
        assert!(ok, "set {input} failed: {err}");
        let v: Value = serde_json::from_str(&out).unwrap();
        assert_eq!(v["settings"][0]["value"], expect, "input={input}");
        assert_eq!(v["settings"][0]["set"], true, "input={input}");
        assert_eq!(
            state.lock().unwrap().get("wal-checkpoint-secs"),
            Some(&expect)
        );
    }

    // Sub-second / fractional seconds are refused client-side before sending.
    for bad in ["500ms", "1.5s", "-10", "2d"] {
        let (ok, _out, err) = run_cli(&sock, &["config", "set", "wal-checkpoint-secs", bad]).await;
        assert!(!ok, "expected failure for {bad:?}");
        assert!(!err.is_empty(), "expected stderr for {bad:?}");
    }

    // Out-of-range values hit server HTTP 400 bounds enforcement.
    for oob in ["0", "0s", "3601", "2h"] {
        let (ok, _out, err) = run_cli(&sock, &["config", "set", "wal-checkpoint-secs", oob]).await;
        assert!(!ok, "expected out-of-range failure for {oob:?}");
        assert!(
            err.contains("1..=3600 s"),
            "expected range message for {oob:?}, got: {err}"
        );
    }

    // reset restores the 30 s default.
    let (ok, out, err) =
        run_cli(&sock, &["--json", "config", "reset", "wal-checkpoint-secs"]).await;
    assert!(ok, "reset failed: {err}");
    let v: Value = serde_json::from_str(&out).unwrap();
    assert_eq!(v["settings"][0]["value"], 30);
    assert_eq!(v["settings"][0]["set"], false);
    assert!(!state.lock().unwrap().contains_key("wal-checkpoint-secs"));

    server.abort();
}
