// SPDX-License-Identifier: Apache-2.0
//! HTTP handler tests that exercise the router in-process (no live socket).
//! Most cover the request paths that terminate *before* any upstream work: auth,
//! read-only push rejection, request validation, health, and metrics. One drives
//! the upstream-failure path (a clone against a bogus upstream) to check the 502
//! and error accounting. The happy-path end-to-end git flow lives in `e2e.rs`.

use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use git_cache_proxy::auth::Auth;
use git_cache_proxy::config::UpstreamCredential;
use git_cache_proxy::git::{GitCache, GitConfig};
use git_cache_proxy::lfs::{Lfs, LfsConfig};
use git_cache_proxy::metrics::Metrics;
use git_cache_proxy::server::{AppState, router};
use helpers::Logs;
use tower::ServiceExt; // for `oneshot`

mod helpers;

#[tokio::test]
async fn health_endpoints_return_ok() {
    assert_eq!(
        get(state(anon_auth()), "/healthz").await.status(),
        StatusCode::OK
    );

    // `/readyz` now writes a probe file into the cache root, so give it a real
    // writable dir (kept alive for the duration of the calls).
    let cache = tempfile::tempdir().unwrap();
    let mut st = state(anon_auth());
    st.cache_root = cache.path().to_path_buf();
    let resp = get(st, "/readyz").await;
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(body_string(resp).await, "ok");
}

#[tokio::test]
async fn readyz_reports_unwritable_cache_as_not_ready() {
    // Point the cache root *under a regular file* so `create_dir_all` fails;
    // readiness must then report 503 rather than a hollow "ok".
    let file = tempfile::NamedTempFile::new().unwrap();
    let mut st = state(anon_auth());
    st.cache_root = file.path().join("cache");
    let resp = get(st, "/readyz").await;
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
}

#[tokio::test]
async fn push_over_get_is_rejected() {
    let resp = get(
        state(anon_auth()),
        "/repo.git/info/refs?service=git-receive-pack",
    )
    .await;
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn push_over_post_is_rejected() {
    let resp = router(state(anon_auth()))
        .oneshot(
            Request::post("/repo.git/git-receive-pack")
                .body(Body::from("0000"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn info_refs_requires_upload_pack_service() {
    // No `service=` param -> dumb-http request, which we don't support.
    let resp = get(state(anon_auth()), "/repo.git/info/refs").await;
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn unknown_path_is_not_found() {
    let resp = get(state(anon_auth()), "/not/a/git/endpoint").await;
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn serve_token_required_when_configured() {
    let st = state(shared_token_auth("s3cret"));

    // Missing token -> 401.
    let resp = get(st.clone(), "/repo.git/info/refs?service=git-upload-pack").await;
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

    // Wrong token -> 401.
    let resp = router(st.clone())
        .oneshot(
            Request::get("/repo.git/info/refs?service=git-upload-pack")
                .header(header::AUTHORIZATION, "Bearer wrong")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn valid_token_passes_auth() {
    // The correct bearer clears auth; the path is then not a git endpoint.
    // Reaching that 404 proves auth was accepted, not short-circuited with a 401.
    let resp = router(state(shared_token_auth("s3cret")))
        .oneshot(
            Request::get("/not/a/git/endpoint")
                .header(header::AUTHORIZATION, "Bearer s3cret")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn pushes_and_dumb_http_are_refused_before_auth() {
    // Refused for everyone, so there is nothing to authenticate.
    let resp = get(
        state(shared_token_auth("s3cret")),
        "/repo.git/info/refs?service=git-receive-pack",
    )
    .await;
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    let resp = get(state(shared_token_auth("s3cret")), "/repo.git/info/refs").await;
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn reserved_suffix_repo_path_is_rejected() {
    // A client path carrying an internal suffix could otherwise resolve onto a
    // mirror's in-flight clone dir (`.__incoming__`) or a mirror mid-eviction
    // (`.__evicting__`); resolve rejects both before any upstream work.
    let resp = get(
        state(anon_auth()),
        "/repo.__incoming__.git/info/refs?service=git-upload-pack",
    )
    .await;
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

    let resp = get(
        state(anon_auth()),
        "/repo.__evicting__.git/info/refs?service=git-upload-pack",
    )
    .await;
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

    let resp = router(state(anon_auth()))
        .oneshot(
            Request::post("/repo.__incoming__.git/git-upload-pack")
                .body(Body::from("0000"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn upload_pack_rejects_undecodable_body() {
    // A gzip Content-Encoding with a body that is not gzip fails to decode -> 400,
    // before any upstream work.
    let resp = router(state(anon_auth()))
        .oneshot(
            Request::post("/repo.git/git-upload-pack")
                .header(header::CONTENT_ENCODING, "gzip")
                .body(Body::from("this is not gzip"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn upstream_failure_returns_bad_gateway_and_records_error() {
    // A real (but doomed) clone: the upstream points at a path that does not
    // exist, so `git clone --mirror` fails and the request surfaces a 502.
    let logs = Logs::capture();
    let cache = tempfile::tempdir().unwrap();
    let metrics = Arc::new(Metrics::new());
    let cfg = GitConfig {
        fetch_ttl: Duration::from_secs(10),
        ..helpers::test_git_config()
    };
    let lfs = Arc::new(Lfs::new(
        LfsConfig {
            upstream_base: "file:///nonexistent/git-cache-proxy-upstream".into(),
            cache_root: cache.path().to_path_buf(),
            upstream_auth_header: None,
        },
        None,
    ));
    let st = AppState {
        cache: Arc::new(GitCache::new(cfg, metrics.clone(), None)),
        lfs,
        upstream_base: "file:///nonexistent/git-cache-proxy-upstream".into(),
        cache_root: cache.path().to_path_buf(),
        auth: anon_auth(),
        upstream_credential: UpstreamCredential::Static,
        max_decoded_body: 512 * 1024 * 1024,
        max_concurrent: 0,
        metrics: metrics.clone(),
    };

    let resp = get(st, "/missing.git/info/refs?service=git-upload-pack").await;
    assert_eq!(resp.status(), StatusCode::BAD_GATEWAY);

    // Logged once, where the clone failed; the handler does not repeat it.
    let logs = logs.read();
    assert_eq!(1, logs.matches(" WARN ").count(), "{logs}");
    assert!(logs.contains("upstream operation failed"), "{logs}");
    assert!(logs.contains("repo=\"missing.git\""), "{logs}");

    let scraped = metrics.gather();
    // A failed clone records under the `-` sentinel, not the client-supplied path,
    // so a flood of doomed repo names cannot inflate label cardinality.
    assert!(
        scraped.contains(r#"op="clone",repo="-",result="error""#),
        "expected clone error metric under `-`, got:\n{scraped}"
    );
    assert!(
        !scraped.contains(r#"repo="missing.git""#),
        "failed repo name must not appear as a label, got:\n{scraped}"
    );
    assert!(
        scraped.contains(r#"result="upstream_error""#),
        "expected request upstream_error metric, got:\n{scraped}"
    );
}

#[tokio::test]
async fn upload_pack_upstream_failure_returns_bad_gateway() {
    // A POST upload-pack against a doomed upstream: the mirror does not exist, so
    // the handler clones, the clone fails (not an auth error), and in static mode
    // that is a 502 - not the client 401 the `client` upstream-credential mode
    // gives on an auth failure.
    let cache = tempfile::tempdir().unwrap();
    let metrics = Arc::new(Metrics::new());
    let upstream = "file:///nonexistent/git-cache-proxy-upstream";
    let cfg = GitConfig {
        fetch_ttl: Duration::from_secs(10),
        ..helpers::test_git_config()
    };
    let lfs = Arc::new(Lfs::new(
        LfsConfig {
            upstream_base: upstream.into(),
            cache_root: cache.path().to_path_buf(),
            upstream_auth_header: None,
        },
        None,
    ));
    let st = AppState {
        cache: Arc::new(GitCache::new(cfg, metrics.clone(), None)),
        lfs,
        upstream_base: upstream.into(),
        cache_root: cache.path().to_path_buf(),
        auth: anon_auth(),
        upstream_credential: UpstreamCredential::Static,
        max_decoded_body: 512 * 1024 * 1024,
        max_concurrent: 0,
        metrics,
    };

    let resp = router(st)
        .oneshot(
            Request::post("/missing.git/git-upload-pack")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_GATEWAY);
}

#[tokio::test]
async fn upload_pack_local_failure_is_logged_by_the_handler() {
    // The cache root is a file, so creating the mirror's parent fails before any
    // upstream git runs: a local error the handler logs, not the git layer.
    let logs = Logs::capture();
    let root = tempfile::NamedTempFile::new().unwrap();
    let metrics = Arc::new(Metrics::new());
    let upstream = "file:///nonexistent/git-cache-proxy-upstream";
    let cfg = GitConfig {
        fetch_ttl: Duration::from_secs(10),
        ..helpers::test_git_config()
    };
    let lfs = Arc::new(Lfs::new(
        LfsConfig {
            upstream_base: upstream.into(),
            cache_root: root.path().to_path_buf(),
            upstream_auth_header: None,
        },
        None,
    ));
    let st = AppState {
        cache: Arc::new(GitCache::new(cfg, metrics.clone(), None)),
        lfs,
        upstream_base: upstream.into(),
        cache_root: root.path().to_path_buf(),
        auth: anon_auth(),
        upstream_credential: UpstreamCredential::Static,
        max_decoded_body: 512 * 1024 * 1024,
        max_concurrent: 0,
        metrics,
    };

    let resp = router(st)
        .oneshot(
            Request::post("/missing.git/git-upload-pack")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_GATEWAY);
    let logs = logs.read();
    assert_eq!(1, logs.matches(" WARN ").count(), "{logs}");
    assert!(logs.contains("ensure mirror exists failed"), "{logs}");
    assert!(logs.contains("create cache parent"), "{logs}");
}

#[tokio::test]
async fn unspawnable_git_is_logged_by_the_handler() {
    // git cannot start, so the clone fails with no upstream diagnostic to
    // classify: it still counts as an upstream error, and the handler logs it.
    let logs = Logs::capture();
    let cache = tempfile::tempdir().unwrap();
    let metrics = Arc::new(Metrics::new());
    let upstream = "file:///nonexistent/git-cache-proxy-upstream";
    let cfg = GitConfig {
        git_binary: cache.path().join("missing-git").to_str().unwrap().into(),
        fetch_ttl: Duration::from_secs(10),
        ..helpers::test_git_config()
    };
    let lfs = Arc::new(Lfs::new(
        LfsConfig {
            upstream_base: upstream.into(),
            cache_root: cache.path().to_path_buf(),
            upstream_auth_header: None,
        },
        None,
    ));
    let st = AppState {
        cache: Arc::new(GitCache::new(cfg, metrics.clone(), None)),
        lfs,
        upstream_base: upstream.into(),
        cache_root: cache.path().to_path_buf(),
        auth: anon_auth(),
        upstream_credential: UpstreamCredential::Static,
        max_decoded_body: 512 * 1024 * 1024,
        max_concurrent: 0,
        metrics: metrics.clone(),
    };

    let resp = get(st, "/missing.git/info/refs?service=git-upload-pack").await;
    assert_eq!(resp.status(), StatusCode::BAD_GATEWAY);
    let logs = logs.read();
    assert_eq!(1, logs.matches(" WARN ").count(), "{logs}");
    assert!(logs.contains("ensure_fresh failed"), "{logs}");
    let scraped = metrics.gather();
    assert!(
        scraped.contains(r#"op="clone",repo="-",result="error""#),
        "{scraped}"
    );
}

#[tokio::test]
async fn concurrency_limit_serializes_without_deadlock() {
    // The limit wraps the git-serving fallback (health/readiness/metrics are
    // exempt), and is shared across per-connection service clones. Three
    // concurrent requests through a limit of 1 must serialize and all still
    // complete - proving permits are released and reused, not leaked. A
    // dumb-http info/refs is a limited route that returns without upstream work.
    let mut st = state(anon_auth());
    st.max_concurrent = 1;
    let app = router(st);
    let hit = || {
        app.clone().oneshot(
            Request::get("/repo.git/info/refs")
                .body(Body::empty())
                .unwrap(),
        )
    };
    let (a, b, c) = tokio::join!(hit(), hit(), hit());
    for r in [a, b, c] {
        assert_eq!(r.unwrap().status(), StatusCode::BAD_REQUEST);
    }
}

#[tokio::test]
async fn metrics_endpoint_renders_recorded_series() {
    let st = state(anon_auth());
    // Drive an auth rejection so at least one series exists, then scrape.
    let _ = get(st.clone(), "/repo.git/info/refs?service=git-receive-pack").await;

    let resp = get(st.clone(), "/metrics").await;
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok()),
        Some("text/plain; version=0.0.4")
    );
    let body = body_string(resp).await;
    assert!(
        body.contains("gitcacheproxy_requests_total"),
        "metrics body missing request counter: {body}"
    );
}

#[tokio::test]
async fn v2_ls_refs_upstream_failure_returns_bad_gateway() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = axum::Router::new().fallback(axum::routing::any(|| async {
        StatusCode::INTERNAL_SERVER_ERROR
    }));
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let mut st = state(anon_auth());
    st.upstream_base = format!("http://{addr}");
    let resp = router(st.clone())
        .oneshot(
            Request::post("/repo.git/git-upload-pack")
                .header("git-protocol", "version=2")
                .header(
                    header::CONTENT_TYPE,
                    "application/x-git-upload-pack-request",
                )
                .body(Body::from(&b"0014command=ls-refs\n0000"[..]))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_GATEWAY);
    let scraped = st.metrics.gather();
    assert!(
        scraped.contains(
            r#"gitcacheproxy_requests_total{kind="upload_pack",repo="-",result="upstream_error"} 1"#
        ),
        "{scraped}"
    );

    // Shutdown cancellation returns 502 without double-logging (`upstream_failure_logged`).
    st.cache.shutdown();
    let resp = router(st)
        .oneshot(
            Request::post("/repo.git/git-upload-pack")
                .header("git-protocol", "version=2")
                .header(
                    header::CONTENT_TYPE,
                    "application/x-git-upload-pack-request",
                )
                .body(Body::from(&b"0014command=ls-refs\n0000"[..]))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_GATEWAY);
    server.abort();
}

#[tokio::test]
async fn cold_v2_info_refs_upstream_failure_returns_bad_gateway() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = axum::Router::new().fallback(axum::routing::any(|| async {
        StatusCode::INTERNAL_SERVER_ERROR
    }));
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let mut st = state(anon_auth());
    st.upstream_base = format!("http://{addr}");
    let resp = router(st.clone())
        .oneshot(
            Request::get("/repo.git/info/refs?service=git-upload-pack")
                .header("git-protocol", "version=2")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_GATEWAY);

    st.cache.shutdown();
    let resp = router(st)
        .oneshot(
            Request::get("/repo.git/info/refs?service=git-upload-pack")
                .header("git-protocol", "version=2")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_GATEWAY);
    server.abort();
}

// --- Test helpers ---------------------------------------------------------

/// An anonymous `Auth`: no client credential is checked.
fn anon_auth() -> Arc<Auth> {
    Arc::new(Auth::anonymous())
}

/// A shared-secret `Auth` accepting exactly `token` as a bearer credential.
fn shared_token_auth(token: &str) -> Arc<Auth> {
    Arc::new(Auth::shared(token))
}

fn state(auth: Arc<Auth>) -> AppState {
    // None of these tests reach the cache dir; a path under the temp dir that is
    // never created is fine, and keeps the test filesystem-free.
    let cache_root = std::env::temp_dir().join("git-cache-proxy-tests-unused");
    let metrics = Arc::new(Metrics::new());
    let cfg = GitConfig {
        fetch_ttl: Duration::from_secs(10),
        ..helpers::test_git_config()
    };
    let lfs = Arc::new(Lfs::new(
        LfsConfig {
            upstream_base: "https://upstream.invalid".into(),
            cache_root: cache_root.clone(),
            upstream_auth_header: None,
        },
        None,
    ));
    AppState {
        cache: Arc::new(GitCache::new(cfg, metrics.clone(), None)),
        lfs,
        upstream_base: "https://upstream.invalid".into(),
        cache_root,
        auth,
        upstream_credential: UpstreamCredential::Static,
        max_decoded_body: 512 * 1024 * 1024,
        max_concurrent: 0,
        metrics,
    }
}

async fn get(state: AppState, uri: &str) -> axum::http::Response<Body> {
    router(state)
        .oneshot(Request::get(uri).body(Body::empty()).unwrap())
        .await
        .unwrap()
}

async fn body_string(resp: axum::http::Response<Body>) -> String {
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    String::from_utf8_lossy(&bytes).into_owned()
}
