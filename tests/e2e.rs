// SPDX-License-Identifier: Apache-2.0
//! End-to-end test: a real `git` client clones through a live proxy instance
//! whose upstream is a local `file://` bare repo. Exercises the full path -
//! `clone --mirror`, ref advertisement, and the streamed `upload-pack` - plus
//! that all refs (branches/tags, not just HEAD) are served, that per-repo
//! upstream metrics are recorded, and that pushes are rejected over the wire.
//!
//! Requires `git` on PATH (the proxy's whole design delegates to it).

use std::io::Write;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use axum::body::{Body, Bytes};
use axum::http::{Request, StatusCode};
use git_cache_proxy::auth::Auth;
use git_cache_proxy::config::UpstreamCredential;
use git_cache_proxy::evict::CacheIndex;
use git_cache_proxy::git::{GitCache, GitConfig, RefreshConfig};
use git_cache_proxy::lfs::{Lfs, LfsConfig};
use git_cache_proxy::metrics::Metrics;
use git_cache_proxy::repo::resolve;
use git_cache_proxy::server::{AppState, router};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tower::ServiceExt; // for `oneshot`

mod helpers;

/// A retained mirror must fetch configured B even while origin still points to A.
#[tokio::test]
async fn reused_mirror_fetches_configured_upstream_for_refs_and_missing_sha() {
    let old = tempfile::tempdir().unwrap();
    git(old.path(), &["init", "-q", "-b", "main", "."]);
    git(old.path(), &["commit", "-q", "--allow-empty", "-m", "old"]);
    let old_sha = git(old.path(), &["rev-parse", "HEAD"]).trim().to_string();
    git(old.path(), &["branch", "old-only"]);

    let new = tempfile::tempdir().unwrap();
    git(new.path(), &["init", "-q", "-b", "main", "."]);
    git(new.path(), &["commit", "-q", "--allow-empty", "-m", "new"]);
    let new_sha = git(new.path(), &["rev-parse", "HEAD"]).trim().to_string();
    git(new.path(), &["tag", "new-tag"]);
    git(new.path(), &["checkout", "-q", "-b", "hidden"]);
    git(
        new.path(),
        &["commit", "-q", "--allow-empty", "-m", "hidden"],
    );
    let hidden_sha = git(new.path(), &["rev-parse", "HEAD"]).trim().to_string();
    git(
        new.path(),
        &["config", "uploadpack.hideRefs", "refs/heads/hidden"],
    );
    git(
        new.path(),
        &["config", "uploadpack.allowAnySHA1InWant", "true"],
    );

    let cache = tempfile::tempdir().unwrap();
    let metrics = Arc::new(Metrics::new());
    let gitcache = GitCache::new(helpers::test_git_config(), metrics.clone(), None);
    let mut repo = git_cache_proxy::repo::RepoRef {
        name: "repo.git".into(),
        upstream_url: format!("file://{}", old.path().display()),
        cache_dir: cache.path().join("repo.git"),
    };
    gitcache.ensure_fresh(&repo, true, &[], None).await.unwrap();
    let pin = format!("refs/proxy-wants/{old_sha}");
    git(&repo.cache_dir, &["update-ref", &pin, &old_sha]);
    let origin = git(&repo.cache_dir, &["config", "remote.origin.url"]);
    repo.upstream_url = format!("file://{}", new.path().display());

    gitcache.ensure_fresh(&repo, true, &[], None).await.unwrap();
    assert_eq!(git(&repo.cache_dir, &["rev-parse", "main"]).trim(), new_sha);
    assert_eq!(
        git(&repo.cache_dir, &["rev-parse", "new-tag"]).trim(),
        new_sha
    );
    assert_eq!(git(&repo.cache_dir, &["rev-parse", &pin]).trim(), old_sha);
    let refs = git(&repo.cache_dir, &["for-each-ref", "--format=%(refname)"]);
    assert!(!refs.contains("refs/heads/old-only"), "{refs}");
    assert!(!refs.contains("refs/heads/hidden"), "{refs}");
    let missing = Command::new("git")
        .current_dir(&repo.cache_dir)
        .args(["cat-file", "-e", &hidden_sha])
        .output()
        .unwrap();
    assert!(!missing.status.success());

    // Skip full-ref refresh so only the SHA backfill can supply this object.
    let mut body = pkt(&format!("want {hidden_sha}\n"));
    body.extend_from_slice(b"0000");
    gitcache
        .ensure_fresh(&repo, false, &body, None)
        .await
        .unwrap();
    let hidden_pin = format!("refs/proxy-wants/{hidden_sha}");
    assert_eq!(
        git(&repo.cache_dir, &["rev-parse", &hidden_pin]).trim(),
        hidden_sha
    );
    gitcache.ensure_fresh(&repo, true, &[], None).await.unwrap();
    assert_eq!(
        git(&repo.cache_dir, &["rev-parse", &hidden_pin]).trim(),
        hidden_sha
    );
    assert_eq!(
        git(&repo.cache_dir, &["config", "remote.origin.url"]),
        origin
    );
    assert_eq!(want_fetch_ok_count(&metrics.gather()), 1);
}

/// Regression test for the gzip transport bug: git's smart-HTTP client
/// compresses the `git-upload-pack` request body and sends `Content-Encoding:
/// gzip`. The proxy must decode it before handing the bytes to `git
/// upload-pack`; before the fix it forwarded the gzip stream verbatim and
/// upload-pack died with "protocol error: bad line length character". The happy
/// path never caught this because git only gzips past a size threshold, so a tiny
/// clone slips through uncompressed. Here we build a protocol-v2 `ls-refs`
/// request, gzip it ourselves, and assert the proxy still serves the refs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn upload_pack_decodes_gzip_encoded_request() {
    // Upstream bare repo with a known branch.
    let work = tempfile::tempdir().unwrap();
    git(work.path(), &["init", "-q", "-b", "main", "."]);
    std::fs::write(work.path().join("README.md"), "hello\n").unwrap();
    git(work.path(), &["add", "."]);
    git(work.path(), &["commit", "-q", "-m", "init"]);

    let up = tempfile::tempdir().unwrap();
    let upstream_repo = up.path().join("repo.git");
    git(
        work.path(),
        &[
            "clone",
            "-q",
            "--mirror",
            ".",
            upstream_repo.to_str().unwrap(),
        ],
    );

    // Proxy over the file:// upstream (in-process, driven via `oneshot`).
    let cache = tempfile::tempdir().unwrap();
    let metrics = Arc::new(Metrics::new());
    let cfg = helpers::test_git_config();
    let state = AppState {
        cache: Arc::new(GitCache::new(cfg, metrics.clone(), None)),
        lfs: Arc::new(Lfs::new(
            LfsConfig {
                upstream_base: format!("file://{}", up.path().display()),
                cache_root: cache.path().to_path_buf(),
                upstream_auth_header: None,
            },
            None,
        )),
        upstream_base: format!("file://{}", up.path().display()),
        cache_root: cache.path().to_path_buf(),
        auth: Arc::new(Auth::anonymous()),
        upstream_credential: UpstreamCredential::Static,
        max_decoded_body: 512 * 1024 * 1024,
        max_concurrent: 8,
        metrics,
    };

    // Build a minimal protocol-v2 `ls-refs` request and gzip it, exactly as a
    // real client frames + compresses the POST body.
    let mut req = Vec::new();
    req.extend_from_slice(&pkt("command=ls-refs\n"));
    req.extend_from_slice(&pkt("object-format=sha1\n"));
    req.extend_from_slice(b"0001"); // delim-pkt: end of capabilities
    req.extend_from_slice(b"0000"); // flush-pkt: end of request
    let mut enc = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    enc.write_all(&req).unwrap();
    let gz = enc.finish().unwrap();

    let resp = router(state)
        .oneshot(
            Request::post("/repo.git/git-upload-pack")
                .header("content-type", "application/x-git-upload-pack-request")
                .header("content-encoding", "gzip")
                .header("git-protocol", "version=2")
                .body(Body::from(gz))
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(
        resp.status(),
        StatusCode::OK,
        "gzip-encoded upload-pack POST should be accepted"
    );
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let text = String::from_utf8_lossy(&body);
    assert!(
        text.contains("refs/heads/main"),
        "ls-refs response should list refs/heads/main; got: {text:?}"
    );
}

/// Regression test for GitHub PR checkouts: `actions/checkout` fetches the merge
/// commit by bare SHA, but that commit lives only under the unadvertised
/// `refs/pull/<n>/merge`, so `clone --mirror` never captured it and upload-pack
/// used to reject the `want` with "not our ref". The proxy must fetch the missing
/// SHA from upstream on demand and serve it.
///
/// The `file://` upstream here mimics GitHub: the pull ref is hidden from the
/// advertisement (`uploadpack.hideRefs`) yet fetchable by bare SHA
/// (`uploadpack.allowAnySHA1InWant`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn serves_want_by_sha_for_unadvertised_pull_ref() {
    // --- Upstream: a main branch, plus a merge commit reachable from no branch,
    //     stored only under the (soon-to-be-hidden) refs/pull/1/merge. ---
    let work = tempfile::tempdir().unwrap();
    git(work.path(), &["init", "-q", "-b", "main", "."]);
    std::fs::write(work.path().join("README.md"), "base\n").unwrap();
    git(work.path(), &["add", "."]);
    git(work.path(), &["commit", "-q", "-m", "base"]);

    let up = tempfile::tempdir().unwrap();
    let upstream_repo = up.path().join("repo.git");
    git(
        work.path(),
        &[
            "clone",
            "-q",
            "--mirror",
            ".",
            upstream_repo.to_str().unwrap(),
        ],
    );

    // A distinct merge-only commit, pushed to refs/pull/1/merge, then rewound off
    // main so it is reachable from no advertised ref.
    std::fs::write(work.path().join("pr.txt"), "merge\n").unwrap();
    git(work.path(), &["add", "."]);
    git(work.path(), &["commit", "-q", "-m", "pr-merge"]);
    let merge_sha = git(work.path(), &["rev-parse", "HEAD"]).trim().to_string();
    git(
        work.path(),
        &[
            "push",
            "-q",
            upstream_repo.to_str().unwrap(),
            "HEAD:refs/pull/1/merge",
        ],
    );
    git(work.path(), &["reset", "-q", "--hard", "HEAD~1"]);

    // Make the bare upstream behave like GitHub for pull refs.
    git(
        &upstream_repo,
        &["config", "uploadpack.hideRefs", "refs/pull"],
    );
    git(
        &upstream_repo,
        &["config", "uploadpack.allowAnySHA1InWant", "true"],
    );

    // --- Proxy over the file:// upstream. ---
    let cache = tempfile::tempdir().unwrap();
    let metrics = Arc::new(Metrics::new());
    let cfg = helpers::test_git_config();
    let state = AppState {
        cache: Arc::new(GitCache::new(cfg, metrics.clone(), None)),
        lfs: Arc::new(Lfs::new(
            LfsConfig {
                upstream_base: format!("file://{}", up.path().display()),
                cache_root: cache.path().to_path_buf(),
                upstream_auth_header: None,
            },
            None,
        )),
        upstream_base: format!("file://{}", up.path().display()),
        cache_root: cache.path().to_path_buf(),
        auth: Arc::new(Auth::anonymous()),
        upstream_credential: UpstreamCredential::Static,
        max_decoded_body: 512 * 1024 * 1024,
        max_concurrent: 8,
        metrics: metrics.clone(),
    };

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, router(state)).await.unwrap();
    });

    // Prime the mirror (a normal clone) and confirm the advertisement never leaks
    // the merge commit - it lives only under the hidden pull ref upstream.
    let dest = tempfile::tempdir().unwrap();
    let checkout = dest.path().join("checkout");
    let out = tokio::process::Command::new("git")
        .arg("clone")
        .arg("-q")
        .arg(format!("http://{addr}/repo.git"))
        .arg(&checkout)
        .env("GIT_TERMINAL_PROMPT", "0")
        .output()
        .await
        .expect("spawn git clone");
    assert!(
        out.status.success(),
        "initial clone failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    // Now fetch the merge commit by bare SHA, exactly as actions/checkout does on a
    // PR build. Before the fix this failed with "not our ref".
    let out = tokio::process::Command::new("git")
        .current_dir(&checkout)
        .arg("fetch")
        .arg("-q")
        .arg(format!("http://{addr}/repo.git"))
        .arg(&merge_sha)
        .env("GIT_TERMINAL_PROMPT", "0")
        .output()
        .await
        .expect("spawn git fetch by sha");
    assert!(
        out.status.success(),
        "fetch of PR merge commit by sha failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    // The fetched object is really present in the client now.
    let ty = git(&checkout, &["cat-file", "-t", &merge_sha]);
    assert_eq!(ty.trim(), "commit", "merge commit should be fetched");

    // The on-demand fetch was recorded as a distinct upstream op for the repo.
    let scraped = metrics.gather();
    assert!(
        scraped.contains(r#"op="want_fetch",repo="repo.git",result="ok""#),
        "missing want_fetch metric:\n{scraped}"
    );

    // A second bare-SHA fetch is served straight from the pinned mirror ref: no new
    // want_fetch op is recorded (the object is already present).
    let before = want_fetch_ok_count(&scraped);
    let out = tokio::process::Command::new("git")
        .current_dir(&checkout)
        .arg("fetch")
        .arg("-q")
        .arg(format!("http://{addr}/repo.git"))
        .arg(&merge_sha)
        .env("GIT_TERMINAL_PROMPT", "0")
        .output()
        .await
        .expect("spawn second git fetch by sha");
    assert!(out.status.success(), "second bare-sha fetch failed");
    assert_eq!(
        want_fetch_ok_count(&metrics.gather()),
        before,
        "a cached want should not trigger another upstream want_fetch"
    );

    server.abort();
}

/// When the wanted SHA cannot be obtained from upstream (here: it does not exist
/// at all), the on-demand fetch fails: the proxy records a `want_fetch` error and
/// leaves upload-pack to reject the want, exactly as it would without this feature.
/// This is the graceful-degradation path - no crash, no hang, no regression.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn want_by_sha_fetch_failure_is_recorded_and_degrades_gracefully() {
    let work = tempfile::tempdir().unwrap();
    git(work.path(), &["init", "-q", "-b", "main", "."]);
    std::fs::write(work.path().join("README.md"), "base\n").unwrap();
    git(work.path(), &["add", "."]);
    git(work.path(), &["commit", "-q", "-m", "base"]);

    let up = tempfile::tempdir().unwrap();
    let upstream_repo = up.path().join("repo.git");
    git(
        work.path(),
        &[
            "clone",
            "-q",
            "--mirror",
            ".",
            upstream_repo.to_str().unwrap(),
        ],
    );

    // A well-formed sha that no upstream object matches: the on-demand fetch for it
    // must fail rather than invent it.
    let bogus_sha = "0123456789abcdef0123456789abcdef01234567".to_string();

    let cache = tempfile::tempdir().unwrap();
    let metrics = Arc::new(Metrics::new());
    let cfg = helpers::test_git_config();
    let state = AppState {
        cache: Arc::new(GitCache::new(cfg, metrics.clone(), None)),
        lfs: Arc::new(Lfs::new(
            LfsConfig {
                upstream_base: format!("file://{}", up.path().display()),
                cache_root: cache.path().to_path_buf(),
                upstream_auth_header: None,
            },
            None,
        )),
        upstream_base: format!("file://{}", up.path().display()),
        cache_root: cache.path().to_path_buf(),
        auth: Arc::new(Auth::anonymous()),
        upstream_credential: UpstreamCredential::Static,
        max_decoded_body: 512 * 1024 * 1024,
        max_concurrent: 8,
        metrics: metrics.clone(),
    };

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, router(state)).await.unwrap();
    });

    let dest = tempfile::tempdir().unwrap();
    let checkout = dest.path().join("checkout");
    let out = tokio::process::Command::new("git")
        .arg("clone")
        .arg("-q")
        .arg(format!("http://{addr}/repo.git"))
        .arg(&checkout)
        .env("GIT_TERMINAL_PROMPT", "0")
        .output()
        .await
        .expect("spawn git clone");
    assert!(out.status.success(), "initial clone failed");

    // The bare-SHA fetch fails (the proxy could not obtain the object), rather than
    // hanging or 500-ing.
    let out = tokio::process::Command::new("git")
        .current_dir(&checkout)
        .arg("fetch")
        .arg("-q")
        .arg(format!("http://{addr}/repo.git"))
        .arg(&bogus_sha)
        .env("GIT_TERMINAL_PROMPT", "0")
        .output()
        .await
        .expect("spawn git fetch by sha");
    assert!(
        !out.status.success(),
        "fetch of an unobtainable sha should fail, not succeed"
    );

    // The failed on-demand fetch was recorded as a want_fetch error.
    let scraped = metrics.gather();
    assert!(
        scraped.contains(r#"op="want_fetch",repo="-",result="error""#),
        "missing want_fetch error metric:\n{scraped}"
    );

    server.abort();
}

/// Want-by-SHA pins are excluded from `fetch --prune` and `git gc`, so left
/// unchecked they would grow without bound. `max_wants` caps how many a mirror
/// keeps: fetching a second merge SHA past a cap of 1 must evict the older pin, so
/// the reserved namespace never accumulates beyond the cap.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn want_by_sha_pins_are_capped_per_mirror() {
    let work = tempfile::tempdir().unwrap();
    git(work.path(), &["init", "-q", "-b", "main", "."]);
    std::fs::write(work.path().join("README.md"), "base\n").unwrap();
    git(work.path(), &["add", "."]);
    git(work.path(), &["commit", "-q", "-m", "base"]);

    let up = tempfile::tempdir().unwrap();
    let upstream_repo = up.path().join("repo.git");
    git(
        work.path(),
        &[
            "clone",
            "-q",
            "--mirror",
            ".",
            upstream_repo.to_str().unwrap(),
        ],
    );

    // Two distinct merge-only commits under unadvertised pull refs, each reachable
    // from no branch - the shape `actions/checkout` fetches by bare SHA.
    let mut merge_shas = Vec::new();
    for n in 1..=2 {
        std::fs::write(work.path().join("pr.txt"), format!("merge {n}\n")).unwrap();
        git(work.path(), &["add", "."]);
        git(
            work.path(),
            &["commit", "-q", "-m", &format!("pr-merge-{n}")],
        );
        merge_shas.push(git(work.path(), &["rev-parse", "HEAD"]).trim().to_string());
        git(
            work.path(),
            &[
                "push",
                "-q",
                upstream_repo.to_str().unwrap(),
                &format!("HEAD:refs/pull/{n}/merge"),
            ],
        );
        git(work.path(), &["reset", "-q", "--hard", "HEAD~1"]);
    }
    git(
        &upstream_repo,
        &["config", "uploadpack.hideRefs", "refs/pull"],
    );
    git(
        &upstream_repo,
        &["config", "uploadpack.allowAnySHA1InWant", "true"],
    );

    let cache = tempfile::tempdir().unwrap();
    let metrics = Arc::new(Metrics::new());
    let cfg = GitConfig {
        max_wants: 1, // keep at most one pin per mirror
        ..helpers::test_git_config()
    };
    let state = AppState {
        cache: Arc::new(GitCache::new(cfg, metrics.clone(), None)),
        lfs: Arc::new(Lfs::new(
            LfsConfig {
                upstream_base: format!("file://{}", up.path().display()),
                cache_root: cache.path().to_path_buf(),
                upstream_auth_header: None,
            },
            None,
        )),
        upstream_base: format!("file://{}", up.path().display()),
        cache_root: cache.path().to_path_buf(),
        auth: Arc::new(Auth::anonymous()),
        upstream_credential: UpstreamCredential::Static,
        max_decoded_body: 512 * 1024 * 1024,
        max_concurrent: 8,
        metrics: metrics.clone(),
    };

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, router(state)).await.unwrap();
    });

    let dest = tempfile::tempdir().unwrap();
    let checkout = dest.path().join("checkout");
    let out = tokio::process::Command::new("git")
        .arg("clone")
        .arg("-q")
        .arg(format!("http://{addr}/repo.git"))
        .arg(&checkout)
        .env("GIT_TERMINAL_PROMPT", "0")
        .output()
        .await
        .expect("spawn git clone");
    assert!(out.status.success(), "initial clone failed");

    // Fetch both merge commits by bare SHA, in order. Each pins a reserved ref; the
    // second push over the cap must evict the first.
    for sha in &merge_shas {
        let out = tokio::process::Command::new("git")
            .current_dir(&checkout)
            .arg("fetch")
            .arg("-q")
            .arg(format!("http://{addr}/repo.git"))
            .arg(sha)
            .env("GIT_TERMINAL_PROMPT", "0")
            .output()
            .await
            .expect("spawn git fetch by sha");
        assert!(
            out.status.success(),
            "bare-sha fetch failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    // The mirror retains exactly one pin - the cap - not one per fetched SHA.
    let mirror = cache.path().join("repo.git");
    let pins = git(
        &mirror,
        &["for-each-ref", "--format=%(refname)", "refs/proxy-wants/"],
    );
    let pins: Vec<&str> = pins.lines().collect();
    assert_eq!(
        pins.len(),
        1,
        "pins should be capped at max_wants, got: {pins:?}"
    );

    server.abort();
}

/// A single request that `want`s more missing SHAs than `max_wants` must fetch and
/// pin only up to the cap, never the whole set - so one client cannot make a mirror
/// grow without bound in one go. Drives `ensure_fresh` directly with a two-`want`
/// body against a cap of one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn caps_want_by_sha_fetch_within_a_single_request() {
    use git_cache_proxy::repo;

    let work = tempfile::tempdir().unwrap();
    git(work.path(), &["init", "-q", "-b", "main", "."]);
    std::fs::write(work.path().join("README.md"), "base\n").unwrap();
    git(work.path(), &["add", "."]);
    git(work.path(), &["commit", "-q", "-m", "base"]);

    let up = tempfile::tempdir().unwrap();
    let upstream_repo = up.path().join("repo.git");
    git(
        work.path(),
        &[
            "clone",
            "-q",
            "--mirror",
            ".",
            upstream_repo.to_str().unwrap(),
        ],
    );

    // Two merge-only commits under unadvertised pull refs.
    let mut merge_shas = Vec::new();
    for n in 1..=2 {
        std::fs::write(work.path().join("pr.txt"), format!("merge {n}\n")).unwrap();
        git(work.path(), &["add", "."]);
        git(
            work.path(),
            &["commit", "-q", "-m", &format!("pr-merge-{n}")],
        );
        merge_shas.push(git(work.path(), &["rev-parse", "HEAD"]).trim().to_string());
        git(
            work.path(),
            &[
                "push",
                "-q",
                upstream_repo.to_str().unwrap(),
                &format!("HEAD:refs/pull/{n}/merge"),
            ],
        );
        git(work.path(), &["reset", "-q", "--hard", "HEAD~1"]);
    }
    // Hide the pull refs so the proxy's mirror clone never captures them - only then
    // are the merge commits missing and reachable solely by bare SHA.
    git(
        &upstream_repo,
        &["config", "uploadpack.hideRefs", "refs/pull"],
    );
    git(
        &upstream_repo,
        &["config", "uploadpack.allowAnySHA1InWant", "true"],
    );

    let cache = tempfile::tempdir().unwrap();
    let metrics = Arc::new(Metrics::new());
    let cfg = GitConfig {
        max_wants: 1,
        ..helpers::test_git_config()
    };
    let gitcache = GitCache::new(cfg, metrics, None);
    let upstream_base = format!("file://{}", up.path().display());
    let repo = repo::resolve("repo.git", &upstream_base, cache.path()).unwrap();

    // A single upload-pack body wanting both missing merge commits at once.
    let mut body = Vec::new();
    body.extend_from_slice(&pkt(&format!("want {}\n", merge_shas[0])));
    body.extend_from_slice(&pkt(&format!("want {}\n", merge_shas[1])));
    body.extend_from_slice(b"0000");
    gitcache
        .ensure_fresh(&repo, false, &body, None)
        .await
        .unwrap();

    // Only one of the two wanted SHAs was pinned - the per-request cap held.
    let mirror = cache.path().join("repo.git");
    let pins = git(
        &mirror,
        &["for-each-ref", "--format=%(refname)", "refs/proxy-wants/"],
    );
    assert_eq!(
        pins.lines().count(),
        1,
        "one request must not pin more than max_wants, got: {pins:?}"
    );
}

/// `max_wants = 0` means unlimited: no per-request cap and no pruning, so every
/// wanted merge SHA is fetched and pinned. Guards the `0 = unlimited` branch of
/// both the fetch cap and `prune_wants`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn want_by_sha_pins_are_unlimited_when_max_wants_is_zero() {
    use git_cache_proxy::repo;

    let work = tempfile::tempdir().unwrap();
    git(work.path(), &["init", "-q", "-b", "main", "."]);
    std::fs::write(work.path().join("README.md"), "base\n").unwrap();
    git(work.path(), &["add", "."]);
    git(work.path(), &["commit", "-q", "-m", "base"]);

    let up = tempfile::tempdir().unwrap();
    let upstream_repo = up.path().join("repo.git");
    git(
        work.path(),
        &[
            "clone",
            "-q",
            "--mirror",
            ".",
            upstream_repo.to_str().unwrap(),
        ],
    );

    // Two merge-only commits under unadvertised pull refs.
    let mut merge_shas = Vec::new();
    for n in 1..=2 {
        std::fs::write(work.path().join("pr.txt"), format!("merge {n}\n")).unwrap();
        git(work.path(), &["add", "."]);
        git(
            work.path(),
            &["commit", "-q", "-m", &format!("pr-merge-{n}")],
        );
        merge_shas.push(git(work.path(), &["rev-parse", "HEAD"]).trim().to_string());
        git(
            work.path(),
            &[
                "push",
                "-q",
                upstream_repo.to_str().unwrap(),
                &format!("HEAD:refs/pull/{n}/merge"),
            ],
        );
        git(work.path(), &["reset", "-q", "--hard", "HEAD~1"]);
    }
    git(
        &upstream_repo,
        &["config", "uploadpack.hideRefs", "refs/pull"],
    );
    git(
        &upstream_repo,
        &["config", "uploadpack.allowAnySHA1InWant", "true"],
    );

    let cache = tempfile::tempdir().unwrap();
    let metrics = Arc::new(Metrics::new());
    let cfg = GitConfig {
        max_wants: 0,
        ..helpers::test_git_config()
    };
    let gitcache = GitCache::new(cfg, metrics, None);
    let upstream_base = format!("file://{}", up.path().display());
    let repo = repo::resolve("repo.git", &upstream_base, cache.path()).unwrap();

    // A single upload-pack body wanting both missing merge commits at once.
    let mut body = Vec::new();
    body.extend_from_slice(&pkt(&format!("want {}\n", merge_shas[0])));
    body.extend_from_slice(&pkt(&format!("want {}\n", merge_shas[1])));
    body.extend_from_slice(b"0000");
    gitcache
        .ensure_fresh(&repo, false, &body, None)
        .await
        .unwrap();

    // Both wanted SHAs were pinned - unlimited mode neither caps nor prunes.
    let mirror = cache.path().join("repo.git");
    let pins = git(
        &mirror,
        &["for-each-ref", "--format=%(refname)", "refs/proxy-wants/"],
    );
    assert_eq!(
        pins.lines().count(),
        2,
        "unlimited max_wants must pin every wanted sha, got: {pins:?}"
    );
    for sha in &merge_shas {
        let ty = git(&mirror, &["cat-file", "-t", sha]);
        assert_eq!(ty.trim(), "commit", "merge commit {sha} should be pinned");
    }
}

/// A failure of the local `cat-file` object check must not sink the request: the
/// want-miss detection is best-effort, so `ensure_wanted_oids` swallows the error
/// and leaves upload-pack to reject the want. Uses a git shim that fails only
/// `cat-file`.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn want_by_sha_tolerates_object_check_failure() {
    use git_cache_proxy::repo;
    use std::os::unix::fs::PermissionsExt;

    let work = tempfile::tempdir().unwrap();
    git(work.path(), &["init", "-q", "-b", "main", "."]);
    std::fs::write(work.path().join("README.md"), "base\n").unwrap();
    git(work.path(), &["add", "."]);
    git(work.path(), &["commit", "-q", "-m", "base"]);

    let up = tempfile::tempdir().unwrap();
    let upstream_repo = up.path().join("repo.git");
    git(
        work.path(),
        &[
            "clone",
            "-q",
            "--mirror",
            ".",
            upstream_repo.to_str().unwrap(),
        ],
    );

    // A git shim that passes everything through except `cat-file`, which fails.
    // It drains stdin first: exiting unread races the query write into EPIPE.
    let shim = work.path().join("git-shim");
    helpers::write_test_script(
        &shim,
        "#!/bin/sh\nif [ \"$1\" = cat-file ]; then cat >/dev/null; echo 'fatal: simulated cat-file failure' >&2; exit 1; fi\nexec git \"$@\"\n",
    );
    std::fs::set_permissions(&shim, std::fs::Permissions::from_mode(0o755)).unwrap();

    let cache = tempfile::tempdir().unwrap();
    let metrics = Arc::new(Metrics::new());
    let cfg = GitConfig {
        git_binary: shim.to_str().unwrap().into(),
        ..helpers::test_git_config()
    };
    let gitcache = GitCache::new(cfg, metrics, None);
    let upstream_base = format!("file://{}", up.path().display());
    let repo = repo::resolve("repo.git", &upstream_base, cache.path()).unwrap();

    // Some sha the client wants; the cat-file check that would classify it as
    // missing fails first, so no upstream want-fetch is attempted.
    let mut body = Vec::new();
    body.extend_from_slice(&pkt(&format!("want {}\n", "a".repeat(40))));
    body.extend_from_slice(b"0000");
    // The cat-file failure is swallowed - ensure_fresh still succeeds.
    gitcache
        .ensure_fresh(&repo, false, &body, None)
        .await
        .unwrap();

    let mirror = cache.path().join("repo.git");
    let pins = git(
        &mirror,
        &["for-each-ref", "--format=%(refname)", "refs/proxy-wants/"],
    );
    assert!(
        pins.trim().is_empty(),
        "no pin should exist when the object check fails, got: {pins:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn clones_through_proxy_serves_all_refs_and_rejects_push() {
    // --- Build an upstream bare repo with a branch and a tag, not just HEAD. ---
    let work = tempfile::tempdir().unwrap();
    git(work.path(), &["init", "-q", "-b", "main", "."]);
    std::fs::write(work.path().join("README.md"), "hello\n").unwrap();
    git(work.path(), &["add", "."]);
    git(work.path(), &["commit", "-q", "-m", "init"]);
    git(work.path(), &["branch", "feature"]);
    git(work.path(), &["tag", "v1"]);

    let up = tempfile::tempdir().unwrap();
    let upstream_repo = up.path().join("repo.git");
    // --mirror so the bare upstream carries every ref (branches + tags).
    git(
        work.path(),
        &[
            "clone",
            "-q",
            "--mirror",
            ".",
            upstream_repo.to_str().unwrap(),
        ],
    );

    // --- Bring up the proxy pointed at the file:// upstream. ---
    let cache = tempfile::tempdir().unwrap();
    let metrics = Arc::new(Metrics::new());
    let cfg = helpers::test_git_config();
    // Eviction enabled with an effectively unbounded cap: no mirror is ever
    // evicted, but the on-request index bookkeeping (touch on serve, mark-changed
    // on clone/fetch) runs, which the assertion below checks.
    let idx = CacheIndex::new(cache.path().to_path_buf(), u64::MAX, metrics.clone());
    let state = AppState {
        cache: Arc::new(GitCache::new(cfg, metrics.clone(), Some(idx.clone()))),
        lfs: Arc::new(Lfs::new(
            LfsConfig {
                upstream_base: format!("file://{}", up.path().display()),
                cache_root: cache.path().to_path_buf(),
                upstream_auth_header: None,
            },
            Some(idx.clone()),
        )),
        upstream_base: format!("file://{}", up.path().display()),
        cache_root: cache.path().to_path_buf(),
        auth: Arc::new(Auth::anonymous()),
        upstream_credential: UpstreamCredential::Static,
        max_decoded_body: 512 * 1024 * 1024,
        max_concurrent: 8,
        metrics: metrics.clone(),
    };

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, router(state)).await.unwrap();
    });

    // --- A real git client clones through the proxy. ---
    let dest = tempfile::tempdir().unwrap();
    let checkout = dest.path().join("checkout");
    let out = tokio::process::Command::new("git")
        .arg("clone")
        .arg("-q")
        .arg(format!("http://{addr}/repo.git"))
        .arg(&checkout)
        .env("GIT_TERMINAL_PROMPT", "0")
        .output()
        .await
        .expect("spawn git clone");
    assert!(
        out.status.success(),
        "clone through proxy failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(
        std::fs::read_to_string(checkout.join("README.md")).unwrap(),
        "hello\n"
    );

    // The mirror carried more than HEAD: the tag and the non-default branch are
    // both retrievable through the proxy.
    let tags = git(&checkout, &["tag"]);
    assert!(tags.contains("v1"), "expected tag v1, got: {tags:?}");
    let remotes = git(&checkout, &["branch", "-r"]);
    assert!(
        remotes.contains("feature"),
        "expected origin/feature, got: {remotes:?}"
    );

    // Per-repo upstream metrics were recorded for the on-demand clone.
    let scraped = metrics.gather();
    assert!(
        scraped.contains(r#"op="clone""#) && scraped.contains(r#"repo="repo.git""#),
        "missing per-repo clone metric:\n{scraped}"
    );
    // The client-request counters carry the repo label too: a clone drives both
    // an info/refs advertisement and an upload-pack, each recorded per repo.
    assert!(
        scraped.contains(
            r#"gitcacheproxy_requests_total{kind="info_refs",repo="repo.git",result="ok"}"#
        ),
        "missing per-repo info_refs request metric:\n{scraped}"
    );
    assert!(
        scraped.contains(
            r#"gitcacheproxy_requests_total{kind="upload_pack",repo="repo.git",result="ok"}"#
        ),
        "missing per-repo upload_pack request metric:\n{scraped}"
    );

    // A second clone finds the mirror present and (fetch_ttl = 0) drives an
    // incremental fetch rather than a re-clone - exercising the fetch path and
    // recording a per-repo fetch metric.
    let checkout2 = dest.path().join("checkout2");
    let out = tokio::process::Command::new("git")
        .arg("clone")
        .arg("-q")
        .arg(format!("http://{addr}/repo.git"))
        .arg(&checkout2)
        .env("GIT_TERMINAL_PROMPT", "0")
        .output()
        .await
        .expect("spawn second git clone");
    assert!(
        out.status.success(),
        "second clone failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let scraped = metrics.gather();
    assert!(
        scraped.contains(r#"op="fetch""#) && scraped.contains(r#"repo="repo.git""#),
        "missing per-repo fetch metric after second clone:\n{scraped}"
    );

    // The clone and fetch both flowed through the cache index: it tracks the one
    // mirror the proxy created.
    assert_eq!(
        idx.totals().1,
        1,
        "cache index should track the cloned repo"
    );

    // Latency histograms were recorded per repo for the synchronous ops: the
    // upstream clone + fetch, and the info/refs advertisement serve. (The streamed
    // upload-pack serve is timed on EOF and covered by a unit test in `git.rs`.)
    for series in [
        r#"gitcacheproxy_upstream_duration_seconds_count{op="clone",repo="repo.git"}"#,
        r#"gitcacheproxy_upstream_duration_seconds_count{op="fetch",repo="repo.git"}"#,
        r#"gitcacheproxy_serve_duration_seconds_count{kind="info_refs",repo="repo.git"}"#,
    ] {
        assert!(
            scraped.contains(series),
            "missing latency histogram {series}:\n{scraped}"
        );
    }

    // --- A push attempt is rejected over the wire (403). ---
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    let req = format!(
        "GET /repo.git/info/refs?service=git-receive-pack HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n"
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.unwrap();
    let resp = String::from_utf8_lossy(&buf);
    assert!(
        resp.starts_with("HTTP/1.1 403"),
        "expected 403 for receive-pack, got: {}",
        &resp[..resp.len().min(64)]
    );

    server.abort();
}

/// A real clone through the proxy in `github` mode, probing a mock upstream
/// `info/refs`: every request of the clone validates, the token reaches git as
/// an `http.extraHeader` or a tokened URL, and a wrong token is refused with a
/// 401 before any clone work.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn clone_with_per_request_token_auth() {
    let work = tempfile::tempdir().unwrap();
    git(work.path(), &["init", "-q", "-b", "main", "."]);
    std::fs::write(work.path().join("README.md"), "hello\n").unwrap();
    git(work.path(), &["add", "."]);
    git(work.path(), &["commit", "-q", "-m", "init"]);

    let up = tempfile::tempdir().unwrap();
    git(
        work.path(),
        &[
            "clone",
            "-q",
            "--mirror",
            ".",
            up.path().join("repo.git").to_str().unwrap(),
        ],
    );

    // Serving clones the real `file://` upstream; only the probe goes here.
    let (validator, _hits) = helpers::spawn_validator(helpers::Reply::Password("good-token")).await;
    let auth = Arc::new(
        Auth::build(
            helpers::github_auth_config(&validator, 0),
            Arc::new(Metrics::new()),
        )
        .unwrap(),
    );
    let proxy = start_proxy_with_auth(up.path(), "8m", auth, "git").await;

    let dest = tempfile::tempdir().unwrap();
    let checkout = dest.path().join("checkout");
    let url = proxy.url("repo.git");
    let extra = format!("http.{url}.extraHeader=Authorization: Bearer good-token");
    let out = tokio::process::Command::new("git")
        .arg("-c")
        .arg(&extra)
        .arg("clone")
        .arg("-q")
        .arg(&url)
        .arg(&checkout)
        .env("GIT_TERMINAL_PROMPT", "0")
        .output()
        .await
        .expect("spawn git clone");
    assert!(
        out.status.success(),
        "clone with a valid token failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    // A tokened clone URL (the credential-helper shape): git only sends it as
    // Basic after the 401's Basic challenge.
    let tokened = format!("http://x-access-token:good-token@{}/repo.git", proxy.addr);
    let out = tokio::process::Command::new("git")
        .arg("clone")
        .arg("-q")
        .arg(&tokened)
        .arg(dest.path().join("tokened"))
        .env("GIT_TERMINAL_PROMPT", "0")
        .output()
        .await
        .expect("spawn git clone with a tokened url");
    assert!(
        out.status.success(),
        "clone with a tokened url failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    // A wrong token is refused at auth before any upstream work.
    let bad_extra = format!("http.{url}.extraHeader=Authorization: Bearer wrong-token");
    let out = tokio::process::Command::new("git")
        .arg("-c")
        .arg(&bad_extra)
        .arg("clone")
        .arg("-q")
        .arg(&url)
        .arg(dest.path().join("denied"))
        .env("GIT_TERMINAL_PROMPT", "0")
        .output()
        .await
        .expect("spawn git clone with a bad token");
    assert!(
        !out.status.success(),
        "a wrong token must not clone: the whole point of the mode"
    );

    proxy.server.abort();
}

/// A `--depth 1` clone through the proxy must truncate history to the tip commit
/// and mark the clone shallow. Shallow serving works with no special server
/// config; this locks that in so a future serving-path change can't silently
/// regress it (no other test exercises shallow).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shallow_clone_through_proxy_truncates_history() {
    let work = tempfile::tempdir().unwrap();
    git(work.path(), &["init", "-q", "-b", "main", "."]);
    std::fs::write(work.path().join("README.md"), "one\n").unwrap();
    git(work.path(), &["add", "."]);
    git(work.path(), &["commit", "-q", "-m", "first"]);
    std::fs::write(work.path().join("README.md"), "two\n").unwrap();
    git(work.path(), &["commit", "-q", "-am", "second"]);

    let up = tempfile::tempdir().unwrap();
    let upstream_repo = up.path().join("repo.git");
    git(
        work.path(),
        &[
            "clone",
            "-q",
            "--mirror",
            ".",
            upstream_repo.to_str().unwrap(),
        ],
    );

    let proxy = start_proxy(up.path(), "8m").await;
    let dest = tempfile::tempdir().unwrap();
    let checkout = dest.path().join("checkout");
    let url = proxy.url("repo.git");
    let (ok, log) = git_try(
        dest.path(),
        &[
            "clone",
            "-q",
            "--depth",
            "1",
            url.as_str(),
            checkout.to_str().unwrap(),
        ],
    )
    .await;
    assert!(ok, "shallow clone failed: {log}");

    assert_eq!(
        std::fs::read_to_string(checkout.join("README.md")).unwrap(),
        "two\n"
    );
    // History truncated to the single tip commit, and git marks the repo shallow.
    assert_eq!(git(&checkout, &["rev-list", "--count", "HEAD"]).trim(), "1");
    assert_eq!(
        git(&checkout, &["rev-parse", "--is-shallow-repository"]).trim(),
        "true"
    );

    proxy.server.abort();
}

/// A `--filter=blob:none` clone through the proxy must be a *genuine* partial
/// clone: the server honors the filter (no "filtering not recognized" fallback),
/// an older blob HEAD doesn't need stays absent, and the HEAD checkout back-fills
/// its blob over HTTP (the promisor round-trip). Regression guard for
/// `uploadpack.allowFilter` on the serve path - without it the filter is silently
/// dropped and every blob is streamed. Note git records `partialclonefilter`
/// locally either way, so the *missing-blob count* is the real discriminator.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partial_clone_through_proxy_omits_blobs_and_backfills() {
    // Two commits so an older blob exists that HEAD's checkout does not need.
    let work = tempfile::tempdir().unwrap();
    git(work.path(), &["init", "-q", "-b", "main", "."]);
    std::fs::write(work.path().join("README.md"), "old\n").unwrap();
    git(work.path(), &["add", "."]);
    git(work.path(), &["commit", "-q", "-m", "first"]);
    std::fs::write(work.path().join("README.md"), "new\n").unwrap();
    git(work.path(), &["commit", "-q", "-am", "second"]);

    let up = tempfile::tempdir().unwrap();
    let upstream_repo = up.path().join("repo.git");
    git(
        work.path(),
        &[
            "clone",
            "-q",
            "--mirror",
            ".",
            upstream_repo.to_str().unwrap(),
        ],
    );

    let proxy = start_proxy(up.path(), "8m").await;
    let dest = tempfile::tempdir().unwrap();
    let checkout = dest.path().join("checkout");
    let url = proxy.url("repo.git");
    let (ok, log) = git_try(
        dest.path(),
        &[
            "clone",
            "-q",
            "--filter=blob:none",
            url.as_str(),
            checkout.to_str().unwrap(),
        ],
    )
    .await;
    assert!(ok, "partial clone failed: {log}");
    // The server honored the filter (else git warns and does a silent full clone),
    // and the HEAD checkout back-filled its blob over HTTP without erroring.
    assert!(
        !log.contains("filtering not recognized"),
        "server ignored the filter - is uploadpack.allowFilter enabled? log:\n{log}"
    );
    assert_eq!(
        std::fs::read_to_string(checkout.join("README.md")).unwrap(),
        "new\n"
    );
    // The older commit's blob is never needed by HEAD and stays genuinely absent -
    // the discriminator between a real partial clone and a silently-full one.
    let missing = git(
        &checkout,
        &["rev-list", "--objects", "--all", "--missing=print"],
    );
    let missing_blobs = missing.lines().filter(|l| l.starts_with('?')).count();
    assert!(
        missing_blobs >= 1,
        "expected >=1 omitted blob in a blob:none clone, got none:\n{missing}"
    );

    proxy.server.abort();
}

/// A clone forced onto the legacy protocol **v0** advertisement (modern clients
/// default to v2) must still work through the proxy, serving all refs. The
/// existing gzip test covers v2; this covers the v0/v1 path the README claims.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn clone_over_protocol_v0_through_proxy() {
    let work = tempfile::tempdir().unwrap();
    git(work.path(), &["init", "-q", "-b", "main", "."]);
    std::fs::write(work.path().join("README.md"), "hello\n").unwrap();
    git(work.path(), &["add", "."]);
    git(work.path(), &["commit", "-q", "-m", "init"]);
    git(work.path(), &["tag", "v1"]);

    let up = tempfile::tempdir().unwrap();
    let upstream_repo = up.path().join("repo.git");
    git(
        work.path(),
        &[
            "clone",
            "-q",
            "--mirror",
            ".",
            upstream_repo.to_str().unwrap(),
        ],
    );

    let proxy = start_proxy(up.path(), "8m").await;
    let dest = tempfile::tempdir().unwrap();
    let checkout = dest.path().join("checkout");
    let url = proxy.url("repo.git");
    let (ok, log) = git_try(
        dest.path(),
        &[
            "-c",
            "protocol.version=0",
            "clone",
            "-q",
            url.as_str(),
            checkout.to_str().unwrap(),
        ],
    )
    .await;
    assert!(ok, "v0 clone failed: {log}");
    assert_eq!(
        std::fs::read_to_string(checkout.join("README.md")).unwrap(),
        "hello\n"
    );
    assert!(git(&checkout, &["tag"]).contains("v1"), "expected tag v1");

    proxy.server.abort();
}

/// A blob larger than `core.bigFileThreshold` makes the upstream clone stream it
/// to disk instead of buffering it in memory (the OOM-bounding path). Correctness
/// must survive that path: the proxy serves the large blob back byte-for-byte.
/// Guards the memory-bounding behavior against silent corruption regressions.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn clone_with_low_big_file_threshold_serves_large_blob_intact() {
    let work = tempfile::tempdir().unwrap();
    git(work.path(), &["init", "-q", "-b", "main", "."]);
    let blob: Vec<u8> = (0..256 * 1024).map(|i| (i % 251) as u8).collect();
    std::fs::write(work.path().join("big.bin"), &blob).unwrap();
    git(work.path(), &["add", "."]);
    git(work.path(), &["commit", "-q", "-m", "big"]);

    let up = tempfile::tempdir().unwrap();
    let upstream_repo = up.path().join("repo.git");
    git(
        work.path(),
        &[
            "clone",
            "-q",
            "--mirror",
            ".",
            upstream_repo.to_str().unwrap(),
        ],
    );

    // Threshold well below the 256 KiB blob forces the streaming path.
    let proxy = start_proxy(up.path(), "64k").await;
    let dest = tempfile::tempdir().unwrap();
    let checkout = dest.path().join("checkout");
    let url = proxy.url("repo.git");
    let (ok, log) = git_try(
        dest.path(),
        &["clone", "-q", url.as_str(), checkout.to_str().unwrap()],
    )
    .await;
    assert!(ok, "clone with low bigFileThreshold failed: {log}");
    assert_eq!(
        std::fs::read(checkout.join("big.bin")).unwrap(),
        blob,
        "large blob served through the proxy was corrupted"
    );

    proxy.server.abort();
}

/// A client disconnecting mid-advertisement must reap `git upload-pack --advertise-refs`
/// so its mirror read lease is released promptly.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disconnected_get_reaps_advertisement_git() {
    use std::os::unix::fs::PermissionsExt;

    let up = tempfile::tempdir().unwrap();
    let upstream = up.path().join("repo.git");
    git(up.path(), &["init", "--bare", upstream.to_str().unwrap()]);
    let bin = tempfile::tempdir().unwrap();
    let marker = bin.path().join("advertise.pid");
    let wrapper = bin.path().join("git-wrapper");
    helpers::write_test_script(
        &wrapper,
        format!(
            "#!/bin/sh\ncase \"$*\" in *--advertise-refs*) printf '%s' $$ > '{pid}.tmp'; mv '{pid}.tmp' '{pid}'; exec sleep 12;; esac\nexec git \"$@\"\n",
            pid = marker.display(),
        ),
    );
    std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o755)).unwrap();
    let proxy = start_proxy_with_git(up.path(), "8m", wrapper.to_str().unwrap()).await;
    let mut conn = tokio::net::TcpStream::connect(proxy.addr).await.unwrap();
    conn.write_all(b"GET /repo.git/info/refs?service=git-upload-pack HTTP/1.1\r\nHost: proxy\r\nGit-Protocol: version=2\r\n\r\n").await.unwrap();
    wait_until("advertisement process", || marker.exists()).await;
    let pid = std::fs::read_to_string(&marker).unwrap().parse().unwrap();
    let pid = rustix::process::Pid::from_raw(pid).unwrap();
    assert!(rustix::process::test_kill_process(pid).is_ok());
    conn.set_zero_linger().unwrap();
    drop(conn);
    wait_until("advertisement process reaped", || {
        rustix::process::test_kill_process(pid) == Err(rustix::io::Errno::SRCH)
    })
    .await;
    proxy.server.abort();
}

/// A client that hangs up mid-serve must not leave `upload-pack`'s children
/// running. The fake git stands in for `upload-pack`: it starts a silent
/// grandchild, as `pack-objects` is while it counts objects, and never writes.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn client_disconnect_kills_upload_pack_process_group() {
    check_upload_pack_disconnect(false).await;
    check_upload_pack_disconnect(true).await;
}

#[cfg(unix)]
async fn check_upload_pack_disconnect(reset_connection: bool) {
    use std::os::unix::fs::PermissionsExt;

    let work = tempfile::tempdir().unwrap();
    git(work.path(), &["init", "-q", "-b", "main", "."]);
    git(
        work.path(),
        &["commit", "-q", "--allow-empty", "-m", "init"],
    );
    let up = tempfile::tempdir().unwrap();
    let upstream_repo = up.path().join("repo.git");
    git(
        work.path(),
        &[
            "clone",
            "-q",
            "--mirror",
            ".",
            upstream_repo.to_str().unwrap(),
        ],
    );

    let bin = tempfile::tempdir().unwrap();
    let pid_file = bin.path().join("grandchild.pid");
    let pid_tmp = bin.path().join("grandchild.pid.tmp");
    let fake_git = bin.path().join("fake-git");
    // Write to a sibling temp file and rename so `pid_file.exists()` cannot
    // observe an empty file before `echo` flushes the PID.
    helpers::write_test_script(
        &fake_git,
        format!(
            "#!/bin/sh\n\
             case \"$*\" in\n\
             *--advertise-refs*) ;;\n\
             *upload-pack*) sleep 30 & echo $! > '{}' && mv '{}' '{}'; wait; exit 0 ;;\n\
             esac\n\
             exec git \"$@\"\n",
            pid_tmp.display(),
            pid_tmp.display(),
            pid_file.display()
        ),
    );
    std::fs::set_permissions(&fake_git, std::fs::Permissions::from_mode(0o755)).unwrap();
    let proxy = start_proxy_with_git(up.path(), "8m", fake_git.to_str().unwrap()).await;

    let mut conn = tokio::net::TcpStream::connect(proxy.addr).await.unwrap();
    // The fake child never reads stdin: cancellation also stops a blocked writer.
    let body = vec![b'0'; 1024 * 1024];
    conn.write_all(format!(
        "POST /repo.git/git-upload-pack HTTP/1.1\r\nHost: proxy\r\nContent-Type: application/x-git-upload-pack-request\r\nContent-Length: {}\r\n\r\n", body.len()
    ).as_bytes()).await.unwrap();
    conn.write_all(&body).await.unwrap();
    // Wait for the response head, so the hang-up lands while the pack streams.
    let mut head = [0u8; 12];
    tokio::time::timeout(Duration::from_secs(10), conn.read_exact(&mut head))
        .await
        .expect("response head before timeout")
        .unwrap();
    assert_eq!(&head, b"HTTP/1.1 200");
    wait_until("fake upload-pack writes its pid file", || pid_file.exists()).await;
    let pid = std::fs::read_to_string(&pid_file)
        .unwrap()
        .trim()
        .to_string();
    assert!(process_alive(&pid), "grandchild should run before hang-up");

    let _fin = if reset_connection {
        conn.set_zero_linger().unwrap();
        drop(conn);
        None
    } else {
        // Keep the read half open so unread response headers cannot turn FIN into RST.
        conn.shutdown().await.unwrap();
        Some(conn)
    };

    wait_until("grandchild exits after client disconnect", || {
        !process_alive(&pid)
    })
    .await;
    proxy.server.abort();
}

/// The slot is held until the process exits, not until the handler returns.
/// Real clock: the paused one would auto-advance past timeouts while git runs.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn upload_pack_cap_holds_a_slot_until_the_process_exits() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let fake_git = dir.path().join("fake-git");
    helpers::write_test_script(&fake_git, "#!/bin/sh\ncat >/dev/null\nexec sleep 30\n");
    std::fs::set_permissions(&fake_git, std::fs::Permissions::from_mode(0o755)).unwrap();
    let cache = GitCache::new(
        GitConfig {
            git_binary: fake_git.to_str().unwrap().into(),
            max_upload_packs: 1,
            ..helpers::test_git_config()
        },
        Arc::new(Metrics::new()),
        None,
    );
    let repo = resolve("repo.git", "file:///unused", dir.path()).unwrap();
    let rpc = || cache.upload_pack_rpc(&repo, None, Bytes::from_static(b"0000"));

    let first = rpc().await.unwrap();
    let second = rpc();
    tokio::pin!(second);
    assert!(
        tokio::time::timeout(Duration::from_millis(200), &mut second)
            .await
            .is_err(),
        "second upload-pack must queue behind the first"
    );

    drop(first);
    tokio::time::timeout(Duration::from_secs(10), second)
        .await
        .expect("slot frees once the first upload-pack is killed")
        .unwrap();
}

/// git rejects a bad `pack.*` value, so a served pack also proves git took them.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn upload_pack_runs_with_pack_options() {
    use std::os::unix::fs::PermissionsExt;

    let work = tempfile::tempdir().unwrap();
    git(work.path(), &["init", "-q", "-b", "main", "."]);
    git(
        work.path(),
        &["commit", "-q", "--allow-empty", "-m", "init"],
    );
    let head = git(work.path(), &["rev-parse", "HEAD"]).trim().to_string();
    let up = tempfile::tempdir().unwrap();
    git(
        work.path(),
        &[
            "clone",
            "-q",
            "--mirror",
            ".",
            up.path().join("repo.git").to_str().unwrap(),
        ],
    );

    let dir = tempfile::tempdir().unwrap();
    let argv_log = dir.path().join("argv.log");
    let fake_git = dir.path().join("fake-git");
    helpers::write_test_script(
        &fake_git,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{}'\nexec git \"$@\"\n",
            argv_log.display()
        ),
    );
    std::fs::set_permissions(&fake_git, std::fs::Permissions::from_mode(0o755)).unwrap();
    let cache = GitCache::new(
        GitConfig {
            git_binary: fake_git.to_str().unwrap().into(),
            pack_threads: Some(2),
            pack_window_memory: Some("64m".into()),
            ..helpers::test_git_config()
        },
        Arc::new(Metrics::new()),
        None,
    );
    let repo = resolve(
        "repo.git",
        &format!("file://{}", up.path().display()),
        &dir.path().join("cache"),
    )
    .unwrap();
    cache.ensure_fresh(&repo, true, b"", None).await.unwrap();

    let mut request = pkt(&format!("want {head}\n"));
    request.extend_from_slice(b"0000");
    request.extend(pkt("done\n"));
    let stream = cache
        .upload_pack_rpc(&repo, None, Bytes::from(request))
        .await
        .unwrap();
    let pack = axum::body::to_bytes(Body::from_stream(stream), usize::MAX)
        .await
        .unwrap();
    assert!(
        pack.windows(4).any(|w| w == b"PACK"),
        "no pack in response: {pack:?}"
    );

    let argv = std::fs::read_to_string(&argv_log).unwrap();
    let rpc = argv
        .lines()
        .find(|l| l.contains("upload-pack --stateless-rpc /"))
        .unwrap_or_else(|| panic!("no upload-pack rpc in {argv}"));
    assert!(rpc.contains("-c pack.threads=2"), "{rpc}");
    assert!(rpc.contains("-c pack.windowMemory=64m"), "{rpc}");
}

/// Real Git protocol v2 over HTTP: warm `GET /info/refs` serves capabilities
/// locally, `POST ls-refs` proxies live metadata to upstream without fetching
/// objects, `POST fetch` pulls only missing OIDs (ignoring unrelated branches
/// and PR refs), and concurrent reads outrun a held background refresh lock.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_live_ls_refs_and_on_demand_fetch_avoid_full_ref_refresh() {
    use std::os::unix::fs::PermissionsExt;
    use std::sync::atomic::Ordering;

    // --- Build a bare upstream repo served over HTTP via `git http-backend`. ---
    let work = tempfile::tempdir().unwrap();
    git(work.path(), &["init", "-q", "-b", "main", "."]);
    std::fs::write(work.path().join("README.md"), "v1\n").unwrap();
    git(work.path(), &["add", "."]);
    git(work.path(), &["commit", "-q", "-m", "init"]);

    let up = tempfile::tempdir().unwrap();
    let upstream_repo = up.path().join("repo.git");
    git(
        work.path(),
        &[
            "clone",
            "-q",
            "--mirror",
            ".",
            upstream_repo.to_str().unwrap(),
        ],
    );
    // Allow upload-pack over HTTP without authentication.
    git(&upstream_repo, &["config", "http.uploadpack", "true"]);
    let http_up = spawn_git_http_upstream(up.path().to_path_buf()).await;

    // Gate only full-ref refresh fetches (`+refs/*:refs/*`) so we can hold the
    // real per-repo `fetch_lock` while v2 readers complete.
    let gate_dir = tempfile::tempdir().unwrap();
    let gate = gate_dir.path().join("gate");
    std::fs::create_dir_all(&gate).unwrap();
    let wrapper = gate_dir.path().join("git-wrapper");
    helpers::write_test_script(
        &wrapper,
        format!(
            "#!/bin/sh\ncase \"$*\" in\n  *'+refs/*:refs/*'*)\n    printf x > '{started}'\n    i=0; while test ! -e '{release}'; do i=$((i+1)); test $i -lt 200 || exit 1; sleep 0.05; done\n    ;;\nesac\nexec git \"$@\"\n",
            started = gate.join("started").display(),
            release = gate.join("release").display(),
        ),
    );
    std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o755)).unwrap();

    let cache_root = tempfile::tempdir().unwrap();
    let metrics = Arc::new(Metrics::new());
    let cfg = GitConfig {
        git_binary: wrapper.to_str().unwrap().into(),
        // Zero TTL so any legacy refresh triggers immediately while v2 stays live.
        fetch_ttl: Duration::ZERO,
        refresh: Some(RefreshConfig {
            interval: Duration::from_millis(20),
            active_window: Duration::from_secs(86400),
            concurrency: 1,
        }),
        ..helpers::test_git_config()
    };
    let cache = Arc::new(GitCache::new(cfg, metrics.clone(), None));
    let state = AppState {
        cache: cache.clone(),
        lfs: Arc::new(Lfs::new(
            LfsConfig {
                upstream_base: http_up.base.clone(),
                cache_root: cache_root.path().to_path_buf(),
                upstream_auth_header: None,
            },
            None,
        )),
        upstream_base: http_up.base.clone(),
        cache_root: cache_root.path().to_path_buf(),
        auth: Arc::new(Auth::anonymous()),
        upstream_credential: UpstreamCredential::Static,
        max_decoded_body: 512 * 1024 * 1024,
        max_concurrent: 8,
        metrics: metrics.clone(),
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, router(state)).await.unwrap();
    });

    // 1. Cold clone populates the mirror.
    let dest = tempfile::tempdir().unwrap();
    let checkout = dest.path().join("checkout");
    let url = format!("http://{addr}/repo.git");
    let (ok, log) = git_try(
        dest.path(),
        &[
            "-c",
            "protocol.version=2",
            "clone",
            "-q",
            url.as_str(),
            checkout.to_str().unwrap(),
        ],
    )
    .await;
    assert!(ok, "cold clone failed: {log}");
    assert!(metrics.gather().contains(r#"op="clone""#));

    // 2. Push new commits to `main`, an unrelated branch `other`, and a PR ref.
    std::fs::write(work.path().join("README.md"), "v2-main\n").unwrap();
    git(work.path(), &["commit", "-q", "-am", "main v2"]);
    let main_v2 = git(work.path(), &["rev-parse", "HEAD"]).trim().to_owned();
    git(
        work.path(),
        &["push", "-q", upstream_repo.to_str().unwrap(), "main"],
    );

    git(work.path(), &["checkout", "-q", "-b", "other"]);
    std::fs::write(work.path().join("other.txt"), "unrelated branch\n").unwrap();
    git(work.path(), &["add", "other.txt"]);
    git(work.path(), &["commit", "-q", "-m", "other commit"]);
    let other_sha = git(work.path(), &["rev-parse", "HEAD"]).trim().to_owned();
    git(
        work.path(),
        &["push", "-q", upstream_repo.to_str().unwrap(), "other"],
    );

    git(work.path(), &["checkout", "-q", "--orphan", "pr-branch"]);
    std::fs::write(work.path().join("pr.txt"), "pr payload\n").unwrap();
    git(work.path(), &["add", "pr.txt"]);
    git(work.path(), &["commit", "-q", "-m", "pr commit"]);
    let pr_sha = git(work.path(), &["rev-parse", "HEAD"]).trim().to_owned();
    git(
        work.path(),
        &[
            "push",
            "-q",
            upstream_repo.to_str().unwrap(),
            "HEAD:refs/pull/1/head",
        ],
    );

    // 3. v2 fetch of `main` gets live `main_v2` via targeted fetch without any
    // full-ref `+refs/*:refs/*` fetch and without pulling `other_sha` or `pr_sha`.
    let (ok, log) = git_try(
        &checkout,
        &[
            "-c",
            "protocol.version=2",
            "fetch",
            "--no-tags",
            "-q",
            url.as_str(),
            "main",
        ],
    )
    .await;
    assert!(ok, "v2 main fetch failed: {log}");
    assert_eq!(git(&checkout, &["rev-parse", "FETCH_HEAD"]).trim(), main_v2);
    let scraped = metrics.gather();
    assert!(
        !scraped.contains(r#"op="fetch""#),
        "v2 branch fetch must not trigger a full-ref fetch:\n{scraped}"
    );
    assert_eq!(want_fetch_ok_count(&scraped), 1);

    let mirror_dir = cache_root.path().join("repo.git");
    assert!(
        !Command::new("git")
            .current_dir(&mirror_dir)
            .args(["cat-file", "-e", &other_sha])
            .status()
            .unwrap()
            .success(),
        "unrelated branch commit must not have been downloaded"
    );
    assert!(
        !Command::new("git")
            .current_dir(&mirror_dir)
            .args(["cat-file", "-e", &pr_sha])
            .status()
            .unwrap()
            .success(),
        "unrelated PR ref commit must not have been downloaded"
    );

    // 4. v2 `ls-remote` returns live `other_sha` directly from upstream with
    // zero object downloads.
    let ls_out = git(
        dest.path(),
        &[
            "-c",
            "protocol.version=2",
            "ls-remote",
            url.as_str(),
            "refs/heads/other",
        ],
    );
    assert!(ls_out.contains(&other_sha), "{ls_out}");
    assert_eq!(want_fetch_ok_count(&metrics.gather()), 1);

    // 5. While a background refresh holds `fetch_lock`, prefix-limited and
    // unfiltered v2 `ls-remote`, plus branch and exact-SHA v2 `fetch` of
    // already-local `main_v2`, all complete without waiting for it.
    let refresh = cache.start_refresh().unwrap();
    wait_until("refresh gate", || gate.join("started").exists()).await;

    let ls_during_refresh = tokio::time::timeout(
        Duration::from_secs(5),
        tokio::process::Command::new("git")
            .args([
                "-c",
                "protocol.version=2",
                "ls-remote",
                url.as_str(),
                "main",
            ])
            .env("GIT_TERMINAL_PROMPT", "0")
            .kill_on_drop(true)
            .output(),
    )
    .await
    .expect("v2 ls-remote must not block on held fetch_lock")
    .unwrap();
    assert!(ls_during_refresh.status.success());
    assert!(String::from_utf8_lossy(&ls_during_refresh.stdout).contains(&main_v2));

    let unfiltered_ls = tokio::time::timeout(
        Duration::from_secs(5),
        tokio::process::Command::new("git")
            .args(["-c", "protocol.version=2", "ls-remote", url.as_str()])
            .env("GIT_TERMINAL_PROMPT", "0")
            .kill_on_drop(true)
            .output(),
    )
    .await
    .expect("unfiltered v2 ls-remote must not block on held fetch_lock")
    .unwrap();
    assert!(unfiltered_ls.status.success());
    let unfiltered_out = String::from_utf8_lossy(&unfiltered_ls.stdout);
    assert!(unfiltered_out.contains(&main_v2), "{unfiltered_out}");
    assert!(unfiltered_out.contains(&other_sha), "{unfiltered_out}");
    assert!(unfiltered_out.contains(&pr_sha), "{unfiltered_out}");

    let client2 = dest.path().join("client2");
    git(dest.path(), &["init", "-q", client2.to_str().unwrap()]);
    let fetch_during_refresh = tokio::time::timeout(
        Duration::from_secs(5),
        tokio::process::Command::new("git")
            .current_dir(&client2)
            .args([
                "-c",
                "protocol.version=2",
                "fetch",
                "--no-tags",
                url.as_str(),
                "main",
            ])
            .env("GIT_TERMINAL_PROMPT", "0")
            .kill_on_drop(true)
            .output(),
    )
    .await
    .expect("v2 cached fetch must not block on held fetch_lock")
    .unwrap();
    assert!(
        fetch_during_refresh.status.success(),
        "{}",
        String::from_utf8_lossy(&fetch_during_refresh.stderr)
    );
    assert_eq!(git(&client2, &["rev-parse", "FETCH_HEAD"]).trim(), main_v2);

    let client3 = dest.path().join("client3");
    git(dest.path(), &["init", "-q", client3.to_str().unwrap()]);
    let sha_fetch_during_refresh = tokio::time::timeout(
        Duration::from_secs(5),
        tokio::process::Command::new("git")
            .current_dir(&client3)
            .args([
                "-c",
                "protocol.version=2",
                "fetch",
                "--no-tags",
                url.as_str(),
                &main_v2,
            ])
            .env("GIT_TERMINAL_PROMPT", "0")
            .kill_on_drop(true)
            .output(),
    )
    .await
    .expect("v2 exact-SHA cached fetch must not block on held fetch_lock")
    .unwrap();
    assert!(
        sha_fetch_during_refresh.status.success(),
        "{}",
        String::from_utf8_lossy(&sha_fetch_during_refresh.stderr)
    );
    assert_eq!(git(&client3, &["rev-parse", "FETCH_HEAD"]).trim(), main_v2);

    tokio::fs::write(gate.join("release"), b"done")
        .await
        .unwrap();
    cache.shutdown();
    refresh.await.unwrap();
    assert!(http_up.ls_refs_hits.load(Ordering::SeqCst) >= 3);
    server.abort();
    http_up.server.abort();
}

/// Static-mode `ls-refs` TTL cache coalesces repeat v2 `ls-remote` queries
/// within `fetch_ttl` into one upstream metadata POST.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_ls_refs_ttl_cache_coalesces_repeated_static_queries() {
    use std::sync::atomic::Ordering;

    let work = tempfile::tempdir().unwrap();
    git(work.path(), &["init", "-q", "-b", "main", "."]);
    git(
        work.path(),
        &["commit", "-q", "--allow-empty", "-m", "init"],
    );
    let head = git(work.path(), &["rev-parse", "HEAD"]).trim().to_owned();

    let up = tempfile::tempdir().unwrap();
    let upstream_repo = up.path().join("repo.git");
    git(
        work.path(),
        &[
            "clone",
            "-q",
            "--mirror",
            ".",
            upstream_repo.to_str().unwrap(),
        ],
    );
    git(&upstream_repo, &["config", "http.uploadpack", "true"]);
    let http_up = spawn_git_http_upstream(up.path().to_path_buf()).await;

    let cache_root = tempfile::tempdir().unwrap();
    let metrics = Arc::new(Metrics::new());
    let cfg = GitConfig {
        fetch_ttl: Duration::from_secs(60),
        ..helpers::test_git_config()
    };
    let metrics_ref = metrics.clone();
    let state = AppState {
        cache: Arc::new(GitCache::new(cfg, metrics.clone(), None)),
        lfs: Arc::new(Lfs::new(
            LfsConfig {
                upstream_base: http_up.base.clone(),
                cache_root: cache_root.path().to_path_buf(),
                upstream_auth_header: None,
            },
            None,
        )),
        upstream_base: http_up.base.clone(),
        cache_root: cache_root.path().to_path_buf(),
        auth: Arc::new(Auth::anonymous()),
        upstream_credential: UpstreamCredential::Static,
        max_decoded_body: 512 * 1024 * 1024,
        max_concurrent: 8,
        metrics,
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, router(state)).await.unwrap();
    });

    let url = format!("http://{addr}/repo.git");
    // Three identical v2 `ls-remote` calls on a COLD repo within the 60s TTL:
    // none of them trigger `clone --mirror`, and only 1 upstream `ls-refs` runs.
    for _ in 0..3 {
        let out = git(
            work.path(),
            &[
                "-c",
                "protocol.version=2",
                "ls-remote",
                url.as_str(),
                "main",
            ],
        );
        assert!(out.contains(&head), "{out}");
    }
    assert!(
        !cache_root.path().join("repo.git").exists(),
        "cold v2 ls-remote must not clone the mirror"
    );
    assert_eq!(
        http_up.ls_refs_hits.load(Ordering::SeqCst),
        1,
        "repeat v2 ls-refs within fetch_ttl must hit the cache"
    );

    // A subsequent `git clone` triggers the deferred `clone --mirror` on
    // `POST command=fetch` and records `outcome="cloned"`.
    let dest = tempfile::tempdir().unwrap();
    let checkout = dest.path().join("checkout");
    let (ok, log) = git_try(
        dest.path(),
        &[
            "-c",
            "protocol.version=2",
            "clone",
            "-q",
            url.as_str(),
            checkout.to_str().unwrap(),
        ],
    )
    .await;
    assert!(ok, "deferred cold clone failed: {log}");
    assert!(cache_root.path().join("repo.git").join("HEAD").exists());
    assert_eq!(git(&checkout, &["rev-parse", "HEAD"]).trim(), head);
    assert!(
        metrics_ref
            .gather()
            .contains(r#"gitcacheproxy_cache_outcome_total{outcome="cloned"} 1"#),
        "{}",
        metrics_ref.gather()
    );

    server.abort();
    http_up.server.abort();
}

/// HTTP-router check: legacy v0/v1 `POST /git-upload-pack` and an empty-body v2
/// `POST /git-upload-pack` must still wait on a held `fetch_lock` rather than
/// taking the v2 capability or cached-want fast path.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn legacy_and_empty_v2_posts_wait_for_a_held_fetch_lock() {
    use std::os::unix::fs::PermissionsExt;

    let work = tempfile::tempdir().unwrap();
    git(work.path(), &["init", "-q", "-b", "main", "."]);
    std::fs::write(work.path().join("README.md"), "hello\n").unwrap();
    git(work.path(), &["add", "."]);
    git(work.path(), &["commit", "-q", "-m", "init"]);
    let sha = git(work.path(), &["rev-parse", "HEAD"]);

    let up = tempfile::tempdir().unwrap();
    let upstream_repo = up.path().join("repo.git");
    git(
        work.path(),
        &[
            "clone",
            "-q",
            "--mirror",
            ".",
            upstream_repo.to_str().unwrap(),
        ],
    );

    let root = tempfile::tempdir().unwrap();
    let gate = root.path().join("gate");
    std::fs::create_dir_all(&gate).unwrap();
    let wrapper = root.path().join("git-wrapper");
    helpers::write_test_script(
        &wrapper,
        format!(
            "#!/bin/sh\ncase \"$*\" in\n  *'+refs/*:refs/*'*)\n    printf x > '{started}'\n    i=0; while test ! -e '{release}'; do i=$((i+1)); test $i -lt 200 || exit 1; sleep 0.05; done\n    ;;\nesac\nexec git \"$@\"\n",
            started = gate.join("started").display(),
            release = gate.join("release").display(),
        ),
    );
    std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o755)).unwrap();

    let cache_root = tempfile::tempdir().unwrap();
    let metrics = Arc::new(Metrics::new());
    let upstream_base = format!("file://{}", up.path().display());
    let cfg = GitConfig {
        git_binary: wrapper.to_str().unwrap().into(),
        fetch_ttl: Duration::ZERO,
        refresh: Some(RefreshConfig {
            interval: Duration::from_millis(20),
            active_window: Duration::from_secs(86400),
            concurrency: 1,
        }),
        ..helpers::test_git_config()
    };
    let cache = Arc::new(GitCache::new(cfg, metrics.clone(), None));
    let state = AppState {
        cache: cache.clone(),
        lfs: Arc::new(Lfs::new(
            LfsConfig {
                upstream_base: upstream_base.clone(),
                cache_root: cache_root.path().to_path_buf(),
                upstream_auth_header: None,
            },
            None,
        )),
        upstream_base: upstream_base.clone(),
        cache_root: cache_root.path().to_path_buf(),
        auth: Arc::new(Auth::anonymous()),
        upstream_credential: UpstreamCredential::Static,
        max_decoded_body: 512 * 1024 * 1024,
        max_concurrent: 8,
        metrics,
    };

    let repo = resolve("repo.git", &upstream_base, cache_root.path()).unwrap();
    cache.ensure_fresh(&repo, true, b"", None).await.unwrap();

    let refresh = cache.start_refresh().unwrap();
    wait_until("refresh gate", || gate.join("started").exists()).await;

    let mut pending = Vec::new();
    let mut want = pkt(&format!("want {}\n", sha.trim()));
    want.extend_from_slice(b"0000");
    want.extend(pkt("done\n"));
    for (version, body) in [
        ("version=2", Vec::new()),
        ("version=0", want.clone()),
        ("version=1", want),
    ] {
        let app = router(state.clone());
        let mut response = tokio::spawn(async move {
            let resp = app
                .oneshot(
                    Request::post("/repo.git/git-upload-pack")
                        .header("git-protocol", version)
                        .header("content-type", "application/x-git-upload-pack-request")
                        .body(Body::from(body))
                        .unwrap(),
                )
                .await
                .unwrap();
            (resp.status(), std::time::Instant::now())
        });
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut response)
                .await
                .is_err(),
            "{version} incorrectly bypassed fetch_lock"
        );
        pending.push(response);
    }

    let before_release = std::time::Instant::now();
    tokio::fs::write(gate.join("release"), b"done")
        .await
        .unwrap();

    for response in pending {
        let (status, completed_at) = tokio::time::timeout(Duration::from_secs(5), response)
            .await
            .unwrap()
            .unwrap();
        assert!(completed_at >= before_release);
        assert!(status.is_success() || status.is_server_error(), "{status}");
    }
    cache.shutdown();
    refresh.await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn mirror_exclude_refs_skips_pr_refs_in_mirror_while_v2_serves_them_on_demand() {
    let up = tempfile::tempdir().unwrap();
    let work = tempfile::tempdir().unwrap();
    let upstream_repo = up.path().join("repo.git");
    git(work.path(), &["init", "-q", "-b", "main"]);
    std::fs::write(work.path().join("f"), "base\n").unwrap();
    git(work.path(), &["add", "f"]);
    git(work.path(), &["commit", "-q", "-m", "base"]);
    git(work.path(), &["checkout", "-q", "-b", "pr-42"]);
    std::fs::write(work.path().join("f"), "pr-42\n").unwrap();
    git(work.path(), &["commit", "-q", "-am", "pr-42"]);
    let pr_sha = git(work.path(), &["rev-parse", "HEAD"]).trim().to_string();
    git(work.path(), &["update-ref", "refs/pull/42/head", &pr_sha]);
    git(work.path(), &["checkout", "-q", "main"]);
    git(work.path(), &["branch", "-D", "pr-42"]);
    git(
        work.path(),
        &[
            "clone",
            "-q",
            "--mirror",
            ".",
            upstream_repo.to_str().unwrap(),
        ],
    );
    git(&upstream_repo, &["config", "http.uploadpack", "true"]);
    git(
        &upstream_repo,
        &["config", "uploadpack.allowAnySHA1InWant", "true"],
    );

    let http_up = spawn_git_http_upstream(up.path().to_path_buf()).await;
    let cache_root = tempfile::tempdir().unwrap();
    let metrics = Arc::new(Metrics::new());
    let cfg = GitConfig {
        fetch_ttl: Duration::from_secs(60),
        mirror_exclude_refs: vec!["refs/pull/*".into()],
        ..helpers::test_git_config()
    };
    let state = AppState {
        cache: Arc::new(GitCache::new(cfg, metrics.clone(), None)),
        lfs: Arc::new(Lfs::new(
            LfsConfig {
                upstream_base: http_up.base.clone(),
                cache_root: cache_root.path().to_path_buf(),
                upstream_auth_header: None,
            },
            None,
        )),
        upstream_base: http_up.base.clone(),
        cache_root: cache_root.path().to_path_buf(),
        auth: Arc::new(Auth::anonymous()),
        upstream_credential: UpstreamCredential::Static,
        max_decoded_body: 512 * 1024 * 1024,
        max_concurrent: 8,
        metrics: metrics.clone(),
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, router(state)).await.unwrap();
    });
    let proxy_url = format!("http://{addr}/repo.git");

    // Clone through the proxy: the local mirror excludes `refs/pull/*`.
    let client = tempfile::tempdir().unwrap();
    let (ok, log) = git_try(
        client.path(),
        &["-c", "protocol.version=2", "clone", &proxy_url, "dst"],
    )
    .await;
    assert!(ok, "clone failed: {log}");
    let mirror = cache_root.path().join("repo.git");
    let mirror_refs = git(&mirror, &["for-each-ref", "--format=%(refname)"]);
    assert!(mirror_refs.contains("refs/heads/main"), "{mirror_refs}");
    assert!(!mirror_refs.contains("refs/pull/"), "{mirror_refs}");

    // Protocol v2 `ls-remote` still sees `refs/pull/42/head` live from upstream,
    // and fetching it pulls the excluded commit on demand via want-by-SHA.
    let (ok, listed) = git_try(
        client.path(),
        &["-c", "protocol.version=2", "ls-remote", &proxy_url],
    )
    .await;
    assert!(ok, "ls-remote failed: {listed}");
    assert!(listed.contains("refs/pull/42/head"), "{listed}");

    let dst = client.path().join("dst");
    let (ok, log) = git_try(
        &dst,
        &[
            "-c",
            "protocol.version=2",
            "fetch",
            "origin",
            "refs/pull/42/head",
        ],
    )
    .await;
    assert!(ok, "on-demand PR fetch failed: {log}");
    assert_eq!(git(&dst, &["rev-parse", "FETCH_HEAD"]).trim(), pr_sha);
    assert_eq!(want_fetch_ok_count(&metrics.gather()), 1);

    server.abort();
    http_up.server.abort();
}

// --- Test helpers ---------------------------------------------------------

/// Run a git command in `cwd` with a hermetic identity/config, asserting success.
fn git(cwd: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .current_dir(cwd)
        .args(args)
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_AUTHOR_NAME", "test")
        .env("GIT_AUTHOR_EMAIL", "test@example.invalid")
        .env("GIT_COMMITTER_NAME", "test")
        .env("GIT_COMMITTER_EMAIL", "test@example.invalid")
        .output()
        .expect("spawn git");
    assert!(
        out.status.success(),
        "git {args:?} failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).into_owned()
}

/// Run `git` in `cwd` returning `(success, combined stdout+stderr)` without
/// asserting - for cases that need to inspect output (e.g. a filter-ignored
/// warning) or drive a clone whose failure the test reports itself.
async fn git_try(cwd: &Path, args: &[&str]) -> (bool, String) {
    let out = tokio::process::Command::new("git")
        .current_dir(cwd)
        .args(args)
        .env("GIT_TERMINAL_PROMPT", "0")
        .output()
        .await
        .expect("spawn git");
    let mut log = String::from_utf8_lossy(&out.stdout).into_owned();
    log.push_str(&String::from_utf8_lossy(&out.stderr));
    (out.status.success(), log)
}

/// Frame a string as a single pkt-line, the way git builds a protocol-v2 request.
fn pkt(s: &str) -> Vec<u8> {
    let mut v = format!("{:04x}", s.len() + 4).into_bytes();
    v.extend_from_slice(s.as_bytes());
    v
}

/// A live proxy over a `file://` upstream, used by the protocol-coverage tests.
/// Holds the cache tempdir and server task so they outlive the test body.
struct Proxy {
    addr: std::net::SocketAddr,
    server: tokio::task::JoinHandle<()>,
    _cache: tempfile::TempDir,
}

impl Proxy {
    fn url(&self, repo: &str) -> String {
        format!("http://{}/{repo}", self.addr)
    }
}

/// Bring up the proxy pointed at `up` (the dir holding the bare upstream repo,
/// served over `file://`) with the given `core.bigFileThreshold`. Factors out the
/// inline proxy setup shared by the protocol-coverage tests.
async fn start_proxy(up: &Path, big_file_threshold: &str) -> Proxy {
    start_proxy_with_auth(up, big_file_threshold, Auth::anonymous().into(), "git").await
}

async fn start_proxy_with_git(up: &Path, big_file_threshold: &str, git_binary: &str) -> Proxy {
    start_proxy_with_auth(up, big_file_threshold, Auth::anonymous().into(), git_binary).await
}

async fn start_proxy_with_auth(
    up: &Path,
    big_file_threshold: &str,
    auth: Arc<Auth>,
    git_binary: &str,
) -> Proxy {
    let cache = tempfile::tempdir().unwrap();
    let metrics = Arc::new(Metrics::new());
    let cfg = GitConfig {
        git_binary: git_binary.into(),
        big_file_threshold: big_file_threshold.into(),
        ..helpers::test_git_config()
    };
    let state = AppState {
        cache: Arc::new(GitCache::new(cfg, metrics.clone(), None)),
        lfs: Arc::new(Lfs::new(
            LfsConfig {
                upstream_base: format!("file://{}", up.display()),
                cache_root: cache.path().to_path_buf(),
                upstream_auth_header: None,
            },
            None,
        )),
        upstream_base: format!("file://{}", up.display()),
        cache_root: cache.path().to_path_buf(),
        auth,
        upstream_credential: UpstreamCredential::Static,
        max_decoded_body: 512 * 1024 * 1024,
        max_concurrent: 8,
        metrics,
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, router(state)).await.unwrap();
    });
    Proxy {
        addr,
        server,
        _cache: cache,
    }
}

/// `kill -0`: whether `pid` names a live (or not yet reaped) process.
#[cfg(unix)]
fn process_alive(pid: &str) -> bool {
    Command::new("kill")
        .args(["-0", pid])
        .stderr(std::process::Stdio::null())
        .status()
        .expect("spawn kill")
        .success()
}

/// Poll `cond` against real processes, which a paused tokio clock cannot drive.
async fn wait_until(what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !cond() {
        assert!(std::time::Instant::now() < deadline, "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The value of the `want_fetch` success counter in a metrics scrape, or 0.
fn want_fetch_ok_count(scraped: &str) -> u64 {
    scraped
        .lines()
        .find_map(|l| {
            l.strip_prefix(
                r#"gitcacheproxy_upstream_ops_total{op="want_fetch",repo="repo.git",result="ok"} "#,
            )
        })
        .and_then(|n| n.trim().parse().ok())
        .unwrap_or(0)
}

#[cfg(unix)]
struct HttpGitUpstream {
    base: String,
    ls_refs_hits: Arc<std::sync::atomic::AtomicUsize>,
    server: tokio::task::JoinHandle<()>,
}

/// Real `git http-backend` over HTTP for testing v2 `ls-refs` proxying and
/// on-demand object fetch end-to-end.
#[cfg(unix)]
async fn spawn_git_http_upstream(root: std::path::PathBuf) -> HttpGitUpstream {
    use std::process::Stdio;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::Router;
    use axum::extract::State;
    use axum::http::Response;
    use axum::routing::any;

    let ls_refs_hits = Arc::new(AtomicUsize::new(0));
    let state = (root, ls_refs_hits.clone());
    let app = Router::new()
        .fallback(any(
            |State((root, hits)): State<(std::path::PathBuf, Arc<AtomicUsize>)>,
             req: Request<Body>| async move {
                let (parts, body) = req.into_parts();
                let body = axum::body::to_bytes(body, 64 * 1024 * 1024)
                    .await
                    .unwrap_or_default();
                if parts.uri.path().ends_with("/git-upload-pack")
                    && body
                        .windows(b"command=ls-refs".len())
                        .any(|w| w == b"command=ls-refs")
                {
                    hits.fetch_add(1, Ordering::SeqCst);
                }
                let header = |name: &str| {
                    parts
                        .headers
                        .get(name)
                        .and_then(|v| v.to_str().ok())
                        .map(String::from)
                };
                let mut cmd = tokio::process::Command::new("git");
                cmd.arg("http-backend")
                    .env("GIT_PROJECT_ROOT", &root)
                    .env("GIT_HTTP_EXPORT_ALL", "1")
                    .env("REQUEST_METHOD", parts.method.as_str())
                    .env("PATH_INFO", parts.uri.path())
                    .env("QUERY_STRING", parts.uri.query().unwrap_or(""))
                    .env("CONTENT_LENGTH", body.len().to_string())
                    .stdin(Stdio::piped())
                    .stdout(Stdio::piped())
                    .stderr(Stdio::null());
                if let Some(ct) = header("content-type") {
                    cmd.env("CONTENT_TYPE", ct);
                }
                if let Some(gp) = header("git-protocol") {
                    cmd.env("GIT_PROTOCOL", gp);
                }
                let mut child = cmd.spawn().expect("spawn git http-backend");
                child
                    .stdin
                    .take()
                    .unwrap()
                    .write_all(&body)
                    .await
                    .expect("write http-backend stdin");
                let out = child
                    .wait_with_output()
                    .await
                    .expect("git http-backend output");
                let sep = out
                    .stdout
                    .windows(4)
                    .position(|w| w == b"\r\n\r\n")
                    .expect("CGI header separator");
                let head = std::str::from_utf8(&out.stdout[..sep]).expect("utf-8 CGI headers");
                let body = out.stdout[sep + 4..].to_vec();
                let mut status = StatusCode::OK;
                let mut builder = Response::builder();
                for line in head.split("\r\n") {
                    let Some((k, v)) = line.split_once(':') else {
                        continue;
                    };
                    let v = v.trim();
                    if k.eq_ignore_ascii_case("status") {
                        let code: u16 = v
                            .split_whitespace()
                            .next()
                            .and_then(|n| n.parse().ok())
                            .unwrap_or(200);
                        status = StatusCode::from_u16(code).unwrap_or(StatusCode::OK);
                    } else {
                        builder = builder.header(k, v);
                    }
                }
                builder.status(status).body(Body::from(body)).unwrap()
            },
        ))
        .with_state(state);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    HttpGitUpstream {
        base: format!("http://{addr}"),
        ls_refs_hits,
        server,
    }
}
