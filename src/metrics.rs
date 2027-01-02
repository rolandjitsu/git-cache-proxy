// SPDX-License-Identifier: Apache-2.0
//! Prometheus metrics.
//!
//! Cardinality note: both `requests_total` and `upstream_ops_total` carry a
//! `repo` label so operators can see per-repo traffic and totals
//! (`sum without (repo) (...)`). To keep the label set bounded, the real repo
//! name is emitted only for operations that *succeeded* (a served request, a
//! completed clone/fetch); every failure - failed auth, malformed path,
//! upstream error, a resolved-but-nonexistent repo - uses a `-` sentinel. The
//! set of successfully served repos is bounded (the repos the fleet actually
//! clones), so a flood of distinct but doomed repo paths cannot inflate the
//! series count.

use prometheus::{
    Encoder, HistogramOpts, HistogramVec, IntCounter, IntCounterVec, IntGauge, Opts, Registry,
    TextEncoder,
};

use crate::git::CacheOutcome;

/// Histogram buckets, in seconds, for git operation latency: from a fast cached
/// advertisement (tens of ms) to a large clone over a slow WAN (minutes).
const DURATION_BUCKETS: &[f64] = &[
    0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0,
];

/// The `kind` label on `requests_total`: which client endpoint served the request.
#[derive(Debug, Clone, Copy)]
pub enum RequestKind {
    InfoRefs,
    UploadPack,
    Auth,
    ReceivePack,
    LfsBatch,
    LfsObject,
}

/// The `result` label on `requests_total` / `upstream_ops_total`.
#[derive(Debug, Clone, Copy)]
pub enum Status {
    Ok,
    Error,
    UpstreamError,
    Unauthorized,
    Rejected,
    /// An LFS batch request served from cache after a transient upstream failure.
    CachedOnError,
}

/// The `op` label on `upstream_ops_total` / `upstream_duration_seconds`.
#[derive(Debug, Clone, Copy)]
pub enum UpstreamOp {
    Clone,
    Fetch,
    /// On-demand fetch of a bare SHA the mirror lacks (e.g. a PR merge commit).
    WantFetch,
}

/// The `kind` label on `serve_duration_seconds`.
#[derive(Debug, Clone, Copy)]
pub enum ServeKind {
    InfoRefs,
    UploadPack,
}

/// The `result` label on `lfs_objects_total`.
#[derive(Debug, Clone, Copy)]
pub enum LfsResult {
    Hit,
    Miss,
    Error,
}

/// The `result` label on `refresh_total`.
#[derive(Debug, Clone, Copy)]
pub enum RefreshResult {
    Ok,
    Error,
    /// The upstream rejected the server credential; the mirror is blocked.
    AuthRejected,
    /// An eviction cancelled the fetch.
    Preempted,
    /// Not attempted: backoff, auth block, TTL, inactive, missing mirror, or the
    /// round deadline.
    Skipped,
}

/// The `result` label on `mirror_index_total`.
#[derive(Debug, Clone, Copy)]
pub enum MirrorIndexResult {
    Ok,
    Error,
    /// An eviction cancelled the indexing pass.
    Preempted,
}

/// The `result` label on `auth_validations_total`.
#[derive(Debug, Clone, Copy)]
pub enum ValidationResult {
    Allow,
    Deny,
    /// No verdict: the endpoint failed, throttled, or answered something else.
    Unavailable,
    /// No call made: no `--auth-max-concurrent` slot freed up in time.
    Saturated,
}

impl RequestKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::InfoRefs => "info_refs",
            Self::UploadPack => "upload_pack",
            Self::Auth => "auth",
            Self::ReceivePack => "receive_pack",
            Self::LfsBatch => "lfs_batch",
            Self::LfsObject => "lfs_object",
        }
    }
}

impl Status {
    fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Error => "error",
            Self::UpstreamError => "upstream_error",
            Self::Unauthorized => "unauthorized",
            Self::Rejected => "rejected",
            Self::CachedOnError => "cached_on_error",
        }
    }
}

impl UpstreamOp {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Clone => "clone",
            Self::Fetch => "fetch",
            Self::WantFetch => "want_fetch",
        }
    }
}

impl ServeKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::InfoRefs => "info_refs",
            Self::UploadPack => "upload_pack",
        }
    }
}

impl LfsResult {
    fn as_str(self) -> &'static str {
        match self {
            Self::Hit => "hit",
            Self::Miss => "miss",
            Self::Error => "error",
        }
    }
}

impl ValidationResult {
    fn as_str(self) -> &'static str {
        match self {
            Self::Allow => "allow",
            Self::Deny => "deny",
            Self::Unavailable => "unavailable",
            Self::Saturated => "saturated",
        }
    }
}

impl MirrorIndexResult {
    fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Error => "error",
            Self::Preempted => "preempted",
        }
    }
}

pub struct Metrics {
    pub registry: Registry,
    /// `requests_total{kind, result, repo}` - kind = info_refs | upload_pack |
    /// auth | receive_pack | lfs_batch | lfs_object; result = ok | error |
    /// upstream_error | unauthorized | rejected | cached_on_error; repo = the
    /// served repo path when result = ok, else `-`.
    requests: IntCounterVec,
    /// `upstream_ops_total{op, result, repo}` - op = clone | fetch | want_fetch;
    /// result = ok | error; repo = the repo path when result = ok, else `-`.
    /// One sample per operation, after retries; a cancelled operation (client
    /// gone, or shutdown) is not counted.
    upstream: IntCounterVec,
    /// `cache_bytes` - total size of the on-disk mirror cache, maintained
    /// incrementally as mirrors are added, refreshed, and evicted. Populated only
    /// when a cap is configured (`--cache-max-mb`); with no cap it stays `0`.
    cache_bytes: IntGauge,
    /// `cache_mirrors` - number of cached mirrors (same caveat as `cache_bytes`).
    cache_mirrors: IntGauge,
    /// `cache_max_bytes` - the configured on-disk cache cap in bytes (`0` =
    /// unlimited). Static, set once at startup; pairs with `cache_bytes` so a
    /// dashboard can show utilization without hardcoding the cap.
    cache_max_bytes: IntGauge,
    /// `fetch_ttl_seconds` - the configured upstream fetch TTL in seconds (`0` =
    /// always fetch). Static, set once at startup.
    fetch_ttl_seconds: IntGauge,
    /// `evictions_total` - idle mirrors evicted to keep the cache under the cap.
    evictions: IntCounter,
    /// `lfs_objects_total{result}` - cached git-LFS object lookups; result = hit
    /// (served from disk) | miss (fetched from upstream, then cached) | error. No
    /// `repo` label: objects are content-addressed and shared across repos.
    lfs_objects: IntCounterVec,
    /// `cache_outcome_total{outcome}` - info/refs operations by outcome: cloned
    /// (first mirror of a repo) | fetched (refresh from upstream) | cached (served
    /// from the local mirror, no upstream call). Recorded once per advertisement,
    /// so the local-hit ratio is `cached / sum without (outcome) (...)`.
    cache_outcome: IntCounterVec,
    /// `refresh_total{result}` - background refresh attempts per mirror;
    /// result = ok | error | auth_rejected | preempted (evicted mid-fetch) |
    /// skipped (not attempted). Mutually exclusive, so the sum is the number of
    /// scheduled attempts and the failure rate is
    /// `(error + auth_rejected) / sum without (result) (...)`. Shutdown is not
    /// counted. No `repo` label, like `cache_outcome_total`.
    refresh: IntCounterVec,
    /// `auth_validations_total{result}` - per-request token validation calls;
    /// result = allow | deny | unavailable | saturated. No `repo` label: a flood
    /// of junk credentials names arbitrary repos.
    auth_validations: IntCounterVec,
    /// `auth_cache_hits_total` - checks answered from the `--auth-ttl-seconds`
    /// verdict cache instead of a validation call.
    auth_cache_hits: IntCounter,
    /// `upstream_duration_seconds{op, repo}` - clone/fetch wall-clock, observed
    /// only on success (same bounded-`repo` discipline as the counters).
    upstream_duration: HistogramVec,
    /// `serve_duration_seconds{kind, repo}` - kind = info_refs (the buffered
    /// advertisement) | upload_pack (the packfile stream, timed to EOF). Observed
    /// only on success.
    serve_duration: HistogramVec,
    /// `upload_pack_pack_start_seconds{repo}` - time from `upload-pack` start to
    /// the first packfile byte (sideband-1 pack payload or raw `PACK` header),
    /// isolating pack computation from client download drain.
    upload_pack_pack_start: HistogramVec,
    /// `mirror_index_total{result}` - background mirror indexing runs;
    /// result = ok | error | preempted. Shutdown is not counted.
    mirror_index: IntCounterVec,
    /// `mirror_index_duration_seconds{repo}` - wall-clock duration of successful
    /// background mirror indexing runs (`commit-graph` + scoped MIDX bitmap).
    mirror_index_duration: HistogramVec,
}

impl Metrics {
    pub fn new() -> Self {
        let registry = Registry::new();
        let requests = IntCounterVec::new(
            Opts::new("gitcacheproxy_requests_total", "Git requests served"),
            &["kind", "result", "repo"],
        )
        .expect("valid metric");
        let upstream = IntCounterVec::new(
            Opts::new(
                "gitcacheproxy_upstream_ops_total",
                "Upstream clone/fetch operations",
            ),
            &["op", "result", "repo"],
        )
        .expect("valid metric");
        let cache_bytes = IntGauge::new(
            "gitcacheproxy_cache_bytes",
            "Total size of the on-disk mirror cache in bytes",
        )
        .expect("valid metric");
        let cache_mirrors = IntGauge::new(
            "gitcacheproxy_cache_mirrors",
            "Number of cached mirrors on disk",
        )
        .expect("valid metric");
        let cache_max_bytes = IntGauge::new(
            "gitcacheproxy_cache_max_bytes",
            "Configured on-disk cache cap in bytes (0 = unlimited)",
        )
        .expect("valid metric");
        let fetch_ttl_seconds = IntGauge::new(
            "gitcacheproxy_fetch_ttl_seconds",
            "Configured upstream fetch TTL in seconds (0 = always fetch)",
        )
        .expect("valid metric");
        let evictions = IntCounter::new(
            "gitcacheproxy_evictions_total",
            "Idle mirrors evicted to keep the cache under the configured cap",
        )
        .expect("valid metric");
        let lfs_objects = IntCounterVec::new(
            Opts::new(
                "gitcacheproxy_lfs_objects_total",
                "Cached git-LFS object lookups (hit/miss/error)",
            ),
            &["result"],
        )
        .expect("valid metric");
        let cache_outcome = IntCounterVec::new(
            Opts::new(
                "gitcacheproxy_cache_outcome_total",
                "info/refs operations by cache outcome (cloned/fetched/cached)",
            ),
            &["outcome"],
        )
        .expect("valid metric");
        let refresh = IntCounterVec::new(
            Opts::new(
                "gitcacheproxy_refresh_total",
                "Background refresh attempts by result (ok/error/auth_rejected/preempted/skipped)",
            ),
            &["result"],
        )
        .expect("valid metric");
        let auth_validations = IntCounterVec::new(
            Opts::new(
                "gitcacheproxy_auth_validations_total",
                "Per-request token validation calls (allow/deny/unavailable/saturated)",
            ),
            &["result"],
        )
        .expect("valid metric");
        let auth_cache_hits = IntCounter::new(
            "gitcacheproxy_auth_cache_hits_total",
            "Token checks answered from the verdict cache",
        )
        .expect("valid metric");
        let upstream_duration = HistogramVec::new(
            HistogramOpts::new(
                "gitcacheproxy_upstream_duration_seconds",
                "Upstream clone/fetch duration in seconds",
            )
            .buckets(DURATION_BUCKETS.to_vec()),
            &["op", "repo"],
        )
        .expect("valid metric");
        let serve_duration = HistogramVec::new(
            HistogramOpts::new(
                "gitcacheproxy_serve_duration_seconds",
                "Client serve duration in seconds (info/refs advertisement, upload-pack stream)",
            )
            .buckets(DURATION_BUCKETS.to_vec()),
            &["kind", "repo"],
        )
        .expect("valid metric");
        let upload_pack_pack_start = HistogramVec::new(
            HistogramOpts::new(
                "gitcacheproxy_upload_pack_pack_start_seconds",
                "Time from upload-pack start to first packfile byte in seconds",
            )
            .buckets(DURATION_BUCKETS.to_vec()),
            &["repo"],
        )
        .expect("valid metric");
        let mirror_index = IntCounterVec::new(
            Opts::new(
                "gitcacheproxy_mirror_index_total",
                "Background mirror indexing runs by result (ok/error/preempted)",
            ),
            &["result"],
        )
        .expect("valid metric");
        let mirror_index_duration = HistogramVec::new(
            HistogramOpts::new(
                "gitcacheproxy_mirror_index_duration_seconds",
                "Background mirror indexing duration in seconds",
            )
            .buckets(DURATION_BUCKETS.to_vec()),
            &["repo"],
        )
        .expect("valid metric");
        registry
            .register(Box::new(requests.clone()))
            .expect("register requests");
        registry
            .register(Box::new(upstream.clone()))
            .expect("register upstream");
        registry
            .register(Box::new(cache_bytes.clone()))
            .expect("register cache_bytes");
        registry
            .register(Box::new(cache_mirrors.clone()))
            .expect("register cache_mirrors");
        registry
            .register(Box::new(cache_max_bytes.clone()))
            .expect("register cache_max_bytes");
        registry
            .register(Box::new(fetch_ttl_seconds.clone()))
            .expect("register fetch_ttl_seconds");
        registry
            .register(Box::new(evictions.clone()))
            .expect("register evictions");
        registry
            .register(Box::new(lfs_objects.clone()))
            .expect("register lfs_objects");
        registry
            .register(Box::new(cache_outcome.clone()))
            .expect("register cache_outcome");
        registry
            .register(Box::new(refresh.clone()))
            .expect("register refresh");
        registry
            .register(Box::new(auth_validations.clone()))
            .expect("register auth_validations");
        registry
            .register(Box::new(auth_cache_hits.clone()))
            .expect("register auth_cache_hits");
        registry
            .register(Box::new(upstream_duration.clone()))
            .expect("register upstream_duration");
        registry
            .register(Box::new(serve_duration.clone()))
            .expect("register serve_duration");
        registry
            .register(Box::new(upload_pack_pack_start.clone()))
            .expect("register upload_pack_pack_start");
        registry
            .register(Box::new(mirror_index.clone()))
            .expect("register mirror_index");
        registry
            .register(Box::new(mirror_index_duration.clone()))
            .expect("register mirror_index_duration");
        Self {
            registry,
            requests,
            upstream,
            cache_bytes,
            cache_mirrors,
            cache_max_bytes,
            fetch_ttl_seconds,
            evictions,
            lfs_objects,
            cache_outcome,
            refresh,
            auth_validations,
            auth_cache_hits,
            upstream_duration,
            serve_duration,
            upload_pack_pack_start,
            mirror_index,
            mirror_index_duration,
        }
    }

    /// Record the outcome of a client request. `repo` is the served repo path on
    /// success and `-` on any failure, so unbounded client-supplied paths cannot
    /// inflate label cardinality.
    pub fn record_request(&self, kind: RequestKind, result: Status, repo: &str) {
        self.requests
            .with_label_values(&[kind.as_str(), result.as_str(), repo])
            .inc();
    }

    /// Record an upstream clone/fetch. Errors are recorded too (`Status::Error`);
    /// pass the repo path on success and `-` on error, matching `record_request`.
    pub fn record_upstream(&self, op: UpstreamOp, result: Status, repo: &str) {
        self.upstream
            .with_label_values(&[op.as_str(), result.as_str(), repo])
            .inc();
    }

    /// Refresh the cache-size gauges from the eviction index.
    pub fn set_cache_size(&self, bytes: u64, mirrors: usize) {
        self.cache_bytes.set(bytes as i64);
        self.cache_mirrors.set(mirrors as i64);
    }

    /// Publish the static config gauges. Called once at startup.
    pub fn set_config(&self, cache_max_bytes: u64, fetch_ttl_seconds: u64) {
        self.cache_max_bytes.set(cache_max_bytes as i64);
        self.fetch_ttl_seconds.set(fetch_ttl_seconds as i64);
    }

    /// Record one evicted mirror.
    pub fn record_eviction(&self) {
        self.evictions.inc();
    }

    /// Record a cached LFS object lookup (hit / miss / error).
    pub fn record_lfs(&self, result: LfsResult) {
        self.lfs_objects.with_label_values(&[result.as_str()]).inc();
    }

    /// Record the outcome of an info/refs operation (cloned / fetched / cached) -
    /// the local-vs-upstream signal for one clone/fetch.
    pub fn record_cache_outcome(&self, outcome: CacheOutcome) {
        let label = match outcome {
            CacheOutcome::Cloned => "cloned",
            CacheOutcome::Fetched => "fetched",
            CacheOutcome::Cached => "cached",
        };
        self.cache_outcome.with_label_values(&[label]).inc();
    }

    /// Record `count` background refresh attempts that ended with `result`.
    pub fn record_refresh(&self, result: RefreshResult, count: u64) {
        let label = match result {
            RefreshResult::Ok => "ok",
            RefreshResult::Error => "error",
            RefreshResult::AuthRejected => "auth_rejected",
            RefreshResult::Preempted => "preempted",
            RefreshResult::Skipped => "skipped",
        };
        self.refresh.with_label_values(&[label]).inc_by(count);
    }

    /// Record one token validation call, or a check that found no slot for one.
    pub fn record_validation(&self, result: ValidationResult) {
        self.auth_validations
            .with_label_values(&[result.as_str()])
            .inc();
    }

    /// Record a token check answered from the verdict cache.
    pub fn record_auth_cache_hit(&self) {
        self.auth_cache_hits.inc();
    }

    /// Observe an upstream op's duration. Call only on success with the real repo,
    /// matching the counters' bounded-`repo` cardinality discipline.
    pub fn observe_upstream(&self, op: UpstreamOp, repo: &str, seconds: f64) {
        self.upstream_duration
            .with_label_values(&[op.as_str(), repo])
            .observe(seconds);
    }

    /// Observe a client serve duration, same cardinality discipline as
    /// `observe_upstream`.
    pub fn observe_serve(&self, kind: ServeKind, repo: &str, seconds: f64) {
        self.serve_duration
            .with_label_values(&[kind.as_str(), repo])
            .observe(seconds);
    }

    /// Observe the time from `upload-pack` start to the first packfile byte.
    pub fn observe_upload_pack_pack_start(&self, repo: &str, seconds: f64) {
        self.upload_pack_pack_start
            .with_label_values(&[repo])
            .observe(seconds);
    }

    /// Record one background mirror indexing outcome (ok / error / preempted).
    pub fn record_mirror_index(&self, result: MirrorIndexResult) {
        self.mirror_index
            .with_label_values(&[result.as_str()])
            .inc();
    }

    /// Observe a successful background mirror indexing run's duration.
    pub fn observe_mirror_index(&self, repo: &str, seconds: f64) {
        self.mirror_index_duration
            .with_label_values(&[repo])
            .observe(seconds);
    }

    pub fn gather(&self) -> String {
        let mut buf = Vec::new();
        let enc = TextEncoder::new();
        // encode never fails for the text format into a Vec.
        let _ = enc.encode(&self.registry.gather(), &mut buf);
        String::from_utf8_lossy(&buf).into_owned()
    }
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gather_renders_recorded_series() {
        let m = Metrics::new();
        m.record_request(RequestKind::InfoRefs, Status::Ok, "group/foo.git");
        m.record_request(RequestKind::UploadPack, Status::Error, "group/bar.git");
        m.record_request(RequestKind::LfsBatch, Status::CachedOnError, "-");
        m.record_upstream(UpstreamOp::Fetch, Status::Ok, "group/foo.git");
        m.record_upstream(UpstreamOp::Clone, Status::Error, "group/bar.git");
        m.set_cache_size(2048, 3);
        m.set_config(1024 * 1024, 10);
        m.record_eviction();
        m.record_eviction();
        m.record_lfs(LfsResult::Hit);
        m.record_lfs(LfsResult::Miss);
        m.record_cache_outcome(CacheOutcome::Cached);
        m.record_cache_outcome(CacheOutcome::Fetched);
        m.record_cache_outcome(CacheOutcome::Cloned);
        m.record_refresh(RefreshResult::Ok, 1);
        m.record_refresh(RefreshResult::Skipped, 3);
        m.record_validation(ValidationResult::Deny);
        m.record_auth_cache_hit();
        m.observe_upstream(UpstreamOp::Clone, "group/foo.git", 1.5);
        m.observe_serve(ServeKind::UploadPack, "group/foo.git", 2.0);
        m.observe_upload_pack_pack_start("group/foo.git", 0.5);
        m.record_mirror_index(MirrorIndexResult::Ok);
        m.record_mirror_index(MirrorIndexResult::Error);
        m.record_mirror_index(MirrorIndexResult::Preempted);
        m.observe_mirror_index("group/foo.git", 12.0);

        let out = m.gather();
        assert!(out.contains("gitcacheproxy_cache_bytes 2048"));
        assert!(out.contains("gitcacheproxy_cache_mirrors 3"));
        assert!(out.contains("gitcacheproxy_cache_max_bytes 1048576"));
        assert!(out.contains("gitcacheproxy_fetch_ttl_seconds 10"));
        assert!(out.contains("gitcacheproxy_evictions_total 2"));
        assert!(out.contains(r#"gitcacheproxy_lfs_objects_total{result="hit"} 1"#));
        assert!(out.contains(r#"gitcacheproxy_lfs_objects_total{result="miss"} 1"#));
        assert!(out.contains(r#"gitcacheproxy_cache_outcome_total{outcome="cached"} 1"#));
        assert!(out.contains(r#"gitcacheproxy_cache_outcome_total{outcome="fetched"} 1"#));
        assert!(out.contains(r#"gitcacheproxy_cache_outcome_total{outcome="cloned"} 1"#));
        assert!(out.contains(r#"gitcacheproxy_refresh_total{result="ok"} 1"#));
        assert!(out.contains(r#"gitcacheproxy_refresh_total{result="skipped"} 3"#));
        assert!(out.contains(r#"gitcacheproxy_auth_validations_total{result="deny"} 1"#));
        assert!(out.contains("gitcacheproxy_auth_cache_hits_total 1"));
        assert!(out.contains(
            r#"gitcacheproxy_upstream_duration_seconds_count{op="clone",repo="group/foo.git"} 1"#
        ));
        assert!(out.contains(
            r#"gitcacheproxy_serve_duration_seconds_count{kind="upload_pack",repo="group/foo.git"} 1"#
        ));
        assert!(out.contains(
            r#"gitcacheproxy_upload_pack_pack_start_seconds_count{repo="group/foo.git"} 1"#
        ));
        assert!(out.contains(r#"gitcacheproxy_mirror_index_total{result="ok"} 1"#));
        assert!(out.contains(r#"gitcacheproxy_mirror_index_total{result="error"} 1"#));
        assert!(out.contains(r#"gitcacheproxy_mirror_index_total{result="preempted"} 1"#));
        assert!(out.contains(
            r#"gitcacheproxy_mirror_index_duration_seconds_count{repo="group/foo.git"} 1"#
        ));
        assert!(out.contains(
            r#"gitcacheproxy_requests_total{kind="info_refs",repo="group/foo.git",result="ok"} 1"#
        ));
        assert!(out.contains(
            r#"gitcacheproxy_requests_total{kind="upload_pack",repo="group/bar.git",result="error"} 1"#
        ));
        assert!(out.contains(
            r#"gitcacheproxy_requests_total{kind="lfs_batch",repo="-",result="cached_on_error"} 1"#
        ));
        assert!(out.contains(r#"op="fetch",repo="group/foo.git",result="ok"#));
        assert!(out.contains(r#"op="clone",repo="group/bar.git",result="error"#));
    }
}
