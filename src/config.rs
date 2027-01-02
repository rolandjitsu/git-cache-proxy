// SPDX-License-Identifier: Apache-2.0
//! Command-line / environment configuration.

use std::fmt;
use std::path::PathBuf;
use std::time::Duration;

use tokio::time::Instant;

use anyhow::{Result, bail};
use clap::{Parser, ValueEnum};

use crate::git::RefreshConfig;

/// Log output format.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum LogFormat {
    /// Human-readable single-line text.
    Text,
    /// One JSON object per line (for log shippers).
    Json,
}

/// How clients authenticate to the serving surface.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum AuthProvider {
    /// Serve anonymously - for a network-restricted deployment.
    None,
    /// Require one shared bearer token, given by `--serve-token`.
    Shared,
    /// Validate each request's credential by probing `--upstream` with it
    /// (`GET {upstream}/{repo}/info/refs`, protocol v2); a bare token is sent
    /// as Basic `x-access-token:<token>`.
    Github,
    /// Like `github`; a bare token is sent as Basic `oauth2:<token>`.
    Gitlab,
    /// Validate each request's token against any HTTP endpoint given
    /// by `--auth-validate-url`.
    Custom,
}

impl fmt::Display for AuthProvider {
    /// The flag value, so messages name the provider exactly as it is passed.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.to_possible_value()
            .expect("no value is skipped")
            .get_name()
            .fmt(f)
    }
}

/// How the repo path of a request is presented to the validation endpoint.
/// Provider modes only admit names of RFC 3986 unreserved characters and `/`,
/// so no other byte ever needs encoding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum RepoForm {
    /// `owner/repo`: strip a `.git` suffix (REST-style: one path component per
    /// segment).
    Path,
    /// `owner%2Frepo`: strip `.git`, then percent-encode each `/` (single-parameter
    /// style, as GitLab's `/projects/{id}` wants).
    EncodedPath,
}

/// Which credential the proxy presents to upstream for clone/fetch and LFS.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, ValueEnum)]
pub enum UpstreamCredential {
    /// The one shared `--upstream-auth-header`, used for every repo.
    #[default]
    Static,
    /// The credential of the request that triggered the upstream work, so no
    /// long-lived upstream secret is held. Requires a `github`/`gitlab` provider.
    Client,
}

/// Reject an `--upstream-credential client` that cannot work. `client` forwards
/// the request's own credential upstream, so it needs a provider mode that
/// produces an upstream-shaped one (`github`/`gitlab`; `custom` has none), and it
/// must not be paired with a static `--upstream-auth-header`. `static` never
/// conflicts.
pub fn validate_upstream_credential(
    mode: UpstreamCredential,
    provider: AuthProvider,
    has_auth_header: bool,
) -> Result<()> {
    if mode != UpstreamCredential::Client {
        return Ok(());
    }
    if !matches!(provider, AuthProvider::Github | AuthProvider::Gitlab) {
        bail!(
            "--upstream-credential client requires --auth-provider github or gitlab, not {provider}"
        );
    }
    if has_auth_header {
        bail!("--upstream-credential client cannot be combined with --upstream-auth-header");
    }
    Ok(())
}

/// Reject `--lfs-serve-cached-on-error` when the upstream batch is part of
/// authorization (`client` credential mode or a per-repo auth provider, since
/// the object cache is shared across repos).
pub fn validate_lfs_serve_cached_on_error(
    enabled: bool,
    mode: UpstreamCredential,
    provider: AuthProvider,
) -> Result<()> {
    if !enabled {
        return Ok(());
    }
    if mode != UpstreamCredential::Static {
        bail!("--lfs-serve-cached-on-error requires --upstream-credential static");
    }
    if !matches!(provider, AuthProvider::None | AuthProvider::Shared) {
        bail!(
            "--lfs-serve-cached-on-error requires --auth-provider none or shared, not {provider}"
        );
    }
    Ok(())
}

#[derive(Parser, Debug, Clone)]
#[command(
    name = "git-cache-proxy",
    version,
    about = "Read-only caching proxy for Git repositories"
)]
pub struct Config {
    /// Address to bind the HTTP server to.
    #[arg(long, env = "GITCACHEPROXY_BIND", default_value = "0.0.0.0:8080")]
    pub bind: String,

    /// Directory holding the bare mirror caches.
    #[arg(
        long,
        env = "GITCACHEPROXY_CACHE_ROOT",
        default_value = "/var/cache/git-cache-proxy"
    )]
    pub cache_root: PathBuf,

    /// Upstream git base URL, e.g. `https://git.example.com`. Requested repo
    /// paths are appended to this to locate the origin.
    #[arg(long, env = "GITCACHEPROXY_UPSTREAM")]
    pub upstream: String,

    /// Optional header injected on upstream clone/fetch for auth, e.g.
    /// `Authorization: Bearer <token>`. Read from the environment so the token
    /// never appears in argv (and it is passed to git via env, not `-c`, so it
    /// stays out of the child's argv too).
    #[arg(
        long,
        env = "GITCACHEPROXY_UPSTREAM_AUTH_HEADER",
        hide_env_values = true
    )]
    pub upstream_auth_header: Option<String>,

    /// Which credential the proxy presents to upstream. `static` (default) uses
    /// the shared `--upstream-auth-header`. `client` forwards the requesting
    /// client's own credential, so no long-lived upstream secret is held; it
    /// requires `--auth-provider github` or `gitlab` and rejects
    /// `--upstream-auth-header`.
    #[arg(
        long,
        env = "GITCACHEPROXY_UPSTREAM_CREDENTIAL",
        value_enum,
        default_value_t = UpstreamCredential::Static
    )]
    pub upstream_credential: UpstreamCredential,

    /// Optional bearer token clients must present (`Authorization: Bearer ...`).
    /// Unset = serve anonymously (intended for a network-restricted deployment).
    #[arg(long, env = "GITCACHEPROXY_SERVE_TOKEN", hide_env_values = true)]
    pub serve_token: Option<String>,

    /// Client-auth mode. `github`/`gitlab`/`custom` validate each request's
    /// credential for the repo it names before any serving, so a client only
    /// reaches what its own credential could clone directly - the blast radius
    /// of one leaked runner token is that runner's repos, not the fleet's. The
    /// default `none` serves anonymously; passing only `--serve-token` keeps the
    /// legacy shared-secret behavior.
    #[arg(
        long,
        env = "GITCACHEPROXY_AUTH_PROVIDER",
        value_enum,
        default_value = "none"
    )]
    pub auth_provider: AuthProvider,

    /// Provider modes: HMAC key (at least 32 bytes) signing the LFS download
    /// grants of batch responses. Every replica behind one address needs the
    /// same key; unset, a random per-process key only suits a single replica.
    #[arg(long, env = "GITCACHEPROXY_AUTH_SIGNING_KEY", hide_env_values = true)]
    pub auth_signing_key: Option<String>,

    /// `custom` only: URL template of the validation endpoint, with `{repo}`
    /// interpolated (already encoded per `--auth-repo-form`). The token must go
    /// in `--auth-token-header`, not this URL.
    #[arg(long, env = "GITCACHEPROXY_AUTH_VALIDATE_URL")]
    pub auth_validate_url: Option<String>,

    /// `custom` only: header line template presenting the client token, with
    /// `{token}` interpolated - any scheme the endpoint wants, e.g.
    /// `PRIVATE-TOKEN: {token}`.
    #[arg(long, env = "GITCACHEPROXY_AUTH_TOKEN_HEADER")]
    pub auth_token_header: Option<String>,

    /// `custom` only: how the repo name is encoded into `--auth-validate-url`'s
    /// `{repo}` placeholder.
    #[arg(long, env = "GITCACHEPROXY_AUTH_REPO_FORM", value_enum)]
    pub auth_repo_form: Option<RepoForm>,

    /// Total budget for one token-validation request. A hung API must not pin
    /// a clone request on its own.
    #[arg(long, env = "GITCACHEPROXY_AUTH_TIMEOUT_SECONDS", default_value_t = 10)]
    pub auth_timeout_seconds: u64,

    /// Maximum number of token-validation requests in flight. Validation runs
    /// before `--max-concurrent-requests` admits a request, so this is what
    /// bounds the outbound calls a flood of junk credentials can trigger. A
    /// check waits up to `--auth-timeout-seconds` for a slot, then fails closed
    /// with 503. `0` = unlimited.
    #[arg(long, env = "GITCACHEPROXY_AUTH_MAX_CONCURRENT", default_value_t = 32)]
    pub auth_max_concurrent: usize,

    /// Provider modes: allow an `http://` validation endpoint (`--upstream` for
    /// `github`/`gitlab`, `--auth-validate-url` for `custom`). Off by default:
    /// every client credential would cross the network in cleartext.
    #[arg(long, env = "GITCACHEPROXY_AUTH_ALLOW_HTTP")]
    pub auth_allow_http: bool,

    /// Reuse a validation verdict per `(credential, repo)` for this many
    /// seconds, so the requests of one clone (info/refs, then an upload-pack
    /// POST each for `ls-refs` and `fetch` over protocol v2), or repeated
    /// fetches of the same submodules, validate once. `0` = validate
    /// every request, the safest default.
    #[arg(long, env = "GITCACHEPROXY_AUTH_TTL_SECONDS", default_value_t = 0)]
    pub auth_ttl_seconds: u64,

    /// Respond to an LFS download batch request from cache when the upstream
    /// batch fails transiently (no response or 5xx) and all objects are cached.
    /// Requires `--upstream-credential static` and `--auth-provider none` or `shared`.
    #[arg(long, env = "GITCACHEPROXY_LFS_SERVE_CACHED_ON_ERROR")]
    pub lfs_serve_cached_on_error: bool,

    /// Total seconds per upstream clone, full-ref fetch or SHA backfill,
    /// including all attempts and retry delays. Must be positive.
    #[arg(long, env = "GITCACHEPROXY_UPSTREAM_TIMEOUT_SECONDS", default_value = "3600",
        value_parser = parse_upstream_timeout)]
    pub upstream_timeout_seconds: u64,

    /// Skip the upstream fetch on `info/refs` if the last fetch started within
    /// this many seconds. Coalesces bursts of clones for the same repo. `0` =
    /// always fetch (freshest, more upstream load).
    #[arg(long, env = "GITCACHEPROXY_FETCH_TTL_SECONDS", default_value_t = 10)]
    pub fetch_ttl_seconds: u64,

    /// Pause between refresh round starts; 0 disables background refresh.
    #[arg(
        long,
        env = "GITCACHEPROXY_REFRESH_INTERVAL_SECONDS",
        default_value_t = 0
    )]
    pub refresh_interval_seconds: u64,

    /// Refresh only mirrors requested within this many seconds.
    #[arg(
        long,
        env = "GITCACHEPROXY_REFRESH_ACTIVE_WINDOW_SECONDS",
        default_value_t = 604800
    )]
    pub refresh_active_window_seconds: u64,

    /// Maximum background fetches in flight when refresh is enabled.
    #[arg(
        long,
        env = "GITCACHEPROXY_MAX_CONCURRENT_REFRESHES",
        default_value_t = 4
    )]
    pub max_concurrent_refreshes: usize,

    /// Maximum number of requests handled concurrently, shared across all
    /// connections. Excess requests queue until a slot frees. This bounds the
    /// concurrent upstream clone/fetch work a burst can trigger (the slot is held
    /// for the handler, then released before the packfile streams, so it caps
    /// setup rather than in-flight streaming; see `max_concurrent_upload_packs`).
    /// `0` = unlimited. Complementary to any ingress-level rate limiting.
    #[arg(
        long,
        env = "GITCACHEPROXY_MAX_CONCURRENT_REQUESTS",
        default_value_t = 64
    )]
    pub max_concurrent_requests: usize,

    /// Maximum number of `git upload-pack` processes at once, to bound
    /// `pack-objects` memory on large repos. A slot frees when the process exits,
    /// so it covers the streamed pack. Excess clones queue while holding a
    /// `max_concurrent_requests` slot, so a full cap can also block `info/refs`.
    /// `0` = unlimited.
    #[arg(
        long,
        env = "GITCACHEPROXY_MAX_CONCURRENT_UPLOAD_PACKS",
        default_value_t = 0
    )]
    pub max_concurrent_upload_packs: usize,

    /// Maximum size, in MiB, of a decoded `git-upload-pack` request body (the
    /// client's want/have negotiation). Bounds in-memory buffering and defuses a
    /// gzip decompression bomb - a small compressed body can expand ~1000x. This
    /// caps only the negotiation request, never the streamed packfile response,
    /// so raising it is rarely needed even for very large repositories.
    #[arg(long, env = "GITCACHEPROXY_MAX_DECODED_BODY_MB", default_value_t = 512)]
    pub max_decoded_body_mb: u64,

    /// Maximum total size, in MiB, of the on-disk mirror cache. When a clone or
    /// fetch pushes the total over this, least-recently-used idle mirrors are
    /// evicted in the background until it is back under; an evicted mirror is
    /// transparently re-cloned on its next request. `0` = unlimited: no eviction
    /// and no accounting, so the cache grows without bound (the default).
    #[arg(long, env = "GITCACHEPROXY_CACHE_MAX_MB", default_value_t = 0)]
    pub cache_max_mb: u64,

    /// Maximum number of want-by-SHA pins a mirror retains. A client may `want` a
    /// commit that lives only under an unadvertised upstream ref (e.g. a GitHub PR
    /// merge commit); the proxy fetches it on demand and pins it so it can keep
    /// serving it. Beyond this cap the oldest pins are pruned so they cannot
    /// accumulate without bound. `0` = unlimited.
    #[arg(long, env = "GITCACHEPROXY_MAX_WANTS", default_value_t = 100)]
    pub max_wants: usize,

    /// Path to the git binary.
    #[arg(long, env = "GITCACHEPROXY_GIT_BINARY", default_value = "git")]
    pub git_binary: String,

    /// Cap the memory an upstream `git clone`/`fetch` uses to mirror a repo: blobs
    /// larger than this are streamed to disk instead of held in RAM for delta
    /// resolution, so a single very large repo can't OOM the proxy. Passed to git as
    /// `core.bigFileThreshold` (git's own default is 512m). Accepts git size units
    /// (`8m`, `512k`, `1g`).
    #[arg(long, env = "GITCACHEPROXY_BIG_FILE_THRESHOLD", default_value = "8m")]
    pub big_file_threshold: String,

    /// `pack.threads` for serving: threads per `pack-objects` delta search. Unset
    /// = git default (one per CPU). Each thread has its own delta window.
    #[arg(long, env = "GITCACHEPROXY_PACK_THREADS")]
    pub pack_threads: Option<u32>,

    /// `pack.windowMemory` for serving: delta window memory cap per
    /// `pack-objects` thread, in git size units (`64m`). Unset = git default
    /// (unlimited).
    #[arg(long, env = "GITCACHEPROXY_PACK_WINDOW_MEMORY")]
    pub pack_window_memory: Option<String>,

    /// Build `commit-graph` and scoped multi-pack-index reachability bitmaps
    /// (`refs/heads` and `refs/tags`) in the background after clones and
    /// full-ref fetches. Off by default because indexing large mirrors adds
    /// background CPU/IO work.
    #[arg(long, env = "GITCACHEPROXY_MIRROR_INDEX")]
    pub mirror_index: bool,

    /// Ref patterns to exclude from mirror clones and refreshes (e.g.
    /// `refs/pull/*`). Repeatable or comma-delimited. Applies to new clones and
    /// future fetches; existing mirrors keep previously fetched refs until
    /// re-cloned. Protocol v2 clients still see and fetch excluded refs on
    /// demand via live `ls-refs` and targeted SHA fetch; v0/v1 clients only see
    /// non-excluded refs.
    #[arg(
        long = "mirror-exclude-ref",
        env = "GITCACHEPROXY_MIRROR_EXCLUDE_REFS",
        value_delimiter = ','
    )]
    pub mirror_exclude_refs: Vec<String>,

    /// Log filter directive (e.g. `info`, `git_cache_proxy=debug,tower=warn`).
    /// Overridden by the `RUST_LOG` environment variable when set.
    #[arg(long, env = "GITCACHEPROXY_LOG", default_value = "info")]
    pub log: String,

    /// Log output format.
    #[arg(
        long,
        value_enum,
        env = "GITCACHEPROXY_LOG_FORMAT",
        default_value = "text"
    )]
    pub log_format: LogFormat,
}

fn parse_upstream_timeout(value: &str) -> Result<u64, String> {
    let seconds = value.parse::<u64>().map_err(|e| e.to_string())?;
    crate::git::validate_upstream_timeout(Duration::from_secs(seconds))
        .map_err(|e| e.to_string())?;
    Ok(seconds)
}

impl Config {
    /// Refresh settings, or `None` when `--refresh-interval-seconds` is 0.
    pub fn refresh_config(&self) -> Option<RefreshConfig> {
        (self.refresh_interval_seconds != 0).then(|| RefreshConfig {
            interval: Duration::from_secs(self.refresh_interval_seconds),
            active_window: Duration::from_secs(self.refresh_active_window_seconds),
            concurrency: self.max_concurrent_refreshes,
        })
    }

    /// Validate refresh options before starting background work.
    pub fn validate_refresh(&self) -> Result<()> {
        if self.refresh_interval_seconds != 0 {
            if self.refresh_interval_seconds < 3600 {
                bail!("--refresh-interval-seconds must be 0 or at least 3600");
            }
            let interval = Duration::from_secs(self.refresh_interval_seconds);
            if interval
                .checked_mul(32)
                .and_then(|delay| Instant::now().checked_add(delay))
                .is_none()
            {
                bail!(
                    "--refresh-interval-seconds and its maximum backoff must fit in a monotonic deadline"
                );
            }
            if self.refresh_active_window_seconds == 0 {
                bail!("--refresh-active-window-seconds must be at least 1 when refresh is enabled");
            }
            if self.max_concurrent_refreshes == 0 {
                bail!("--max-concurrent-refreshes must be at least 1");
            }
        }
        Ok(())
    }

    /// Validate `--mirror-exclude-ref` patterns before touching the cache.
    pub fn validate_mirror_exclude_refs(&self) -> Result<()> {
        validate_mirror_exclude_refs(&self.mirror_exclude_refs)
    }
}

/// Reject ref-exclusion patterns that are not clean `refs/...` refspecs, so
/// prepending `^` can never pass a git option or mapping refspec.
pub fn validate_mirror_exclude_refs(patterns: &[String]) -> Result<()> {
    for pattern in patterns {
        if !pattern.starts_with("refs/")
            || pattern == "refs/"
            || !pattern.is_ascii()
            || pattern.contains(':')
            || pattern.contains("..")
            || pattern
                .bytes()
                .any(|b| b.is_ascii_whitespace() || b.is_ascii_control())
        {
            bail!(
                "--mirror-exclude-ref {pattern:?} must be an ASCII refs/... pattern without ':', '..', whitespace, or control characters"
            );
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn upstream_timeout_parser_matches_library_validation() {
        assert_eq!(parse_upstream_timeout("3600").unwrap(), 3600);
        for value in ["0", "-1", "18446744073709551615", "18446744073709551616"] {
            assert!(parse_upstream_timeout(value).is_err(), "{value}");
        }
    }

    #[test]
    fn static_mode_never_conflicts() {
        for provider in [
            AuthProvider::None,
            AuthProvider::Shared,
            AuthProvider::Github,
            AuthProvider::Custom,
        ] {
            assert!(
                validate_upstream_credential(UpstreamCredential::Static, provider, true).is_ok()
            );
            assert!(
                validate_upstream_credential(UpstreamCredential::Static, provider, false).is_ok()
            );
        }
    }

    #[test]
    fn client_mode_needs_a_github_or_gitlab_provider() {
        for provider in [AuthProvider::Github, AuthProvider::Gitlab] {
            assert!(
                validate_upstream_credential(UpstreamCredential::Client, provider, false).is_ok()
            );
        }
        for provider in [
            AuthProvider::None,
            AuthProvider::Shared,
            AuthProvider::Custom,
        ] {
            let err = validate_upstream_credential(UpstreamCredential::Client, provider, false)
                .unwrap_err()
                .to_string();
            assert!(err.contains("--auth-provider"), "{err}");
        }
    }

    #[test]
    fn client_mode_rejects_a_static_auth_header() {
        let err =
            validate_upstream_credential(UpstreamCredential::Client, AuthProvider::Github, true)
                .unwrap_err()
                .to_string();
        assert!(err.contains("--upstream-auth-header"), "{err}");
    }

    #[test]
    fn lfs_serve_cached_on_error_needs_static_mode_and_no_per_repo_auth() {
        let all = [
            AuthProvider::None,
            AuthProvider::Shared,
            AuthProvider::Github,
            AuthProvider::Gitlab,
            AuthProvider::Custom,
        ];
        for provider in all {
            for mode in [UpstreamCredential::Static, UpstreamCredential::Client] {
                assert!(validate_lfs_serve_cached_on_error(false, mode, provider).is_ok());
            }
        }
        for provider in [AuthProvider::None, AuthProvider::Shared] {
            assert!(
                validate_lfs_serve_cached_on_error(true, UpstreamCredential::Static, provider)
                    .is_ok()
            );
        }
        let err = validate_lfs_serve_cached_on_error(
            true,
            UpstreamCredential::Client,
            AuthProvider::Github,
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("--upstream-credential static"), "{err}");
        for provider in [
            AuthProvider::Github,
            AuthProvider::Gitlab,
            AuthProvider::Custom,
        ] {
            let err =
                validate_lfs_serve_cached_on_error(true, UpstreamCredential::Static, provider)
                    .unwrap_err()
                    .to_string();
            assert!(err.contains("--auth-provider"), "{err}");
        }
        let cfg = Config::try_parse_from([
            "git-cache-proxy",
            "--upstream",
            "https://example.com",
            "--lfs-serve-cached-on-error",
        ])
        .unwrap();
        assert!(cfg.lfs_serve_cached_on_error);
    }

    #[test]
    fn mirror_exclude_ref_validation_accepts_ref_patterns_and_rejects_malformed() {
        assert!(validate_mirror_exclude_refs(&[]).is_ok());
        assert!(
            validate_mirror_exclude_refs(&[
                "refs/pull/*".into(),
                "refs/environments/*".into(),
                "refs/tags/nightly-*".into(),
            ])
            .is_ok()
        );
        for bad in [
            "",
            "refs/",
            "^refs/pull/*",
            "--upload-pack=sh",
            "refs/pull/*:refs/pull/*",
            "refs/pull/..",
            "refs/pull/a b",
            "refs/pull/\n",
            "refs/pull/\u{00e9}",
        ] {
            let err = validate_mirror_exclude_refs(&[bad.into()])
                .unwrap_err()
                .to_string();
            assert!(err.contains("--mirror-exclude-ref"), "{bad:?}: {err}");
        }
        let cfg = Config::try_parse_from([
            "git-cache-proxy",
            "--upstream",
            "https://example.com",
            "--mirror-exclude-ref",
            "refs/pull/*,refs/notes/*",
        ])
        .unwrap();
        assert_eq!(cfg.mirror_exclude_refs, ["refs/pull/*", "refs/notes/*"]);
        assert!(cfg.validate_mirror_exclude_refs().is_ok());
    }
}
