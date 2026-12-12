// SPDX-License-Identifier: Apache-2.0
//! Bounding the on-disk cache with LRU eviction of idle mirrors.
//!
//! When a byte cap is configured (`--cache-max-mb`), a [`CacheIndex`] tracks every
//! mirror's size and access order in memory. The request path only ever does O(1)
//! bookkeeping against it - never disk IO:
//!   - `touch` on every request (a served cache hit counts as use),
//!   - `mark_changed` after a request clone/fetch, promoting and remeasuring,
//!   - `mark_dirty` after a background fetch, remeasuring without promotion.
//!
//! All disk work - measuring a changed mirror's size, and evicting mirrors - runs
//! in the background [`run`] task, off the critical path, so a client's clone/fetch
//! is never blocked by cache maintenance. Access order lives in an `lru::LruCache`
//! (a hashmap plus an intrusive list), so `touch` promotes in O(1) and eviction
//! pops the least-recently-used tail until back under the cap - no re-sorting. An
//! evicted mirror is transparently re-cloned on its next request, so eviction is a
//! cache-management concern only, never a correctness one. With no cap set, no index
//! is built and the default path keeps its current zero-overhead unbounded-growth
//! behaviour.

use std::collections::HashSet;
use std::future::Future;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, SystemTime};

use lru::LruCache;
use tokio::sync::{Notify, watch};

use crate::git::GitCache;
use crate::metrics::Metrics;

/// Retry cadence when eviction skipped at least one busy mirror and the cache
/// is still over cap.
const EVICTION_RETRY: Duration = Duration::from_secs(1);
/// How often the background task reconciles the in-memory index against disk,
/// dropping entries whose mirror an operator deleted out of band. Only a
/// coarse resync of the cache-size gauges, so a slow cadence is plenty.
const RECONCILE_INTERVAL: Duration = Duration::from_secs(60);

struct Inner {
    /// Mirror name -> size, kept in access order (front = most-recently-used, back =
    /// least). The `lru` crate does the O(1) promote-on-use and tail eviction.
    cache: LruCache<String, u64>,
    /// Mirrors whose size changed and needs (re)measuring by the background task.
    dirty: HashSet<String>,
    /// Sum of the sizes in `cache`, maintained incrementally so the cap check is
    /// O(1). The byte total, not `LruCache`'s item count, is what bounds the cache.
    total: u64,
}

/// In-memory record of the on-disk mirror cache, plus the eviction trigger. Shared
/// (via `Arc`) between the `GitCache` that mutates it on clone/fetch/serve and the
/// background task in [`run`] that measures and evicts.
pub struct CacheIndex {
    cache_root: PathBuf,
    max_bytes: u64,
    metrics: Arc<Metrics>,
    /// Woken when a mirror changes or the cache may be over cap. `notify_one`
    /// coalesces a burst into a single maintenance pass and stores a permit if the
    /// task is mid-pass, so no wakeup is lost.
    work: Notify,
    state: Mutex<Inner>,
}

impl CacheIndex {
    /// Build the index by scanning `cache_root` once. Seeds access order from each
    /// mirror's newest file mtime (oldest first, so the oldest lands at the LRU
    /// tail), so recency roughly survives a restart. Blocking, but runs at startup
    /// before the server binds.
    pub fn new(cache_root: PathBuf, max_bytes: u64, metrics: Arc<Metrics>) -> Arc<Self> {
        // Both bare mirrors and cached LFS objects share one byte budget and LRU.
        let mut entries = find_mirrors(&cache_root);
        entries.extend(find_lfs_blobs(&cache_root));
        entries.sort_by_key(|m| m.mtime); // oldest first -> pushed to the LRU tail first
        // Unbounded: the cap is enforced by byte total, not `LruCache`'s item count.
        let mut cache: LruCache<String, u64> = LruCache::unbounded();
        let mut total = 0u64;
        for m in entries {
            total += m.size;
            cache.put(m.name, m.size);
        }
        let inner = Inner {
            cache,
            dirty: HashSet::new(),
            total,
        };
        metrics.set_cache_size(total, inner.cache.len());
        let over = total > max_bytes;
        let idx = Arc::new(Self {
            cache_root,
            max_bytes,
            metrics,
            work: Notify::new(),
            state: Mutex::new(inner),
        });
        if over {
            idx.work.notify_one(); // a previous run may have left the cache over-cap
        }
        idx
    }

    /// Mark a repo used. Serving does not grow the cache, so this never wakes the
    /// evictor; it only keeps the access order honest. No-op for a repo not yet
    /// tracked (its first clone tracks it via `mark_changed`).
    pub fn touch(&self, name: &str) {
        // `get` promotes to most-recently-used; the value itself is unused.
        let _ = self.lock().cache.get(name);
    }

    /// Record a cached LFS object with its exact size and wake the background task in
    /// case the cache is now over cap. Unlike a mirror, an object is immutable and its
    /// size is known at store time, so it needs no deferred measurement - it goes
    /// straight into the index at its final size and is promoted to most-recently-used.
    pub fn record_blob(&self, key: &str, size: u64) {
        {
            let mut inner = self.lock();
            let old = inner.cache.put(key.to_string(), size); // inserts and promotes to MRU
            inner.total = inner.total - old.unwrap_or(0) + size;
            self.set_gauges(&inner);
        }
        self.work.notify_one();
    }

    /// Flag a mirror as changed after a clone/fetch: promote it (it was just used),
    /// schedule it for measurement, and wake the background task. O(1) bookkeeping
    /// only - the size walk happens off the request path.
    pub fn mark_changed(&self, name: &str) {
        {
            let mut inner = self.lock();
            // `get` promotes an existing entry; otherwise track it with a placeholder
            // size until the background pass measures it.
            if inner.cache.get(name).is_none() {
                inner.cache.put(name.to_string(), 0);
            }
            inner.dirty.insert(name.to_string());
            self.set_gauges(&inner);
        }
        self.work.notify_one();
    }

    /// Schedule deferred measurement without promoting or recreating an entry.
    /// A refresh can finish after eviction has already removed its index entry.
    pub fn mark_dirty(&self, name: &str) {
        {
            let mut inner = self.lock();
            if !inner.cache.contains(name) {
                return;
            }
            inner.dirty.insert(name.to_string());
        }
        self.work.notify_one();
    }

    /// On-disk path of a tracked mirror.
    pub fn cache_dir(&self, name: &str) -> PathBuf {
        self.cache_root.join(name)
    }

    /// Current `(total_bytes, mirror_count)` - the values mirrored to the gauges.
    pub fn totals(&self) -> (u64, usize) {
        let inner = self.lock();
        (inner.total, inner.cache.len())
    }

    /// Take the set of mirrors needing (re)measurement, clearing it.
    fn take_dirty(&self) -> Vec<String> {
        self.lock().dirty.drain().collect()
    }

    /// Set a mirror's measured size, adjusting the running total. Called by the
    /// background task after walking the mirror. Uses `peek`/`peek_mut`, which leave
    /// recency untouched - a background measurement is not an access.
    fn set_size(&self, name: &str, size: u64) {
        let mut inner = self.lock();
        let Some(old) = inner.cache.peek(name).copied() else {
            return; // evicted between mark and measure
        };
        inner.total = inner.total - old + size;
        if let Some(v) = inner.cache.peek_mut(name) {
            *v = size;
        }
        self.set_gauges(&inner);
    }

    /// Snapshot entries in least-recently-used order when the total exceeds the
    /// cap. Does not remove them from the index: busy mirrors stay accounted
    /// until eviction actually removes them.
    fn eviction_candidates(&self) -> Vec<String> {
        let inner = self.lock();
        if inner.total <= self.max_bytes {
            return Vec::new();
        }
        inner
            .cache
            .iter()
            .rev()
            .map(|(name, _)| name.clone())
            .collect()
    }

    /// Remove an evicted entry from the index unless a concurrent replacement
    /// has already marked it dirty for remeasurement.
    fn forget_evicted(&self, name: &str) {
        let mut inner = self.lock();
        if !inner.dirty.contains(name)
            && let Some(size) = inner.cache.pop(name)
        {
            inner.total -= size;
            self.set_gauges(&inner);
        }
    }

    /// Drop tracked entries whose on-disk path has vanished, correcting the total
    /// and gauges. The index normally assumes the proxy owns the cache dir and keeps
    /// the total by incremental bookkeeping; this is the one path that tolerates an
    /// out-of-band deletion (an operator removing a mirror by hand), so the gauges do
    /// not drift until the next restart rescans. Runs on a timer, off the request
    /// path; the stat sweep is blocking, so it is done on the blocking pool.
    async fn reconcile_missing(&self) {
        let tracked: Vec<(String, PathBuf)> = {
            let inner = self.lock();
            inner
                .cache
                .iter()
                .map(|(name, _)| (name.clone(), self.cache_dir(name)))
                .collect()
        };
        if tracked.is_empty() {
            return;
        }
        // Treat only a definitive "not found" as gone; a transient stat error must
        // not evict a live entry from the index.
        let missing = tokio::task::spawn_blocking(move || {
            tracked
                .into_iter()
                .filter(|(_, dir)| {
                    matches!(std::fs::symlink_metadata(dir), Err(e) if e.kind() == ErrorKind::NotFound)
                })
                .map(|(name, _)| name)
                .collect::<Vec<_>>()
        })
        .await
        .unwrap_or_default();
        if missing.is_empty() {
            return;
        }
        let mut inner = self.lock();
        for name in missing {
            // An entry re-touched since the snapshot (a concurrent re-clone marks it
            // dirty) is tracked again and pending measurement, so leave it be.
            if inner.dirty.contains(&name) {
                continue;
            }
            if let Some(size) = inner.cache.pop(&name) {
                inner.total -= size;
            }
        }
        self.set_gauges(&inner);
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.state.lock().expect("cache index lock")
    }

    fn set_gauges(&self, inner: &Inner) {
        self.metrics.set_cache_size(inner.total, inner.cache.len());
    }
}

/// Background maintenance task. Measures changed mirrors and evicts the LRU tail
/// whenever the index signals work, periodically reconciles the index against disk
/// to drop out-of-band deletions, and exits cleanly when `shutdown` fires (or its
/// sender drops).
pub async fn run(
    cache: Arc<GitCache>,
    index: Arc<CacheIndex>,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut reconcile = tokio::time::interval(RECONCILE_INTERVAL);
    // A stall must not unleash a burst of catch-up ticks; one resync suffices.
    reconcile.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // The startup scan just read disk, so skip the interval's immediate first tick.
    reconcile.tick().await;
    loop {
        // Run first: covers the startup-over-cap permit and any signal that arrived
        // while the previous pass ran (a stored `notify_one` permit makes the next
        // wait return immediately, so no work is missed).
        let deferred = maintain(&cache, &index).await;
        tokio::select! {
            biased; // prefer shutdown over work/reconcile when several are ready
            _ = shutdown.changed() => break,
            _ = reconcile.tick() => index.reconcile_missing().await,
            _ = index.work.notified() => {}
            _ = tokio::time::sleep(EVICTION_RETRY), if deferred && index.totals().0 > index.max_bytes => {}
        }
    }
    tracing::debug!("cache evictor stopped");
}

/// One maintenance pass: (re)measure changed mirrors, then evict the LRU tail until
/// under the cap. Returns `true` if at least one candidate was skipped because it
/// was busy, signalling [`run`] to schedule a short retry. All disk IO lives here,
/// off the request path.
async fn maintain(cache: &GitCache, index: &CacheIndex) -> bool {
    let dirty = index.take_dirty();
    if !dirty.is_empty() {
        let dirs: Vec<(String, PathBuf)> = dirty
            .into_iter()
            .map(|n| {
                let dir = index.cache_dir(&n);
                (n, dir)
            })
            .collect();
        // The walk is blocking; keep it off the runtime.
        let measured = tokio::task::spawn_blocking(move || {
            dirs.into_iter()
                .map(|(name, dir)| (name, measure(&dir).0))
                .collect::<Vec<_>>()
        })
        .await
        .unwrap_or_default();
        for (name, size) in measured {
            index.set_size(&name, size);
        }
    }

    let mut deferred = false;
    for name in index.eviction_candidates() {
        if index.totals().0 <= index.max_bytes {
            break;
        }
        let dir = index.cache_dir(&name);
        // An LFS object is a single immutable file: a plain unlink is enough (an open
        // reader keeps the inode via POSIX unlink semantics), so it skips the mirror's
        // rename-then-remove dance. A mirror goes through `GitCache::try_evict`, which
        // skips busy slots so one active clone does not stall evicting idle entries.
        let result = if is_lfs_blob(&name) {
            evict_blob(index, &name, tokio::fs::remove_file(&dir)).await
        } else {
            let result = cache.try_evict(&name, &dir).await;
            if matches!(result, Ok(true)) {
                index.forget_evicted(&name);
            }
            result
        };
        match result {
            Ok(true) => {
                index.metrics.record_eviction();
                tracing::info!(entry = %name, "evicted idle cache entry");
            }
            Ok(false) => deferred = true,
            Err(e) => tracing::warn!(entry = %name, error = %e, "evict failed"),
        }
    }
    deferred
}

/// Drop the LFS entry from the index before unlinking so a concurrent download
/// that republishes the same object after unlink retains its accounting.
async fn evict_blob(
    index: &CacheIndex,
    name: &str,
    unlink: impl Future<Output = std::io::Result<()>>,
) -> anyhow::Result<bool> {
    index.forget_evicted(name);
    match unlink.await {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(true),
        Err(error) => Err(error.into()),
    }
}

/// Whether a cache key names an LFS object (under the reserved store dir) rather than
/// a bare mirror. Determines how [`maintain`] removes an evicted entry.
fn is_lfs_blob(name: &str) -> bool {
    name.split('/').next() == Some(crate::repo::LFS_OBJECTS_DIR)
}

/// A mirror found on disk during the startup scan.
struct Scanned {
    name: String,
    size: u64,
    mtime: SystemTime,
}

/// Discover every mirror under the cache root. Mirrors live at arbitrary depth
/// (`resolve` maps `group/team/foo.git` onto nested dirs), so this descends the
/// namespace dirs - via an explicit stack, not recursion - and stops at each mirror
/// root (a dir with a top-level `HEAD` file, the same "initialised mirror" marker
/// `ensure_fresh` uses). Reserved staging/trash dirs are skipped so they never
/// count toward the budget. Startup-only; steady state is the in-memory index. It
/// reads only the namespace dirs here; `measure` reads inside each mirror, so the
/// two never traverse the same directory twice.
fn find_mirrors(cache_root: &Path) -> Vec<Scanned> {
    let mut out = Vec::new();
    let mut stack = vec![cache_root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        if dir.join("HEAD").is_file() {
            let name = rel_name(cache_root, &dir);
            if name.is_empty() {
                continue; // the cache root itself is not a mirror
            }
            let (size, mtime) = measure(&dir);
            out.push(Scanned { name, size, mtime });
            continue; // a mirror's subdirs are not themselves mirrors
        }
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let Ok(ft) = entry.file_type() else { continue };
            if !ft.is_dir() {
                continue;
            }
            let fname = entry.file_name();
            let fname = fname.to_string_lossy();
            if fname.ends_with(crate::repo::INCOMING_SUFFIX)
                || fname.ends_with(crate::repo::EVICTING_SUFFIX)
                || fname == crate::repo::LFS_OBJECTS_DIR
                || fname == crate::repo::CAPABILITIES_DIR
            {
                continue; // reserved internal dirs are not mirrors
            }
            stack.push(entry.path());
        }
    }
    out
}

/// Discover every cached LFS object under the reserved store (`<root>/.__lfs__/<shard>/
/// <oid>`, two levels deep). Each object is one immutable file whose size is known
/// from its metadata, so - unlike a mirror - it needs no later re-measurement. The
/// in-flight-download subdir is skipped. Startup-only; steady state uses `record_blob`.
fn find_lfs_blobs(cache_root: &Path) -> Vec<Scanned> {
    let mut out = Vec::new();
    let lfs_root = cache_root.join(crate::repo::LFS_OBJECTS_DIR);
    let Ok(shards) = std::fs::read_dir(&lfs_root) else {
        return out; // no LFS store yet
    };
    for shard in shards.flatten() {
        let Ok(ft) = shard.file_type() else { continue };
        if !ft.is_dir() || shard.file_name().to_string_lossy() == crate::lfs::INCOMING_DIR {
            continue;
        }
        let shard_name = shard.file_name().to_string_lossy().into_owned();
        let Ok(objects) = std::fs::read_dir(shard.path()) else {
            continue;
        };
        for object in objects.flatten() {
            let Ok(md) = object.metadata() else { continue };
            if !md.is_file() {
                continue;
            }
            let oid = object.file_name().to_string_lossy().into_owned();
            out.push(Scanned {
                name: format!("{}/{shard_name}/{oid}", crate::repo::LFS_OBJECTS_DIR),
                size: md.len(),
                mtime: md.modified().unwrap_or(SystemTime::UNIX_EPOCH),
            });
        }
    }
    out
}

/// A mirror's cache-key name: its path relative to the root, `/`-joined so it
/// matches the key `resolve` produces regardless of the platform separator.
fn rel_name(root: &Path, dir: &Path) -> String {
    dir.strip_prefix(root)
        .unwrap_or(dir)
        .components()
        .map(|c| c.as_os_str().to_string_lossy())
        .collect::<Vec<_>>()
        .join("/")
}

/// Total byte size of a mirror and the newest mtime among its files. Reused for the
/// startup scan and the background size refresh. A bare mirror is a handful of
/// (mostly packed) files, so the walk cost tracks file count, not bytes.
pub(crate) fn measure(dir: &Path) -> (u64, SystemTime) {
    let mut size = 0u64;
    let mut mtime = SystemTime::UNIX_EPOCH;
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&d) else {
            continue;
        };
        for entry in entries.flatten() {
            let Ok(md) = entry.metadata() else { continue };
            if md.is_dir() {
                stack.push(entry.path());
            } else {
                size += md.len();
                if let Ok(mt) = md.modified()
                    && mt > mtime
                {
                    mtime = mt;
                }
            }
        }
    }
    (size, mtime)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use std::time::Duration;

    use tokio::sync::watch;

    use crate::git::GitCache;
    use crate::test_util::test_git_config;
    #[cfg(unix)]
    use crate::test_util::write_test_script;

    #[cfg(unix)]
    #[tokio::test]
    async fn refresh_growth_updates_totals_and_metrics_without_lru_promotion() {
        let tmp = tempfile::tempdir().unwrap();
        let (cache, idx, repo) = refresh_growth_fixture(
            tmp.path(),
            u64::MAX,
            "printf '%01024d' 0 > objects/pack.data\n",
        );
        let handle = cache.start_refresh().unwrap();
        cache.ensure_fresh(&repo, false, b"", None).await.unwrap();
        idx.touch("b.git");
        let before = idx.totals().0;
        cache
            .refresh_repo(
                &repo,
                tokio::time::Instant::now() + Duration::from_secs(3600),
            )
            .await;
        tokio::time::timeout(Duration::from_secs(5), idx.work.notified())
            .await
            .unwrap();
        assert_eq!(idx.lock().cache.peek_lru().unwrap().0, "a.git");
        maintain(&cache, &idx).await;
        let actual = measure(&repo.cache_dir).0 + measure(&tmp.path().join("b.git")).0;
        assert!(actual > before);
        assert_eq!(idx.totals(), (actual, 2));
        assert!(
            idx.metrics
                .gather()
                .contains(&format!("gitcacheproxy_cache_bytes {actual}\n"))
        );
        assert_eq!(idx.lock().cache.peek_lru().unwrap().0, "a.git");
        cache.ensure_fresh(&repo, true, b"", None).await.unwrap();
        assert!(
            idx.take_dirty().is_empty(),
            "a TTL hit must not schedule measurement"
        );
        cache.shutdown();
        handle.await.unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn refresh_only_growth_enforces_the_cap_and_evicts_the_same_lru() {
        let tmp = tempfile::tempdir().unwrap();
        let (cache, idx, repo) =
            refresh_growth_fixture(tmp.path(), 256, "printf '%01024d' 0 > objects/pack.data\n");
        let handle = cache.start_refresh().unwrap();
        cache.ensure_fresh(&repo, false, b"", None).await.unwrap();
        idx.touch("b.git");
        cache
            .refresh_repo(
                &repo,
                tokio::time::Instant::now() + Duration::from_secs(3600),
            )
            .await;
        assert_eq!(idx.lock().cache.peek_lru().unwrap().0, "a.git");
        maintain(&cache, &idx).await;
        assert!(!repo.cache_dir.exists());
        let remaining = measure(&tmp.path().join("b.git")).0;
        assert_eq!(idx.totals(), (remaining, 1));
        let metrics = idx.metrics.gather();
        assert!(metrics.contains(&format!("gitcacheproxy_cache_bytes {remaining}\n")));
        assert!(metrics.contains("gitcacheproxy_evictions_total 1\n"));
        assert!(remaining <= 256);
        cache.shutdown();
        handle.await.unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn eviction_after_victim_selection_preempts_refresh_without_resurrecting_entry() {
        use tokio::io::AsyncReadExt;
        let tmp = tempfile::tempdir().unwrap();
        let (cache, idx, repo) =
            refresh_growth_fixture(tmp.path(), 256, "printf x > started\nexec sleep 30\n");
        assert!(
            std::process::Command::new("mkfifo")
                .arg(repo.cache_dir.join("started"))
                .status()
                .unwrap()
                .success()
        );
        let handle = cache.start_refresh().unwrap();
        cache.ensure_fresh(&repo, false, b"", None).await.unwrap();
        idx.touch("b.git");
        let refresh = cache.refresh_repo(
            &repo,
            tokio::time::Instant::now() + Duration::from_secs(3600),
        );
        tokio::pin!(refresh);
        let select_victim = async {
            tokio::fs::File::open(repo.cache_dir.join("started"))
                .await
                .unwrap()
                .read_exact(&mut [0])
                .await
                .unwrap();
            idx.set_size("a.git", 1024);
            let victims = idx.eviction_candidates();
            assert_eq!(victims[0], "a.git");
            idx.forget_evicted("a.git");
            // The eviction cancels the running refresh instead of waiting it out.
            tokio::time::timeout(
                Duration::from_secs(5),
                cache.evict(&repo.name, &repo.cache_dir),
            )
            .await
            .unwrap()
            .unwrap();
        };
        tokio::join!(refresh, select_victim);
        assert!(!repo.cache_dir.exists());
        assert!(!idx.lock().cache.contains("a.git"));
        assert!(idx.take_dirty().is_empty());
        let before = idx.totals();
        idx.set_size("a.git", 9999);
        idx.mark_dirty("a.git");
        assert_eq!(idx.totals(), before);
        assert!(idx.take_dirty().is_empty());
        cache.shutdown();
        handle.await.unwrap();
    }

    #[test]
    fn size_accounting_tracks_the_total() {
        let tmp = tempfile::tempdir().unwrap();
        let idx = CacheIndex::new(tmp.path().to_path_buf(), u64::MAX, Arc::new(Metrics::new()));
        idx.mark_changed("a"); // placeholder, size 0
        idx.set_size("a", 100);
        idx.mark_changed("b");
        idx.set_size("b", 50);
        assert_eq!(idx.totals(), (150, 2));
        idx.set_size("a", 200); // re-measure in place, not a new entry
        assert_eq!(idx.totals(), (250, 2));
    }

    #[test]
    fn victims_pop_oldest_first_until_under_cap() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let now = SystemTime::now();
        make_mirror(
            &root.join("old.git"),
            4096,
            Some(now - Duration::from_secs(120)),
        );
        make_mirror(
            &root.join("mid.git"),
            4096,
            Some(now - Duration::from_secs(60)),
        );
        make_mirror(&root.join("new.git"), 4096, Some(now));

        // Each mirror is ~4 KiB; a 6000-byte cap leaves room for one, so the two
        // oldest are popped, oldest first.
        let idx = CacheIndex::new(root.to_path_buf(), 6000, Arc::new(Metrics::new()));
        let names = idx.eviction_candidates();
        assert_eq!(names, vec!["old.git", "mid.git", "new.git"]);
        assert_eq!(idx.totals().1, 3); // selection does not remove entries
        idx.forget_evicted("old.git");
        idx.forget_evicted("mid.git");
        assert_eq!(idx.totals().1, 1); // one mirror left in the index
    }

    #[test]
    fn touch_promotes_and_spares_from_eviction() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let now = SystemTime::now();
        make_mirror(
            &root.join("old.git"),
            4096,
            Some(now - Duration::from_secs(120)),
        );
        make_mirror(
            &root.join("mid.git"),
            4096,
            Some(now - Duration::from_secs(60)),
        );
        make_mirror(&root.join("new.git"), 4096, Some(now));

        let idx = CacheIndex::new(root.to_path_buf(), 6000, Arc::new(Metrics::new()));
        idx.touch("old.git"); // now the most-recently-used, must be spared
        let names = idx.eviction_candidates();
        assert_eq!(names, vec!["mid.git", "new.git", "old.git"]);
    }

    #[tokio::test]
    async fn maintain_measures_then_evicts_on_disk() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        // Empty index, tiny cap; a single mirror appears on disk and is flagged.
        make_mirror(&root.join("big.git"), 8192, None);

        let metrics = Arc::new(Metrics::new());
        let idx = CacheIndex::new(root.to_path_buf(), 4096, metrics.clone());
        let cache = GitCache::new(test_git_config(), metrics.clone(), Some(idx.clone()));
        idx.mark_changed("big.git"); // request path would do this after a clone

        maintain(&cache, &idx).await; // measures big.git (>cap) then evicts it

        assert!(
            !root.join("big.git").exists(),
            "over-cap mirror should be evicted"
        );
        assert_eq!(idx.totals(), (0, 0));
        assert!(metrics.gather().contains("gitcacheproxy_evictions_total 1"));
    }

    #[tokio::test]
    async fn run_evicts_over_cap_then_stops_on_shutdown() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let now = SystemTime::now();
        make_mirror(
            &root.join("old.git"),
            4096,
            Some(now - Duration::from_secs(120)),
        );
        make_mirror(&root.join("new.git"), 4096, None);

        let metrics = Arc::new(Metrics::new());
        let idx = CacheIndex::new(root.to_path_buf(), 6000, metrics.clone()); // over cap
        let cache = Arc::new(GitCache::new(
            test_git_config(),
            metrics.clone(),
            Some(idx.clone()),
        ));

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let handle = tokio::spawn(run(cache, idx.clone(), shutdown_rx));
        // `run` drains once before its first `select`, so the eviction completes
        // before the task can observe shutdown; awaiting the handle after signalling
        // guarantees the drain ran and the loop exited cleanly.
        shutdown_tx.send(true).unwrap();
        handle.await.unwrap();

        assert!(!root.join("old.git").exists(), "oldest mirror evicted");
        assert!(root.join("new.git").exists(), "newest mirror kept");
        assert!(metrics.gather().contains("gitcacheproxy_evictions_total 1"));
    }

    #[test]
    fn set_size_ignores_an_untracked_mirror() {
        let tmp = tempfile::tempdir().unwrap();
        let idx = CacheIndex::new(tmp.path().to_path_buf(), u64::MAX, Arc::new(Metrics::new()));
        // No entry for this name (e.g. evicted between mark and measure): no-op.
        idx.set_size("never-tracked", 999);
        assert_eq!(idx.totals(), (0, 0));
    }

    #[test]
    fn scan_skips_stray_files_and_reserved_dirs() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        make_mirror(&root.join("good.git"), 1024, None);
        // A non-directory entry at the root must be ignored by the walk.
        std::fs::write(root.join("stray.txt"), b"x").unwrap();
        // Template repos for cold v2 capability advertisements are not mirrors.
        make_mirror(
            &root.join(crate::repo::CAPABILITIES_DIR).join("sha1"),
            128,
            None,
        );
        // Crashed clone/eviction leftovers must not be scanned as mirrors.
        make_mirror(
            &root.join(format!("wip.git{}", crate::repo::INCOMING_SUFFIX)),
            1024,
            None,
        );
        make_mirror(
            &root.join(format!("gone.git{}", crate::repo::EVICTING_SUFFIX)),
            1024,
            None,
        );

        let idx = CacheIndex::new(root.to_path_buf(), u64::MAX, Arc::new(Metrics::new()));
        assert_eq!(idx.totals().1, 1, "only the real mirror is tracked");
    }

    #[tokio::test]
    async fn evict_is_a_noop_when_the_mirror_is_already_gone() {
        let tmp = tempfile::tempdir().unwrap();
        let cache = GitCache::new(test_git_config(), Arc::new(Metrics::new()), None);
        // No `HEAD` at this path, so `evict` returns early without touching disk.
        let dir = tmp.path().join("absent.git");
        cache.evict("absent.git", &dir).await.unwrap();
        assert!(!dir.exists());
    }

    #[test]
    fn record_blob_tracks_exact_size_in_place() {
        let tmp = tempfile::tempdir().unwrap();
        let idx = CacheIndex::new(tmp.path().to_path_buf(), u64::MAX, Arc::new(Metrics::new()));
        let key = format!("{}/ab/oid", crate::repo::LFS_OBJECTS_DIR);
        idx.record_blob(&key, 500);
        assert_eq!(idx.totals(), (500, 1));
        // Re-storing the same oid updates its size rather than double-counting.
        idx.record_blob(&key, 700);
        assert_eq!(idx.totals(), (700, 1));
    }

    #[tokio::test]
    async fn lfs_blobs_are_scanned_at_startup_and_evicted_over_cap() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        // A cached LFS object on disk under the reserved store, sharded by oid[..2].
        let oid = format!("ab{}", "c".repeat(62));
        let blob = root
            .join(crate::repo::LFS_OBJECTS_DIR)
            .join("ab")
            .join(&oid);
        std::fs::create_dir_all(blob.parent().unwrap()).unwrap();
        // A stray file in the in-flight-download dir must be ignored by the scan.
        let incoming = root
            .join(crate::repo::LFS_OBJECTS_DIR)
            .join(crate::lfs::INCOMING_DIR);
        std::fs::create_dir_all(&incoming).unwrap();
        write_file(&incoming.join("half"), &[b'x'; 10], None);
        write_file(&blob, &vec![b'x'; 4096], None);

        let metrics = Arc::new(Metrics::new());
        // Cap below the blob: the startup scan tracks it, then it is over cap.
        let idx = CacheIndex::new(root.to_path_buf(), 1000, metrics.clone());
        assert_eq!(
            idx.totals(),
            (4096, 1),
            "only the blob is tracked, not the in-flight file"
        );

        let cache = GitCache::new(test_git_config(), metrics.clone(), Some(idx.clone()));
        maintain(&cache, &idx).await; // over cap -> the blob file is unlinked
        assert!(!blob.exists(), "over-cap LFS blob should be evicted");
        assert_eq!(idx.totals(), (0, 0));
        assert!(metrics.gather().contains("gitcacheproxy_evictions_total 1"));
    }

    #[tokio::test]
    async fn reconcile_drops_mirrors_deleted_out_of_band() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        make_mirror(&root.join("keep.git"), 1000, None);
        make_mirror(&root.join("gone.git"), 2000, None);
        let metrics = Arc::new(Metrics::new());
        let idx = CacheIndex::new(root.to_path_buf(), u64::MAX, metrics.clone());
        let (before, count) = idx.totals();
        assert_eq!(count, 2);

        // An operator deletes a mirror by hand; nothing signals the index.
        std::fs::remove_dir_all(root.join("gone.git")).unwrap();
        assert_eq!(idx.totals(), (before, 2), "index is stale until reconcile");

        idx.reconcile_missing().await;
        // HEAD (21 bytes) + the 1000-byte pack file.
        assert_eq!(
            idx.totals(),
            (1021, 1),
            "the vanished mirror is dropped and the total corrected"
        );
        assert!(metrics.gather().contains("gitcacheproxy_cache_mirrors 1"));
    }

    #[tokio::test]
    async fn reconcile_is_a_noop_when_nothing_is_missing() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        // An empty index returns before any disk work.
        let empty = CacheIndex::new(root.to_path_buf(), u64::MAX, Arc::new(Metrics::new()));
        empty.reconcile_missing().await;
        assert_eq!(empty.totals(), (0, 0));

        // A populated index whose mirrors all still exist drops nothing.
        make_mirror(&root.join("present.git"), 100, None);
        let idx = CacheIndex::new(root.to_path_buf(), u64::MAX, Arc::new(Metrics::new()));
        let before = idx.totals();
        idx.reconcile_missing().await;
        assert_eq!(idx.totals(), before, "present mirrors are left tracked");
    }

    #[tokio::test]
    async fn reconcile_keeps_a_dirty_entry_pending_measurement() {
        let tmp = tempfile::tempdir().unwrap();
        let idx = CacheIndex::new(tmp.path().to_path_buf(), u64::MAX, Arc::new(Metrics::new()));
        // Tracked and dirty but not yet on disk: a mirror deleted and re-cloned,
        // re-tracked before the reclone has finished writing its dir. Reconcile must
        // not drop it out from under the pending measurement.
        idx.mark_changed("recloning.git");
        idx.reconcile_missing().await;
        assert_eq!(idx.totals(), (0, 1));
    }

    #[tokio::test]
    async fn lfs_republication_between_unlink_and_return_keeps_new_accounting() {
        let tmp = tempfile::tempdir().unwrap();
        let index = CacheIndex::new(tmp.path().to_path_buf(), 1, Arc::new(Metrics::new()));
        let key = format!("{}/ab/ab{}", crate::repo::LFS_OBJECTS_DIR, "c".repeat(62));
        let path = index.cache_dir(&key);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, b"same immutable object").unwrap();
        index.record_blob(&key, 21);
        assert!(
            evict_blob(&index, &key, async {
                assert_eq!(index.totals(), (0, 0));
                tokio::fs::remove_file(&path).await?;
                let incoming = tmp.path().join("incoming");
                tokio::fs::write(&incoming, b"same immutable object").await?;
                tokio::fs::rename(incoming, &path).await?;
                index.record_blob(&key, 21);
                Ok(())
            })
            .await
            .unwrap()
        );
        assert_eq!(index.totals(), (21, 1));
        assert!(path.exists());
    }

    #[tokio::test]
    async fn lfs_unlink_failure_drops_entry_from_index() {
        let tmp = tempfile::tempdir().unwrap();
        let index = CacheIndex::new(tmp.path().to_path_buf(), 1, Arc::new(Metrics::new()));
        let key = "blob";
        index.record_blob(key, 21);
        assert!(
            evict_blob(&index, key, async {
                Err(std::io::Error::from(ErrorKind::PermissionDenied))
            })
            .await
            .is_err()
        );
        assert_eq!(index.totals(), (0, 0));

        index.record_blob(key, 21);
        assert!(
            evict_blob(&index, key, async {
                Err(std::io::Error::from(ErrorKind::NotFound))
            })
            .await
            .unwrap()
        );
        assert_eq!(index.totals(), (0, 0));
    }

    #[tokio::test(start_paused = true)]
    async fn busy_mirror_stays_accounted_does_not_block_other_evictions_and_retries() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let repo = crate::repo::resolve("a.git", "https://example.com", root).unwrap();
        make_mirror(&repo.cache_dir, 4096, None);
        let other = root.join("b.git");
        make_mirror(&other, 4096, None);
        let blob = root
            .join(crate::repo::LFS_OBJECTS_DIR)
            .join("ab")
            .join(format!("ab{}", "c".repeat(62)));
        std::fs::create_dir_all(blob.parent().unwrap()).unwrap();
        write_file(&blob, b"cached LFS object", None);

        let metrics = Arc::new(Metrics::new());
        let idx = CacheIndex::new(root.to_path_buf(), 1, metrics.clone());
        let cache = Arc::new(GitCache::new(test_git_config(), metrics, Some(idx.clone())));
        let (_, lease) = cache
            .ensure_fresh_leased(&repo, crate::git::PrepareMode::UploadPack, b"", None)
            .await
            .unwrap();
        // Promote the idle entries so `a.git` sits at the LRU tail.
        idx.touch("b.git");
        idx.touch(blob.strip_prefix(root).unwrap().to_str().unwrap());

        assert!(maintain(&cache, &idx).await);
        assert!(repo.cache_dir.exists());
        assert!(!other.exists());
        assert!(!blob.exists());
        assert_eq!(idx.totals(), (measure(&repo.cache_dir).0, 1));

        let (tx, rx) = watch::channel(false);
        let handle = tokio::spawn(run(cache, idx.clone(), rx));
        tokio::time::sleep(EVICTION_RETRY).await;
        assert!(repo.cache_dir.exists());
        drop(lease);
        tokio::time::timeout(Duration::from_secs(5), async {
            while idx.totals().1 != 0 {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .unwrap();
        assert!(!repo.cache_dir.exists());
        tx.send(true).unwrap();
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn rename_error_does_not_mark_pass_deferred() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let mirror = root.join("a.git");
        make_mirror(&mirror, 4096, None);
        // A regular file at the eviction trash path makes `clean_staging` fail.
        let trash = root.join(format!("a.git{}", crate::repo::EVICTING_SUFFIX));
        std::fs::write(&trash, b"blocker").unwrap();

        let metrics = Arc::new(Metrics::new());
        let idx = CacheIndex::new(root.to_path_buf(), 1, metrics.clone());
        let cache = GitCache::new(test_git_config(), metrics, Some(idx.clone()));
        assert!(
            !maintain(&cache, &idx).await,
            "an IO error must not schedule a 1s busy-retry loop"
        );
        assert!(mirror.exists());
        assert_eq!(idx.totals().1, 1);
    }

    #[cfg(unix)]
    fn refresh_growth_fixture(
        root: &Path,
        cap: u64,
        script: &str,
    ) -> (GitCache, Arc<CacheIndex>, crate::repo::RepoRef) {
        use std::os::unix::fs::PermissionsExt;
        make_mirror(&root.join("a.git"), 10, None);
        make_mirror(&root.join("b.git"), 10, None);
        let binary = root.join("git-wrapper");
        write_test_script(&binary, &format!("#!/bin/sh\n{script}"));
        std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o755)).unwrap();
        let metrics = Arc::new(Metrics::new());
        let idx = CacheIndex::new(root.to_path_buf(), cap, metrics.clone());
        let mut cfg = test_git_config();
        cfg.git_binary = binary.to_str().unwrap().into();
        cfg.refresh = Some(crate::git::RefreshConfig {
            interval: Duration::from_secs(3600),
            active_window: Duration::from_secs(604800),
            concurrency: 1,
        });
        let cache = GitCache::new(cfg, metrics, Some(idx.clone()));
        let repo = crate::repo::resolve("a.git", "https://example.com", root).unwrap();
        (cache, idx, repo)
    }

    /// A fake bare mirror: `HEAD` plus a data file summing to at least `data_bytes`.
    /// When `mtime` is set, both files are stamped with it so the mirror's last-used
    /// signal is deterministic.
    fn make_mirror(dir: &Path, data_bytes: usize, mtime: Option<SystemTime>) {
        std::fs::create_dir_all(dir.join("objects")).unwrap();
        write_file(&dir.join("HEAD"), b"ref: refs/heads/main\n", mtime);
        write_file(
            &dir.join("objects/pack.data"),
            &vec![b'x'; data_bytes],
            mtime,
        );
    }

    fn write_file(path: &Path, bytes: &[u8], mtime: Option<SystemTime>) {
        let mut f = std::fs::File::create(path).unwrap();
        f.write_all(bytes).unwrap();
        if let Some(t) = mtime {
            f.set_modified(t).unwrap();
        }
    }
}
