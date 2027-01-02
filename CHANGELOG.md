# Changelog

All notable changes are documented here. This file is managed by
[knope](https://knope.tech/) from the Conventional Commits on `main`; do not edit it by
hand.
## 0.3.6 (2027-01-02)

### Features

- serve cached batches on upstream error

## 0.3.5 (2026-12-14)

### Features

- observe pack start and enable multi reuse
- add opt-in background mirror indexing
- add opt-in mirror refspec exclusion

## 0.3.4 (2026-12-14)

### Features

- serve cold v2 info/refs without cloning

## 0.3.3 (2026-12-14)

### Features

- add mirror read leases for eviction safety
- decouple v2 ref discovery and object fetch

## 0.3.2 (2026-12-12)

### Fixes

- bump alpine from 3.24 to 3.25

## 0.3.1 (2026-12-08)

### Fixes

- upgrade alpine packages in runtime stage

## 0.3.0 (2026-11-26)

### Breaking Changes

- upstream_ops_total{result="error"} now counts only
upstream failures, not cancelled operations.

### Features

- log upstream failures with stderr

### Fixes

- skip cancelled upstream ops

## 0.2.16 (2026-11-24)

### Fixes

- run the proxy under tini to reap orphans

## 0.2.15 (2026-11-24)

### Fixes

- bump url to 2.5.9 to address RUSTSEC-2026-0592

## 0.2.14 (2026-11-21)

### Features

- refresh recently used mirrors in the background
- count background refresh results

## 0.2.13 (2026-11-16)

### Fixes

- drain upload-pack stdout while writing
- stop inheriting stdin in git commands
- report update-ref status on early exit

## 0.2.12 (2026-11-16)

### Features

- bound and cancel upstream operations

## 0.2.11 (2026-11-14)

### Fixes

- fetch from the configured upstream URL

## 0.2.10 (2026-11-08)

### Features

- add the --upstream-credential mode
- fetch upstream with the request's own credential
- map upstream auth failure to 401
- seal the client credential into grants
- expose --upstream-credential

## 0.2.9 (2026-11-08)

### Features

- validate each credential upstream
- sign per-object download grants
- add the custom validation endpoint
- expose per-request token validation
- count token auth and cache hits

## 0.2.8 (2026-10-31)

### Features

- expose cache cap and TTL gauges
- count info/refs cache outcomes

### Fixes

- heal index after out-of-band deletes

## 0.2.7 (2026-10-31)

### Fixes

- bump quinn-proto and chacha20

## 0.2.6 (2026-10-17)

### Features

- add pack.threads and pack.windowMemory options

## 0.2.5 (2026-10-17)

### Features

- cap concurrent upload-pack processes

## 0.2.4 (2026-10-17)

### Fixes

- start the fetch TTL when the fetch starts

## 0.2.3 (2026-10-17)

### Fixes

- bump rustls to 0.23.46

## 0.2.2 (2026-10-14)

### Fixes

- drain cat-file output while writing queries

## 0.2.1 (2026-10-14)

### Fixes

- kill upload-pack when the client disconnects

## 0.2.0 (2026-10-13)

### Breaking Changes

- a cache volume written by an older, root-running
release is not writable by UID 10001, and /readyz returns 503 until it
is chowned to 10001:10001. On Kubernetes the chart's fsGroup does this.

### Features

- run the image as a non-root user

## 0.1.15 (2026-10-10)

### Features

- serve want-by-sha for unadvertised refs

## 0.1.14 (2026-10-10)

### Fixes

- move the runtime base to alpine 3.24

## 0.1.13 (2026-09-16)

### Fixes

- retry transient upstream clone and fetch failures
- update rustls to fix RUSTSEC-2026-0285

## 0.1.12 (2026-09-11)

### Fixes

- ensure clients can get partial clones

## 0.1.11 (2026-09-01)

### Features

- bound upstream git memory to avoid OOM

## 0.1.10 (2026-08-24)

### Features

- cache git-LFS objects via batch proxy

## 0.1.9 (2026-08-21)

### Features

- add a Helm chart for Kubernetes deployment

## 0.1.8 (2026-08-20)

### Features

- add per-repo fetch/serve latency histograms

## 0.1.7 (2026-08-17)

### Features

- add LRU disk eviction of idle mirrors

## 0.1.6 (2026-08-11)

### Fixes

- exempt probes and metrics from request limit
- avoid staging-dir aliasing when cloning a mirror

## 0.1.5 (2026-08-10)

### Fixes

- enforce body cap on uncompressed requests

## 0.1.4 (2026-08-07)

### Features

- cap concurrent requests

### Fixes

- cap decoded upload-pack request body
- label metrics with repo only on success
- compare serve token in constant time

## 0.1.3 (2026-08-06)

### Features

- add repo label to request metrics

## 0.1.2 (2026-08-06)

### Fixes

- decode gzip-encoded upload-pack request bodies

## 0.1.1 (2026-08-06)

### Features

- add per-repo metrics, structured logging, and graceful shutdown

### Fixes

- read the published version from Cargo.toml, not git tag
