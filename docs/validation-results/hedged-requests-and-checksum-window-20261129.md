# s3tl 1.7: hedged requests, checksum HEADs under the window (2026-11-29)

An evaluation of 1.6.1 against the product's main line — fast listing and
diffing at scale, with no flags, adapting to the endpoint — found the
largest remaining gap in tail latency: a few requests an endpoint serves
seconds late set the length of a whole run. A review of 1.6.1 also found
`diff --compare checksum` ignoring `-c` and mishandling refused HEADs.

Everything was measured on 127.0.0.1 against a Go ListObjectsV2 mock (1,000
keys a page, pre-generated keys, 4 vCPU shared with s3tl), rebuilt for this
release with the scenarios of the 1.6.0 note: `limited` (1,000 requests/s,
then 503 SlowDown), `saturated` (32 in service, the rest queued), `jitter`
(30 ms plus 0-170 ms), `slow tail` (a share of requests 6 s late), otherwise
the stated latency. No cloud endpoint was contacted. Absolute times differ
from the 1.6.0 note (another machine); compare the columns of one table.

## Findings (1.6.1)

| Finding | Evidence |
|---|---|
| Tail latency set the run's length | 1M keys at 30 ms: 0.8-1.1 s; with 1% of requests 6 s late (5-8 of them in a run), 7.9-8.3 s. Runtime splits hand a stuck segment's rest to children, but not the slow page itself, and children hit slow pages too. No request was ever sent twice. |
| Startup discovery waited out a slow probe | A slow probe held its discovery round to the probe deadline (at least 1 s) while the listing ran as one segment. |
| `--compare checksum` ignored `-c` | 32 HeadObject requests a side whatever `-c` said (`-c 4`: 64 in flight), outside the request window: a throttled HEAD did not slow the side, and throughput was capped at 32 pairs a round trip (20,000 pairs at 100 ms: 65 s). |
| One refused object failed a checksum diff; expired credentials passed | 1.6.1 failed the diff on a bare 403 for one object (an ACL, a policy on a prefix), and read a bare 400 (expired token) as "cannot settle" for every pair left, exiting 0. |
| `--versions` edge cases | Runtime split probes sized ranges in keys against pages counted in versions; two version markers alternating within a key looped forever. |

## Changes

- **Hedged requests** (`src/hedge.rs`): a listing page or probe still
  unanswered past the side's hedge delay — the larger of four median and two
  90th-percentile recent page latencies, at least 100 ms — is sent again;
  the first answer is used, at most two hedges a request. No hedge while the
  window shrank in the last 20 median latencies (at least 1 s); a hedge
  takes only a free slot; hedges stay within 4 + 5% of the side's requests.
  A request sent before latencies were known re-checks every 100 ms.
  `stats.hedged`, trace `"hedged": true`.
- **Checksum HEADs** take a slot of their side's window (`-c` bounds them,
  throttling shrinks the side), with the per-batch future cap raised to the
  window ceiling. A bare 400/403 is checked with one `max-keys=1` listing of
  the side (cached 2 s): a setup error from it fails the run with its code;
  otherwise the pair stays unverified and a warning counts such objects.
- `--versions`: split sizing in keys per page; a version marker handed out
  twice for one key fails the attempt.

Developing hedging, each measured on the slow-tail scenarios:

- One hedge per page, decided at send time: medians 2.1-2.2 s, but one run
  in four still took 6-7 s — a hedge landing on a slow request itself (about
  30 hedges a run at 1% slow), and pages sent in the first round, before any
  latency was known, never hedged.
- Up to two hedges, and re-checking pages sent cold: medians 2.1 s, one run
  in 28 at 7.4 s — discovery waiting out slow probes (1.08 s with the
  listing at one segment).
- Probes hedged too: medians 1.4-1.5 s, but 2 runs in 21 at 6.6 s — probe
  hedges spent the budget at startup and a page that found it spent stopped
  hedging for good.
- Budget re-checked, probes counted at a third: no outlier in 18 runs (worst
  2.6 s, was 6.7 s). This is what ships.

Tried and dropped: **skipping refinement probes while the endpoint pushes
back** (flat-run and tail bisection under found structure, runtime split
probes; checked once the probe has its slot, not when queued). On `limited,
1M 20 dirs` it cut requests from 2,568 to 1,371 but not time (2.03 s
either way): without the probes the run had 21 segments, at an average
concurrency of 20.5, below the rate the endpoint would serve. Probes cost
1.6.1 the request budget; skipping them cost the segments. Reverted.

## Benchmark (1.6.1 vs 1.7.0)

Median of three runs, the two binaries alternating per scenario; seconds.
Requests are those the mock received (probes, hedges and rejected ones
included); `hedged` is 1.7.0's `stats.hedged`.

| Scenario | 1.6.1 s | 1.7.0 s | Speed-up | 1.6.1 requests | 1.7.0 requests | hedged |
|---|---:|---:|---:|---:|---:|---:|
| limited 1000 req/s, 1M flat | 1.52 | 1.52 | 1.00x | 1410 | 1444 | 0 |
| limited, 1M 20 dirs | 2.19 | 2.16 | 1.01x | 2668 | 2713 | 0 |
| limited, 1M flat, -c 256 | 1.42 | 1.40 | 1.01x | 1668 | 1666 | 0 |
| saturated (32), 1M flat | 1.57 | 1.55 | 1.01x | 1336 | 1331 | 0 |
| saturated, 1M 20 dirs | 1.81 | 1.88 | 0.96x | 1587 | 1718 | 13 |
| jitter 30-200 ms, 1M flat | 1.97 | 2.16 | 0.91x | 1408 | 1430 | 18 |
| jitter, 1M 20 dirs | 1.93 | 1.98 | 0.97x | 1806 | 1775 | 0 |
| 30 ms, 100k flat | 0.39 | 0.40 | 0.97x | 261 | 261 | 0 |
| 30 ms, 1M flat | 1.15 | 1.19 | 0.97x | 1313 | 1338 | 9 |
| 30 ms, 1M 20 dirs | 1.11 | 1.16 | 0.96x | 1623 | 1589 | 7 |
| 30 ms, 1M 20 dirs, -c 16 | 2.97 | 2.75 | 1.08x | 1385 | 1329 | 0 |
| 30 ms, 5M flat | 3.76 | 3.75 | 1.00x | 5567 | 5584 | 2 |
| 30 ms, 5M 5000 dirs | 5.08 | 5.08 | 1.00x | 6468 | 6353 | 1 |
| 200 ms, 1M flat | 2.56 | 2.58 | 0.99x | 1491 | 1485 | 0 |
| 200 ms, 5M flat | 5.60 | 5.57 | 1.01x | 6093 | 5990 | 86 |
| 0 ms, 5M flat, -c 64 | 3.23 | 3.34 | 0.97x | 5335 | 5348 | 15 |
| **slow tail 1%x6s, 1M flat** | 7.88 | 1.43 | **5.51x** | 1318 | 1349 | 38 |
| **slow tail, 1M 20 dirs** | 8.32 | 1.40 | **5.94x** | 1746 | 1614 | 29 |
| **slow tail, 1M flat, -c 32** | 8.11 | 1.84 | **4.41x** | 1103 | 1118 | 9 |
| **slow tail 0.1%x6s, 5M flat** | 9.29 | 3.80 | **2.44x** | 5594 | 5608 | 27 |
| 30 ms, diff 1M 20 dirs | 1.73 | 1.70 | 1.02x | 2886 | 2908 | 1 |
| diff, right side limited | 2.18 | 2.10 | 1.04x | 3331 | 3427 | 1 |
| 200 ms, diff 1M flat | 4.46 | 4.47 | 1.00x | 2386 | 2385 | 0 |
| 30 ms, diff 5M flat | 8.59 | 9.18 | 0.94x | 11047 | 10982 | 6 |
| **slow tail, diff 1M flat** | 8.05 | 2.02 | **3.99x** | 2426 | 2419 | 33 |

Rows below 0.97x, re-measured at seven runs each (alternating), median /
mean:

| Scenario | 1.6.1 | 1.7.0 |
|---|---|---|
| jitter 30-200 ms, 1M flat | 1.92 / 1.97 | 1.96 / 2.01 |
| 30 ms, diff 5M flat | 9.09 / 9.27 | 9.19 / 9.24 |
| saturated, 1M 20 dirs | 1.92 / 1.88 | 1.85 / 1.85 |
| 0 ms, 5M flat, -c 64 | 3.58 / 3.57 | 3.64 / 3.61 |

Within run-to-run noise (single runs spread 10-20% here). Hedges outside the
slow-tail rows are 0-1.4% of requests; the window caps them, and none is
sent while an endpoint throttles (`limited` rows: 0).

`diff --compare checksum`, same-size keys whose ETags differ on two Go mocks
(HeadObject answers equal checksums after the stated latency):

| Pairs | Latency | `-c` | 1.6.1 s | 1.7.0 s | Peak HEADs a side, 1.6.1 / 1.7.0 |
|---|---|---|---:|---:|---|
| 20,000 | 20 ms | — | 13.94 | 5.50 | 32 / 100-140 |
| 20,000 | 100 ms | — | 64.63 | 6.45 | 32 / ~430 |
| 8,000 | 20 ms | 4 | 5.59 | 43.17 | 32 / 4 |

With `-c 4` the run now does what it asks: four HEADs a side (it was
slower, by design). A Python mock serving the same HEADs got slower with
1.7.0's concurrency (8,000 pairs at 20 ms: 5.6 s → 10.4 s): its threads,
not the endpoint, were the limit there.

## Not covered

- Real endpoints. Hedging assumes an outlier request is the endpoint's
  delay, not the client's: on a CPU-bound client the measured latency
  includes the client's own scheduling (`0 ms, 5M flat`: 15 hedges, time
  unchanged).
- High-latency diffs remain several times slower than listings (5M keys at
  200 ms); not addressed in this release.
- Startup probes on a rate-limited tree still rival its listing pages (see
  "Tried and dropped").
