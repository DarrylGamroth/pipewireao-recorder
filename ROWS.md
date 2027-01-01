# Native recorder row ingestion

31 December 2026 · [Per-trial counters and percentiles](rows.csv) · [Driver](examples/offer.rs)

A direct offer fills a VortexStreams row and avoids recopying a staged
prefix on each block boundary. The largest improvement was in the tail
of the multi-row camera calls. The median camera call grew at four and
eight rows. Single-row camera p99 changed little. Storage layout and the
wait for a complete live block remain independent of this change.

## Matched trials

Four processes per implementation and block size, alternating order.
Each process offered all three feeds serially at 500 Hz per feed for 1,024
periods. All 73,728 offers were accepted, published and durable. No
invalid inputs or overruns occurred. The warmed offer intervals recorded
zero Rust heap allocations with a process-wide counter. A separate unit
test counts all requests over a continuous burst. External allocators
and final drain are outside these intervals.

Values show staged → direct. Percentiles use the nearest rank within
each trial, then the median across trials. Maxima span all four trials.
Each timing excludes the first 128 periods. File sizes include all rows.

| Feed | Rows | Offer p50 µs | Offer p99 µs | Offer max µs | Start lateness p99 µs | Visible p99 ms | Visible max ms | File bytes per trial |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| camera | 1 | 7.54 → 7.48 | 21.89 → 22.13 | 37.65 → 38.76 | 0.10 → 0.10 | 6.43 → 6.39 | 9.01 → 8.89 | 517,605,728 |
| camera | 4 | 7.54 → 11.44 | 88.29 → 26.48 | 177.57 → 50.86 | 0.09 → 0.12 | 12.74 → 12.64 | 16.63 → 15.82 | 510,076,256 |
| camera | 8 | 9.85 → 11.69 | 174.73 → 26.21 | 418.49 → 49.50 | 0.14 → 0.08 | 21.05 → 21.04 | 24.69 → 25.07 | 509,345,632 |
| validity | 1 | 0.43 → 0.41 | 1.21 → 1.11 | 1.76 → 1.75 | 21.97 → 22.21 | 0.12 → 0.10 | 0.33 → 0.27 | 10,094,912 |
| validity | 4 | 0.21 → 0.28 | 1.71 → 1.33 | 4.01 → 1.75 | 88.40 → 26.60 | 6.19 → 6.11 | 6.27 → 7.17 | 2,565,440 |
| validity | 8 | 0.23 → 0.23 | 1.89 → 1.19 | 4.63 → 2.05 | 174.84 → 26.47 | 14.25 → 14.10 | 14.47 → 14.71 | 1,310,528 |
| decisions | 1 | 0.32 → 0.32 | 1.07 → 0.96 | 1.72 → 1.66 | 22.84 → 23.07 | 0.10 → 0.10 | 0.75 → 0.21 | 5,900,448 |
| decisions | 4 | 0.14 → 0.30 | 1.40 → 1.12 | 2.03 → 1.83 | 90.03 → 27.07 | 6.18 → 6.11 | 8.32 → 6.30 | 2,565,280 |
| decisions | 8 | 0.15 → 0.35 | 1.32 → 0.95 | 4.56 → 1.45 | 176.55 → 27.20 | 14.25 → 14.11 | 14.46 → 14.36 | 1,310,368 |

Start lateness measures the interval from the common scheduled release
to each call. The validity and decision calls include delay from earlier
calls in the same period. The schedule never shifts to compensate for a
late call. Visibility runs from offer start until the observer first sees
a covering live checkpoint. Poll intervals, scheduling, encoding, writes
and any file transition contribute to it. The CSV includes all three
statistics for each metric in nanoseconds. File bytes sum only ordinary
Vortex files. Allocation counts are per process, repeated for each feed.

## Copies and memory

These are source-derived byte counts before encoding. For payload size P
and block size B the new path copies B × P payload bytes per full block.
The old path also recopied (B−1) × P payload bytes plus the associated
metadata. Both use eight slots of B rows. These full-schema trials use
180 bytes of input metadata per row including timestamp and ordinal.

| Feed | Payload bytes | Input pool bytes at B = 1 / 4 / 8 | Removed staging bytes at B = 1 / 4 / 8 |
|---|---:|---:|---:|
| camera | 495,616 | 3,966,368 / 15,865,472 / 31,730,944 | 0 / 1,487,388 / 3,470,572 |
| validity | 188 | 2,944 / 11,776 / 23,552 | 0 / 1,104 / 2,576 |
| decisions | 64 | 1,952 / 7,808 / 15,616 | 0 / 732 / 1,708 |

The pool excludes allocator overhead, encoder workspace, I/O buffers and
PipeWire memory. All arrays are hot, raw, column-major and coalesced.
Files rotate every 128 rows. Camera data are 352 × 352 Float32, the mask
is 188 Bool8 and decisions are eight Int64 values.

## Reproduction and limits

On rtc, Ryzen 9 9950X3D, Linux 6.12.122+deb13-amd64, powersave governor,
Rust 1.101.0 release, SDK 5.0, 64 MiB locked memory, ordinary scheduling.
Use the [SDK environment](README.md#build-and-test). Build the same driver
against each library with `cargo build --release --locked --offline -p
record-stream --example offer`. Start the executable on CPUs 9–14 so
workers inherit that mask. Permit CPUs 8–15. The driver moves the producer
to 8 and checkpoint poller to 15. Keep CPUs 8–15 and their SMT siblings
24–31 free of other benchmarks. Alternate 1/4/8 staged then direct and
8/4/1 direct then staged. Example for one trial from the repository root
under the stated limits:

```sh
taskset -c 9-14 "${CARGO_TARGET_DIR:-target}/release/examples/offer" 4
```

The observer checks the published prefix about every 25 µs. No build
or other benchmark was run by this session during the retained trials. Housekeeping
activity and interrupts were not isolated. The callback measured here is
`Feed::offer` with decoded facts, including validation, column filling
and submission. It excludes SDK dequeue, metadata parsing, transport and
device I/O. These tmpfs trials give no hard latency or capacity guarantee.

The initial sweep preceded the fix for header repeats in progressive
frames. The final comparison used the corrected counter and the original
staged binary, both built before the optional preview change. An attempt
overlapped a separate build and stopped at a full queue on zero-based
iteration 12 of the one-row direct trial. A second attempt was interrupted
when another build started. Neither attempt is in the matched table. The
failure under concurrent work remains relevant to overload qualification.
No causal attribution or worst-case latency follows from the completed runs.

The recorder checkout on unborn main had 119 existing untracked files.
Baseline `src/lib.rs` SHA-256 was
`3a16913a47c227e154ac3b2397251236866c4e53fe5152682fcebbadab37c087`.
Standalone vortex-stream main d23682b had 58 existing status entries,
including uncommitted `rows.rs` with SHA-256
`69315c6b60e1c7cede93b8da8b0b812b1ea8458b71ec1190810a899735b180f3`.
The release executable SHA-256 prefixes were a89489745def (staged) and
d46ffa4e2302 (direct). No physical storage workload was run.
