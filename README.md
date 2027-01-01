# Native PipeWireAO recorder

`record-stream` runs independently of the controller, Julia and SRTC. One
passive SDK 5 input node per configured feed copies the negotiated array into
a bounded Rust `vortex-stream` writer. Readers can use Julia VortexStreams
or the Rust API on the same dataset. Each writer publishes shared live
checkpoints and seals ordinary Vortex files on rotation and drain.

This first implementation supports finite software observations on a private
core. No component here creates a control route. The session owner connects
each intended source to the correct port. An operator must verify those links
because a matching format alone cannot identify the instrument or publisher.

## Build and test

Use x86-64 Linux with Rust 1.100 or later, Clang and libclang, CMake,
pkg-config, Git, curl and Python 3. Recording requires io_uring, sufficient
locked memory and a filesystem supporting direct I/O. The SDK must be
PipeWireAO 5.0 with independent metadata records. The following commands
install the checksummed 5.0.0 SDK into a new directory. If you already
have that SDK, set `SDK` to its absolute prefix and skip the download.

```sh
git clone https://github.com/DarrylGamroth/pipewireao-recorder.git
cd pipewireao-recorder
export SDK="$(mktemp -d)/sdk"
scripts/install-sdk.sh "$SDK"
source scripts/sdk-env.sh
cargo build --locked --bins --examples
target/debug/record-stream --check examples/two-feeds.json
scripts/check.sh
```

The check validates formatting, Clippy, rustdoc, the CLI, recording,
metadata, row previews, compression and allocation behavior. It starts a
private PipeWireAO core under /dev/shm, links two software publishers,
disconnects one and verifies both drain receipts. The test owns its socket
and temporary output. It requires no instrument, SRTC or Julia installation.

For independent verification of live and sealed payloads, install Julia
and run the following in the same shell. The CPU binary requires glibc
2.39 or newer. The reader stops consuming while the recorder drains, then
checks every sealed payload, timestamp order and sequence against the sources.

```sh
reader=$(mktemp -d)
julia --startup-file=no --project="$reader" scripts/reader-env.jl
python3 tests/private.py "${CARGO_TARGET_DIR:-target}/debug" "$reader"
```

The library and executable use the Cargo name `record-stream`. The
[manifest](Cargo.toml) pins [PipeWireAO-rs](https://github.com/DarrylGamroth/PipeWireAO-rs)
and [vortex-stream](https://github.com/DarrylGamroth/vortex-stream).
The Rust crates use the same upstream Vortex Git source and revision to
share types. Keep those pins aligned when updating Cargo.lock. The
[Julia reader](https://github.com/DarrylGamroth/VortexStreams.jl) uses a
separate [native provider](https://github.com/DarrylGamroth/Vortex_jll.jl)
built from the Vortex fork with the stream bindings.

## Running a finite observation

```sh
target/debug/record-stream examples/two-feeds.json \
    "$NEW_RUN" "$PRIVATE_SOCKET" 30000
```

Use a fresh run path under an existing private directory, an explicit socket
name and a positive duration in milliseconds. Alternatively pass the literal
`stdin` for the final argument. Write `stop\n` after the publishers have
quiesced to request drain. Premature EOF leaves the observation incomplete.
The socket argument sets PipeWireAO `remote.name`. SDK discovery uses the
client environment above and `PIPEWIREAO_RUNTIME_DIR` for relative sockets. The interval starts after the
nodes have been requested. During that interval, connect each output to
`record.<feed name>:input` through the session owner. The recorder never
autoconnects. For example, with the test publishers running, connect
them from a second shell with the same SDK and runtime environment.

```sh
pwao-link -r "$PRIVATE_SOCKET" -io
pwao-link -r "$PRIVATE_SOCKET" source.grid:output record.grid:input
pwao-link -r "$PRIVATE_SOCKET" source.trace:output record.trace:input
```

Without publishers it reports empty feeds. Normal duration
expiry detaches listeners, drains workers, checks counts and publishes
`stop.json`. Killing the process is an interruption, not a request to drain.

The [example profile](examples/two-feeds.json) selects shapes and types.
Keep scientific roles, selection logic and synchronization policies in the
consumer. A new supported instrument needs a profile and external links.

| Setting | Contract |
|---|---|
| `name` | Unique 1–63 character ASCII identifier using letters, digits, underscore or hyphen. Also the table name. |
| `element` | bool8 (0 or 1), little-endian u8, u16, u32, u64, i8, i16, i32, i64, f32 or f64. |
| `shape`, `layout` | 1–8 positive logical dimensions in `column_major` or `row_major` order. One packed, contiguous CPU-mapped plane. |
| `rate`, `schema` | Optional negotiated rate [numerator, denominator] and schema string. Exact match required, including absence. A format mismatch fails the run. |
| `axes`, `units` | Optional profile annotations retained in `profile.json`. Axes follow logical dimension order. |
| `slots`, `rows_per_file` | 2–4096 preallocated block slots and 1–65536 rows per file. Each feed has its own queue and encoder. |
| `block_rows` | Defaults to 1. Must divide the file length. Each full block produces one checkpoint. Drain seals a final short block. |
| `constants` | Optional object mapping metadata names to exact integer values. Omit these columns and retain their values once in the admitted route. The ordinal must remain a raw UInt64 column. |
| `widths` | Optional object mapping varying metadata names to a smaller physical type of the same signedness, one of u8, u16, u32 or i32. |
| `coalesce` | Optional per feed, default false. Adjacent small column segments within one block can share a 4 KiB write. Each column remains independently queryable. |
| `preview_rows` | Optional per feed, default false. Expose buffered raw rows to trusted local readers before the block checkpoint. |
| `compression` | Optional per feed, default empty. Maps stored column names to checked fixed numeric plans. Omitted columns stay raw. |
| `max_input_bytes` | Conservative input pool budget across 1–64 feeds. Charge slots × block_rows × (payload bytes + 180) per feed or the larger VortexStreams input pool size for previews. Excludes allocator overhead, SDK pools, encoder and registered I/O buffers. |

For example, a bounded source can declare `"constants":{"dts_offset":0}`
and `"widths":{"sequence":"u16"}`. Unknown fields, contradictory declarations
and incompatible types fail admission. Every offer checks constants and
ranges before narrowing. Leave a field at native width if its range is
unknown. Keep identity and validity fields as columns when querying across
profiles. A reader must consult the pinned profile to resolve elided fields.

### Optional compression

A feed can request either feature independently. For example, to store a
UInt16 sensor with a known 12-bit range, add these fields to its route.

```json
{
  "coalesce": true,
  "compression": {
    "payload": {"codec": "packed", "bits": 12}
  }
}
```

Remove `compression` or set it to `{}` for raw recording, including Bool8.
Use `packed` with one bit for masks only when it helps the measured layout.
Each pack group rounds up to 1024 values. Short vectors can occupy the same
page either way. Coalescing adds no cross-block wait.

| Codec | Physical input after width checks | Plan |
|---|---|---|
| `packed` | Unsigned integer | Checked bit packing |
| `zigzag` | Signed integer | ZigZag followed by packing |
| `delta` | Integer | FastLanes Delta, ZigZag on signed residuals, then packing |
| `alp` | Float32 or Float64 | Supply `exponent`, `factor` and the per-block `patches` limit. Encode integers with ZigZag and packing. |

Specify positive `bits` below the physical word width for every plan.
The indexed timestamp and the full-width source ordinal stay raw. Unknown, constant and incompatible columns
fail admission. Choose bounds from the source contract. Encoder overflow can
surface after a successful offer and invalidates the recording. Require a
successful drain and reconcile the receipt. No low-bit truncation is enabled.
Compressed checkpoints use VXLIVE07 and previews use VXLIVE09. Upgrade the writer and live reader together. Sealed
files use ordinary Vortex arrays. Use the matching provider installed by
`scripts/reader-env.jl` and leave `VORTEX_LIBRARY` unset.

### Acquisition and batching

An offer is one negotiated NDArray, including its valid chunk span. On a
progressive row-block route this is one detector block. On a full-frame
route it is one frame. The recorder does not assemble frames. The chunk
must have exactly the negotiated byte count and a supported packed stride.
A larger backing allocation does not change the offer size. Buffer size
negotiation with a particular progressive producer still needs validation.

For a progressive frame, group the blocks by source epoch and frame
sequence. Use `header_offset` for the first detector row and `header_flags`
for marker, discontinuity and corruption evidence. Verify complete
coverage before accepting a frame. `chunk_offset` addresses bytes inside
the SDK buffer. Do not use it as a detector coordinate. An early block
can have an unspecified PTS.

Each callback validates the facts, then fills one row in a VortexStreams
`RowWriter`. The writer owns the partial block. The recorder copies each
payload once and releases the SDK lease on return. A full queue rejects
the current offer once. Invalid offers advance the ordinal without losing
earlier rows. The writer submits full blocks and flushes a final partial
block at stop. A dropped row that was never submitted is a cancellation,
so it consumes no ordinal. A worker error makes the recording fail.

Set `block_rows` per feed. At 500 offers/s the first sample in a block
of four waits 6 ms for the next three arrivals with no interruptions.
Page coalescing packs small column segments within a block. It has no
effect on frame assembly. See the [recorder measurements](ROWS.md).
Input nodes share the recorder event loop. Independent queues do not
establish scheduling isolation.

### Optional row previews

Set `"preview_rows": true` on an individual feed to see buffered rows
with raw or compressed recording. The writer fills its shared input pool
directly. VortexStreams budgets the aligned fields, header and at least
three physical blocks. Extra blocks do not increase queue capacity.
Only use trusted local readers, since a follower can read the raw pool.

A Rust follower can use `preview_len()` and `read_preview` even before
the first seal. Only the latest two blocks are available this way.
Discard the destination on a failed copy. After the first full seal,
Julia live projections include the contiguous preview on refresh. Each
plan reserves two private blocks for the projected fields. A slow reader
may have to wait for a checkpoint to fill a gap. Pin the selection for
each query and consume borrowed fields before advancing.

A preview can precede encoder validation. It leaves the accepted, published
and durable counts unchanged. Continue to require a successful drain,
a lossless receipt and independent source counts for qualification.

## Reading an observation

Each new run contains the admitted `profile.json`, `dataset/` and, only
after a successful drain, `stop.json`. Use `VortexStreams.open_dataset` on
`dataset/`. Open a local `follow` reader, call `poll!` once per cut and copy
or consume each `readblock` result before another read. For sealed intervals,
use `timeindex` with explicit capacity or a finite timeline. The
[Julia check](tests/reader.jl) demonstrates both a live read and a detached
full read. Shared checkpoints are volatile. Different feeds can be at
different positions when observed.

| Table column | Meaning |
|---|---|
| `timestamp` | Signed CLOCK_MONOTONIC nanoseconds at local dequeue. The dataset has a fresh clock identifier. Never substitute this for exposure time. |
| `ordinal` | One-based offer number within this feed. It advances across malformed and full-queue offers. |
| `sequence`, `header_flags`, `header_offset`, `pts`, `dts_offset` | SDK Header fields, including raw flags and sentinels. This sequence is distinct from physical acquisition identity. |
| `chunk_offset`, `stride`, `chunk_flags` | Original chunk facts. The packed byte extent follows from the shape and element type. Only the valid span is stored. |
| `present`, `valid` | Independent masks. Bit 0 is Header. Bits 1–5 correspond to the five records below. An unavailable field is never a measurement of zero. |
| `identity_flags`, `identity_reserved`, `domain_lo`, `domain_hi`, `generation`, `acquisition_sequence` | AcquisitionIdentity, bit 1. Domain words are the first and second eight wire bytes interpreted little-endian. |
| `exposure_flags`, `exposure_clock`, `exposure_start`, `exposure_duration` | ExposureTiming, bit 2, nanoseconds. |
| `reference_clock`, `reference_reserved`, `reference_time`, `reference_duration` | ReferenceTimestamp, bit 3, nanoseconds. UINT64_MAX means unspecified duration. |
| `optical_flags`, `optical_class`, `trigger_flags`, `trigger_class` | OpticalChopping and ElectricalTrigger, bits 4 and 5. |
| `payload` | Tensor with negotiated shape and order. bool8 reads as UInt8. |

Use the dataset clock to search arrival intervals independently per feed.
For association, project valid physical identities across feeds and match
domain, generation and acquisition_sequence before reading selected payloads.
A common row number or equal Header sequence alone cannot establish a match.

Transport state and handles are excluded. Unknown fact layouts, invalid
envelopes, empty or corrupted chunks, nonpacked strides and spans that wrap
the end of an allocation are rejected. The format is limited to this SDK
cohort. General opaque records, multidata layouts, GPU transport and
cross-version conversion remain open.

## Interpreting completion

During capture, `offered = accepted + buffered + rejected` and
`rejected = invalid + full`. Use `Feed::status` outside the callback.
The compatibility field `discarded` is zero. A synchronized stop requires
zero buffered rows and equal accepted, released, written, published and
durable counts. The last two are sealed progress and sync progress.
A live checkpoint may already expose more data.

Manifest runs and STOP count stored rows densely. Read the UInt64 ordinal
column for one-based recorder offer positions. If it contains
`[1, 2, 4, 5, 6, 7, 8]` and the terminal receipt says ten offers, then
3, 9 and 10 are missing. Aggregate counters cannot identify the cause of
each gap. A crash or failed drain leaves the unobserved tail unknown.
The CLI fails qualification for an empty feed or any recorder rejection,
even if the valid rows drained successfully.

`sequence_discontinuities` counts jumps between distinct valid SDK
headers within the same observed domain and generation. A wrapping
UInt64 successor is consecutive. A reset within an epoch counts as a
discontinuity. A changed epoch, invalid input or absent header breaks
the comparison. Check the producer policy before interpreting a jump.
Repeated sequence numbers are expected for row blocks and do not count
as jumps. Keep exposure identity separate.

`source_tail_known` is false because the input port has no producer terminal
watermark. A successful drain cannot prove upstream completeness, correct
links or physical adoption. Device qualification, producer-ledger comparison,
retention and restart, full metadata codecs, query budgets and SRTC decision
receipts require further work.

## Troubleshooting

- If SDK discovery fails, source `scripts/sdk-env.sh` in each shell.
  Check that the private core and clients share the same runtime directory.
- If no data arrives, inspect the socket and links with `pwao-link`.
  Check the exact negotiated array layout against the admitted profile.
- For io_uring errors, check kernel policy, direct I/O support, available
  scratch space and the process locked-memory limit (`ulimit -l`).
- After a failed run keep its directory for diagnosis. Use a fresh path
  on retry. Check every feed and reconcile against publisher records.

## License

The recorder is distributed under the [MIT License](LICENSE). External
SDKs and Rust dependencies retain their own licenses.
