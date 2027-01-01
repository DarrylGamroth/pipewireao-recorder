//! Open-loop recorder offer benchmark. Run on a quiet host with CPUs 8–15 available.
//! The driver supplies already decoded SDK facts. PipeWire transport is excluded.
use anyhow::{Result, ensure};
use record_stream::{Facts, Observation, Offer, Profile};
use rustix::thread::{CpuSet, sched_setaffinity};
use std::{fs, hint::spin_loop, sync::Barrier, thread, time::Instant};
use vortex::{
    VortexSessionDefault,
    io::{
        runtime::{BlockingRuntime, current::CurrentThreadRuntime},
        session::RuntimeSessionExt,
    },
    session::VortexSession,
};
use vortex_allocation_count::vx_allocation_count;
use vortex_stream::prelude::Dataset;

const FILE: usize = 128;
const N: usize = 1024;
const PERIOD: u64 = 2_000_000;

fn pin(cpu: usize) -> Result<()> {
    let mut set = CpuSet::new();
    set.set(cpu);
    sched_setaffinity(None, &set)?;
    Ok(())
}

fn summary(mut samples: Vec<u64>) -> [u64; 3] {
    let measured = &mut samples[FILE..];
    measured.sort_unstable();
    [50, 99, 100].map(|p| measured[(p * measured.len()).div_ceil(100) - 1])
}

fn main() -> Result<()> {
    let block: usize = std::env::args().nth(1).expect("block size").parse()?;
    ensure!(matches!(block, 1 | 4 | 8), "expected 1, 4 or 8");
    let mut profile: Profile = serde_json::from_str(
        r#"{
        "max_input_bytes":67108864, "feeds":[
        {"name":"camera","shape":[352,352],"element":"f32","layout":"column_major","slots":8,"rows_per_file":128},
        {"name":"validity","shape":[188],"element":"bool8","layout":"column_major","slots":8,"rows_per_file":128},
        {"name":"decisions","shape":[8],"element":"i64","layout":"column_major","slots":8,"rows_per_file":128}
    ]}"#,
    )?;
    for route in &mut profile.feeds {
        route.block_rows = block;
        route.coalesce = true;
        route.rate = Some([500, 1]);
        assert_eq!(route.rows_per_file, FILE);
    }
    let runtime = CurrentThreadRuntime::new();
    let session = VortexSession::default().with_handle(runtime.handle());
    let tmp = tempfile::tempdir_in("/dev/shm")?;
    let root = tmp.path().join("run");
    let mut run = Observation::open(&session, &root, profile)?;
    let ds = Dataset::open(root.join("dataset"))?;
    let mut inputs = Vec::new();
    let mut observers = Vec::new();
    for feed in run.feeds() {
        let table = ds.table(&session, &feed.route().name)?;
        observers.push((table.follow(&session)?, vec![0u64; N], 0usize));
        inputs.push((
            vec![1u8; feed.format().byte_count()],
            vec![0u64; N],
            vec![0u64; N],
            vec![0u64; N],
        ));
    }
    let epoch = Instant::now();
    let ns = || epoch.elapsed().as_nanos() as u64;
    let barrier = Barrier::new(2);
    pin(8)?;
    let allocations = thread::scope(|scope| -> Result<_> {
        let observer = scope.spawn(|| -> Result<()> {
            let affinity = pin(15);
            barrier.wait();
            affinity?;
            while observers.iter().any(|(_, _, end)| *end < N) {
                ensure!(ns() < 6_000_000_000, "missing live checkpoint");
                for (reader, seen, n) in &mut observers {
                    if reader.refresh()? {
                        let s = reader.snapshot().unwrap();
                        let end = s.file_index() as usize * FILE + s.rows();
                        seen[*n..end].fill(ns());
                        *n = end;
                    }
                }
                let next = ns() + 25_000;
                while ns() < next {
                    spin_loop();
                }
            }
            Ok(())
        });
        barrier.wait();
        let mut due = ns() + PERIOD;
        let mut allocations = 0;
        for i in 0..N {
            while ns() < due {
                spin_loop();
            }
            let facts = Facts {
                sequence: i as u64 + 1,
                valid: 1,
                present: 1,
                ..Default::default()
            };
            for (feed, (bytes, start, latency, late)) in run.feeds().iter_mut().zip(&mut inputs) {
                let before = vx_allocation_count();
                start[i] = ns();
                let status = feed.offer(start[i] as i64, &facts, bytes)?;
                latency[i] = ns() - start[i];
                if i >= FILE {
                    allocations += vx_allocation_count() - before;
                }
                late[i] = start[i] - due;
                ensure!(
                    matches!(status, Offer::Buffered | Offer::Accepted),
                    "lost offer {i}: {status:?}"
                );
            }
            due += PERIOD;
        }
        observer.join().unwrap()?;
        Ok(allocations)
    })?;
    for ((receipt, (bytes, start, latency, late)), (_, mut seen, _)) in
        run.finish()?.into_iter().zip(inputs).zip(observers)
    {
        ensure!(
            receipt.offered == N as u64
                && receipt.accepted == receipt.offered
                && receipt.durable == receipt.published
                && receipt.durable == receipt.offered
                && receipt.invalid == 0
                && receipt.full == 0
                && receipt.discarded == 0,
            "unreconciled feed"
        );
        for (t, s) in seen.iter_mut().zip(start) {
            *t = t.checked_sub(s).unwrap();
        }
        let table = ds.table(&session, &receipt.name)?;
        let mut size = 0;
        for item in fs::read_dir(table.directory())? {
            let item = item?;
            if item.path().extension().is_some_and(|e| e == "vortex") {
                size += item.metadata()?.len();
            }
        }
        let [a, b, c] = summary(latency);
        let [d, e, f] = summary(late);
        let [g, h, i] = summary(seen);
        println!(
            "{block},{},{a},{b},{c},{d},{e},{f},{g},{h},{i},{allocations},{},{size},{},{},{},{},{},{}",
            receipt.name,
            bytes.len(),
            receipt.offered,
            receipt.accepted,
            receipt.published,
            receipt.durable,
            receipt.invalid,
            receipt.full
        );
    }
    Ok(())
}
