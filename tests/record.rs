use anyhow::Result;
use record_stream::{Compression, Facts, Observation, Offer, Profile};
use std::{
    thread,
    time::{Duration, Instant},
};
use vortex::{
    VortexSessionDefault,
    io::{
        runtime::{BlockingRuntime, current::CurrentThreadRuntime},
        session::RuntimeSessionExt,
    },
    session::VortexSession,
};
use vortex_stream::prelude::Dataset;

fn profile() -> Profile {
    serde_json::from_str(include_str!("../examples/two-feeds.json")).unwrap()
}

#[test]
fn admission() -> Result<()> {
    let profile = profile();
    profile.validate()?;
    let mut bad = profile.clone();
    bad.feeds[0].name = "trace".into();
    assert!(bad.validate().is_err());
    for name in ["", "../run", "x/y", "a b"] {
        bad.feeds[0].name = name.into();
        assert!(bad.validate().is_err());
    }
    let mut bad = profile.clone();
    bad.max_input_bytes = 1;
    assert!(bad.validate().is_err());
    let mut bad = profile.clone();
    bad.feeds[1].shape = vec![u32::MAX; 5];
    assert!(bad.validate().is_err());
    let mut bad = profile.clone();
    bad.feeds[0].rate = Some([100, 0]);
    assert!(bad.validate().is_err());
    let mut narrow = profile.clone();
    narrow.feeds[0]
        .widths
        .insert("ordinal".into(), record_stream::Width::U16);
    assert!(narrow.validate().is_err());
    let mut typed = profile.feeds[0].clone();
    typed.schema = Some("instrument-independent/1".to_owned());
    typed.rate = Some([250, 1]);
    let params = typed.parameters()?;
    assert!(typed.matches(params.pods()[0]));
    typed.schema = None;
    assert!(!typed.matches(params.pods()[0]));
    typed.schema = Some("invalid\0id".to_owned());
    let mut bad = profile.clone();
    bad.feeds[0] = typed;
    assert!(bad.validate().is_err());
    for route in &profile.feeds {
        let params = route.parameters()?;
        assert!(route.matches(params.pods()[0]));
        assert!(!route.matches(params.pods()[1]));
    }
    assert!(!profile.feeds[1].matches(profile.feeds[0].parameters()?.pods()[0]));
    Ok(())
}

#[test]
fn independent_feeds() -> Result<()> {
    let runtime = CurrentThreadRuntime::new();
    let session = VortexSession::default().with_handle(runtime.handle());
    let temp = tempfile::tempdir_in("/dev/shm")?;
    let root = temp.path().join("run");
    let mut run = Observation::open(&session, &root, profile())?;
    assert!(Observation::open(&session, &root, profile()).is_err());
    let ds = Dataset::open(root.join("dataset"))?;
    let grid = ds.table(&session, "grid")?;
    let trace = ds.table(&session, "trace")?;
    let mut reader = grid.follow(&session)?;
    let mut column = reader.column(30)?;
    let [a, b] = run.feeds() else { unreachable!() };
    let frame = [1u16, 2, 3, 4, 5, 65535].map(u16::to_le_bytes);
    let mut facts = Facts {
        sequence: u64::MAX,
        present: 1,
        valid: 1,
        ..Default::default()
    };
    assert_eq!(a.offer(100, &facts, frame.as_flattened())?, Offer::Accepted);
    let start = Instant::now();
    while !reader.refresh()? {
        assert!(start.elapsed() < Duration::from_secs(5));
        thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(grid.time_index()?.len(), 0);
    assert_eq!(
        column.read(reader.snapshot().unwrap(), 0)?,
        frame.as_flattened()
    );
    assert_eq!(a.offer(99, &facts, frame.as_flattened())?, Offer::Invalid);
    assert_eq!(a.offer(101, &facts, &[0])?, Offer::Invalid);
    assert_eq!(a.offer(102, &facts, frame.as_flattened())?, Offer::Accepted);
    a.stop()?;
    assert!(!reader.connected()?);
    assert!(a.offer(103, &facts, frame.as_flattened()).is_err());
    assert!(grid.time_index()?.finished());
    assert!(!trace.time_index()?.finished());
    let values = [0x7fc00023u32, 0x80000000, 0x7f800000].map(u32::to_le_bytes);
    for i in 0..11 {
        facts.sequence = i;
        assert_eq!(
            b.offer(40 + 7 * i as i64, &facts, values.as_flattened())?,
            Offer::Accepted
        );
    }
    assert!(!root.join("stop.json").exists());
    let receipts = run.finish()?;
    assert_eq!(
        (
            receipts[0].invalid,
            receipts[0].durable,
            receipts[1].durable
        ),
        (2, 2, 11)
    );
    assert!(root.join("stop.json").exists());
    runtime.block_on(async {
        let history = grid.timeline(&session).await?;
        assert_eq!(history.timestamps(), &[100, 102]);
        let mut indices = history.project(&session, 0..2, "ordinal").await?;
        let mut bytes = [0; 16];
        indices.read_into(&mut bytes)?;
        assert_eq!(bytes, [1u64, 4].map(u64::to_le_bytes).as_flattened());
        let mut sequence = history.project(&session, 0..2, "sequence").await?;
        sequence.read_into(&mut bytes)?;
        assert_eq!(bytes, [255; 16]);
        let sealed = trace.timeline(&session).await?;
        assert!(sealed.finished());
        let mut window = sealed.project(&session, 7..11, "payload").await?;
        let mut bytes = [0; 48];
        window.read_into(&mut bytes)?;
        assert_eq!(bytes.as_slice(), values.as_flattened().repeat(4));
        Ok::<(), anyhow::Error>(())
    })?;
    Ok(())
}

#[test]
fn failed_or_abandoned_runs_have_no_stop() -> Result<()> {
    let runtime = CurrentThreadRuntime::new();
    let session = VortexSession::default().with_handle(runtime.handle());
    let temp = tempfile::tempdir_in("/dev/shm")?;
    let root = temp.path().join("run");
    let mut plan = profile();
    plan.feeds.truncate(1);
    plan.feeds[0].slots = 2;
    let mut run = Observation::open(&session, &root, plan)?;
    let feed = &mut run.feeds()[0];
    let mut rejected = false;
    for tick in 0..10000 {
        if feed.offer(tick, &Facts::default(), &[5; 12])? == Offer::Full {
            rejected = true;
            break;
        }
    }
    assert!(rejected);
    let report = feed.status();
    assert_eq!(report.offered, report.accepted + 1);
    assert_eq!((report.full, report.rejected), (1, 1));
    drop(run);
    assert!(!root.join("stop.json").exists());
    Ok(())
}

#[test]
fn bounded_mask_blocks_and_gaps() -> Result<()> {
    let runtime = CurrentThreadRuntime::new();
    let session = VortexSession::default().with_handle(runtime.handle());
    let temp = tempfile::tempdir_in("/dev/shm")?;
    let mut plan = profile();
    plan.feeds.truncate(1);
    let route = &mut plan.feeds[0];
    route.element = record_stream::Element::Bool8;
    route.coalesce = true;
    route
        .compression
        .insert("payload".into(), Compression::Packed { bits: 1 });
    route.shape = vec![188, 1];
    route.constants.insert("stride".into(), 188);
    route
        .widths
        .insert("sequence".into(), record_stream::Width::U8);
    route.block_rows = 3;
    assert!(plan.validate().is_err());
    plan.feeds[0].block_rows = 4;
    plan.validate()?;
    for field in ["sequence", "ordinal", "unknown", "payload"] {
        let mut bad = plan.clone();
        bad.feeds[0].constants.insert(field.into(), 0);
        assert!(bad.validate().is_err());
    }
    let root = temp.path().join("run");
    let mut run = Observation::open(&session, &root, plan)?;
    let feed = &mut run.feeds()[0];
    let mut facts = Facts {
        stride: 188,
        sequence: 255,
        ..Default::default()
    };
    assert_eq!(feed.offer(1, &facts, &[1; 188])?, Offer::Buffered);
    assert_eq!(feed.offer(2, &facts, &[2; 188])?, Offer::Invalid);
    facts.stride = 187;
    assert_eq!(feed.offer(3, &facts, &[0; 188])?, Offer::Invalid);
    facts.stride = 188;
    facts.sequence += 1;
    assert_eq!(feed.offer(4, &facts, &[0; 188])?, Offer::Invalid);
    for seq in 5..=11 {
        facts.sequence = seq;
        let expected = if seq == 7 || seq == 11 {
            Offer::Accepted
        } else {
            Offer::Buffered
        };
        assert_eq!(
            feed.offer(seq as i64, &facts, &[(seq % 2) as u8; 188])?,
            expected
        );
    }
    let report = run.finish()?;
    let r = &report[0];
    assert_eq!(
        (r.offered, r.discarded, r.invalid, r.durable),
        (11, 0, 3, 8)
    );
    let table = Dataset::open(root.join("dataset"))?.table(&session, "grid")?;
    let index = table.time_index()?;
    let rows = [0, 1, 2, 3, 4, 5, 6, 7];
    let mut reader = runtime.block_on(index.batches(&session, "ordinal", &[], 8))?;
    let mut dst = [0; 64];
    reader.read_into(&index, &rows, &mut dst)?;
    assert_eq!(
        dst.as_slice(),
        [1u64, 5, 6, 7, 8, 9, 10, 11]
            .map(u64::to_le_bytes)
            .as_flattened()
    );
    let mut reader = runtime.block_on(index.batches(&session, "payload", &[], 8))?;
    let mut dst = [0; 188 * 8];
    reader.read_into(&index, &rows, &mut dst)?;
    assert_eq!(
        dst.as_slice(),
        [1u8, 1, 0, 1, 0, 1, 0, 1].map(|b| [b; 188]).as_flattened()
    );
    Ok(())
}

#[test]
fn compression_admission_and_overflow() -> Result<()> {
    let runtime = CurrentThreadRuntime::new();
    let session = VortexSession::default().with_handle(runtime.handle());
    let temp = tempfile::tempdir_in("/dev/shm")?;
    let root = temp.path().join("run");
    let mut plan = profile();
    plan.feeds.truncate(1);
    plan.feeds[0].constants.insert("stride".into(), 0);
    plan.feeds[0]
        .widths
        .insert("sequence".into(), record_stream::Width::U8);
    for (name, bits) in [
        ("timestamp", 1),
        ("ordinal", 12),
        ("stride", 1),
        ("unknown", 1),
        ("pts", 2),
        ("sequence", 8),
        ("payload", 0),
        ("payload", 16),
    ] {
        let mut bad = plan.clone();
        bad.feeds[0]
            .compression
            .insert(name.into(), Compression::Packed { bits });
        assert!(Observation::open(&session, &root, bad).is_err());
        assert!(!root.exists());
    }
    plan.feeds[0]
        .compression
        .insert("payload".into(), Compression::Packed { bits: 12 });
    let mut run = Observation::open(&session, &root, plan)?;
    let frame = [4096u16; 6].map(u16::to_le_bytes);
    assert_eq!(
        run.feeds()[0].offer(1, &Facts::default(), frame.as_flattened())?,
        Offer::Accepted
    );
    assert!(run.feeds()[0].stop().is_err());
    assert!(run.feeds()[0].stop().is_err());
    assert!(run.finish().is_err());
    assert!(!root.join("stop.json").exists());
    Ok(())
}

#[test]
fn shared_numeric_plans() -> Result<()> {
    let runtime = CurrentThreadRuntime::new();
    let session = VortexSession::default().with_handle(runtime.handle());
    for coalesce in [false, true] {
        for compressed in [false, true] {
            let temp = tempfile::tempdir_in("/dev/shm")?;
            let root = temp.path().join("run");
            let mut plan = profile();
            let route = &mut plan.feeds[1];
            route.coalesce = coalesce;
            if compressed {
                route.compression = serde_json::from_str(
                    r#"{
                    "pts":{"codec":"zigzag","bits":12},
                    "sequence":{"codec":"delta","bits":8},
                    "payload":{"codec":"alp","bits":12,"exponent":1,"factor":0,"patches":1}
                }"#,
                )?;
            }
            let mut run = Observation::open(&session, &root, plan)?;
            let table = Dataset::open(root.join("dataset"))?.table(&session, "trace")?;
            let mut reader = table.follow(&session)?;
            let facts = Facts {
                pts: -70,
                sequence: 9,
                ..Default::default()
            };
            let frame = [1.5f32, -10.0, 0.0].map(f32::to_le_bytes);
            assert_eq!(
                run.feeds()[1].offer(1, &facts, frame.as_flattened())?,
                Offer::Accepted
            );
            let start = Instant::now();
            while !reader.refresh()? {
                assert!(start.elapsed() < Duration::from_secs(5));
                thread::sleep(Duration::from_millis(1));
            }
            for (i, bytes) in [
                (0, &1i64.to_le_bytes()[..]),
                (4, &facts.pts.to_le_bytes()),
                (6, &facts.sequence.to_le_bytes()),
                (30, frame.as_flattened()),
            ] {
                assert_eq!(
                    reader.column(i)?.read(reader.snapshot().unwrap(), 0)?,
                    bytes
                );
            }
            assert_eq!(run.finish()?[1].durable, 1);
        }
    }
    Ok(())
}

#[test]
fn buffered_preview_is_optional_and_volatile() -> Result<()> {
    let runtime = CurrentThreadRuntime::new();
    let session = VortexSession::default().with_handle(runtime.handle());
    for compressed in [false, true] {
        let temp = tempfile::tempdir_in("/dev/shm")?;
        let root = temp.path().join("run");
        let mut plan = profile();
        plan.feeds.truncate(1);
        let route = &mut plan.feeds[0];
        route.block_rows = 4;
        route.rows_per_file = 4;
        route.slots = 2;
        route.coalesce = true;
        if compressed {
            route
                .compression
                .insert("payload".into(), Compression::Packed { bits: 12 });
        }
        // A compact pool fits, but the preview needs aligned shared slots.
        plan.max_input_bytes = 2048;
        plan.validate()?;
        plan.feeds[0].preview_rows = true;
        assert!(
            plan.validate()
                .unwrap_err()
                .to_string()
                .contains("input pool exceeds budget")
        );
        plan.max_input_bytes = 1048576;
        let mut run = Observation::open(&session, &root, plan)?;
        let table = Dataset::open(root.join("dataset"))?.table(&session, "grid")?;
        let live = table.follow(&session)?.into_view();
        let feed = &mut run.feeds()[0];
        let facts = Facts::default();
        assert_eq!(feed.offer(1, &facts, &[1; 12])?, Offer::Buffered);
        assert_eq!(feed.offer(2, &facts, &[0; 11])?, Offer::Invalid);
        assert_eq!(live.preview_len(), Some(1));
        assert_eq!(feed.offer(3, &facts, &[2; 12])?, Offer::Buffered);
        assert_eq!(live.preview_len(), Some(2));
        let mut ordinal = [0; 8];
        let mut payload = [0; 12];
        assert!(live.read_preview(1, 1, &mut ordinal)?);
        assert_eq!(u64::from_le_bytes(ordinal), 3);
        assert!(live.read_preview(1, 30, &mut payload)?);
        assert_eq!(payload, [2; 12]);
        assert!(!live.read_preview(2, 30, &mut payload)?);
        assert!(live.snapshot()?.is_none());
        let r = feed.status();
        assert_eq!((r.buffered, r.accepted, r.durable), (2, 0, 0));
        let report = run.finish()?;
        assert_eq!((report[0].accepted, report[0].durable), (2, 2));
    }
    Ok(())
}

#[test]
fn partial_block_keeps_ordinals_across_rejection_rotation_and_stop() -> Result<()> {
    let runtime = CurrentThreadRuntime::new();
    let session = VortexSession::default().with_handle(runtime.handle());
    let temp = tempfile::tempdir_in("/dev/shm")?;
    let root = temp.path().join("run");
    let mut plan = profile();
    let route = &mut plan.feeds[0];
    route.block_rows = 4;
    route.rows_per_file = 4;
    route.coalesce = true;
    let mut run = Observation::open(&session, &root, plan)?;
    let table = Dataset::open(root.join("dataset"))?.table(&session, "grid")?;
    let live = table.follow(&session)?.into_view();
    let feed = &mut run.feeds()[0];
    assert_eq!(live.preview_len(), None);
    let mut pin = None;
    for (j, t) in [11, 11, 20, 41, 42, 57, 92, 93].into_iter().enumerate() {
        let ordinal = j + 1;
        let facts = Facts {
            sequence: 100 + ordinal as u64,
            ..Default::default()
        };
        let mut payload = [ordinal as u8; 12];
        let input = if ordinal == 3 {
            &payload[..11]
        } else {
            &payload[..]
        };
        let result = feed.offer(t, &facts, input)?;
        payload.fill(0);
        let r = feed.status();
        assert_eq!(r.offered, ordinal as u64);
        assert_eq!(r.offered, r.accepted + r.buffered as u64 + r.rejected);
        assert_eq!(r.rejected, r.invalid + r.full);
        match ordinal {
            3 => {
                assert_eq!(result, Offer::Invalid);
                assert_eq!((r.buffered, r.invalid), (2, 1));
                assert!(live.snapshot()?.is_none());
            }
            5 => {
                assert_eq!(result, Offer::Accepted);
                let deadline = Instant::now() + Duration::from_secs(5);
                loop {
                    if let Some(snapshot) = live.snapshot()? {
                        pin = Some(snapshot);
                        break;
                    }
                    assert!(Instant::now() < deadline);
                    thread::sleep(Duration::from_millis(1));
                }
            }
            _ => assert_eq!(result, Offer::Buffered),
        }
    }
    assert_eq!(feed.status().buffered, 3);
    feed.stop()?;
    feed.stop()?;
    assert_eq!(feed.status().durable, 7);
    let report = run.finish()?;
    let r = &report[0];
    assert_eq!(
        (r.offered, r.invalid, r.full, r.discarded, r.buffered),
        (8, 1, 0, 0, 0)
    );
    assert_eq!(
        (r.accepted, r.released, r.written, r.published, r.durable),
        (7, 7, 7, 7, 7)
    );
    assert_eq!(report[1].offered, 0);
    assert!(!r.source_tail_known);
    let pin = pin.unwrap();
    assert_eq!((pin.file_index(), pin.rows()), (0, 4));
    assert_eq!(
        live.column(1)?.read(&pin, 0)?,
        [1u64, 2, 4, 5].map(u64::to_le_bytes).as_flattened()
    );
    let index = table.time_index()?;
    assert!(index.finished());
    assert_eq!(index.len(), 7);
    assert_eq!(
        runtime.block_on(table.timeline(&session))?.timestamps(),
        [11, 11, 41, 42, 57, 92, 93]
    );
    let ordinals = [1u64, 2, 4, 5, 6, 7, 8];
    for (name, expected) in [
        (
            "ordinal",
            ordinals.map(u64::to_le_bytes).as_flattened().to_vec(),
        ),
        (
            "sequence",
            ordinals
                .map(|v| (v + 100).to_le_bytes())
                .as_flattened()
                .to_vec(),
        ),
        (
            "payload",
            ordinals.map(|v| [v as u8; 12]).as_flattened().to_vec(),
        ),
    ] {
        let mut reader = runtime.block_on(index.batches(&session, name, &[], 7))?;
        let mut dst = vec![0; expected.len()];
        reader.read_into(&index, &[0, 1, 2, 3, 4, 5, 6], &mut dst)?;
        assert_eq!(dst, expected);
    }
    Ok(())
}

#[test]
fn source_headers_and_offer_gaps_are_independent() -> Result<()> {
    let runtime = CurrentThreadRuntime::new();
    let session = VortexSession::default().with_handle(runtime.handle());
    let temp = tempfile::tempdir_in("/dev/shm")?;
    let root = temp.path().join("run");
    let mut plan = profile();
    plan.feeds.truncate(1);
    plan.feeds[0].block_rows = 4;
    let mut run = Observation::open(&session, &root, plan)?;
    let feed = &mut run.feeds()[0];
    let mut facts = Facts {
        present: 3,
        valid: 3,
        ..Default::default()
    };
    for t in [0, 1] {
        assert_eq!(feed.offer(t, &facts, &[])?, Offer::Invalid);
    }
    for (i, seq) in [u64::MAX, 0, 2, 0, 10].into_iter().enumerate() {
        facts.sequence = seq;
        if i == 4 {
            facts.records.0[24] = 1;
        }
        feed.offer(10 + i as i64, &facts, &[1; 12])?;
        if i == 1 {
            assert_eq!(feed.offer(9, &facts, &[1; 12])?, Offer::Invalid);
        }
    }
    for t in [15, 16] {
        assert_eq!(feed.offer(t, &facts, &[])?, Offer::Invalid);
    }
    let report = run.finish()?;
    let r = &report[0];
    assert_eq!(
        (r.offered, r.invalid, r.durable, r.discarded),
        (10, 5, 5, 0)
    );
    assert_eq!(r.sequence_discontinuities, 1);
    let saved: serde_json::Value = serde_json::from_slice(&std::fs::read(root.join("stop.json"))?)?;
    let offered = saved[0]["offered"].as_u64().unwrap();
    let table = Dataset::open(root.join("dataset"))?.table(&session, "grid")?;
    let index = table.time_index()?;
    let mut reader = runtime.block_on(index.batches(&session, "ordinal", &[], 5))?;
    let mut bytes = [0; 40];
    reader.read_into(&index, &[0, 1, 2, 3, 4], &mut bytes)?;
    let ids = bytes
        .as_chunks::<8>()
        .0
        .iter()
        .copied()
        .map(u64::from_le_bytes)
        .collect::<Vec<_>>();
    assert_eq!(ids, [3, 4, 6, 7, 8]);
    assert_eq!(
        (1..=offered)
            .filter(|n| !ids.contains(n))
            .collect::<Vec<_>>(),
        [1, 2, 5, 9, 10]
    );
    Ok(())
}

#[test]
fn progressive_blocks_share_sequence_but_retain_offsets() -> Result<()> {
    let runtime = CurrentThreadRuntime::new();
    let session = VortexSession::default().with_handle(runtime.handle());
    let temp = tempfile::tempdir_in("/dev/shm")?;
    let root = temp.path().join("run");
    let mut plan = profile();
    plan.feeds.truncate(1);
    let route = &mut plan.feeds[0];
    route.schema = Some("pipewireao/raw-pixel-row-block-u16/1".into());
    route.layout = record_stream::Layout::RowMajor;
    route.block_rows = 4;
    route.axes = vec!["row".into(), "column".into()];
    let mut run = Observation::open(&session, &root, plan)?;
    // Three 2×3 detector blocks per frame. The first storage block spans two frames.
    for i in 0..6 {
        let facts = Facts {
            sequence: 40 + i / 3,
            header_offset: (i % 3) as u32 * 2,
            stride: 6,
            valid: 1,
            present: 1,
            ..Default::default()
        };
        run.feeds()[0].offer(i as i64, &facts, &[i as u8; 12])?;
    }
    let r = run.finish()?;
    assert_eq!((r[0].durable, r[0].sequence_discontinuities), (6, 0));
    let table = Dataset::open(root.join("dataset"))?.table(&session, "grid")?;
    let index = table.time_index()?;
    for (name, expected) in [
        (
            "sequence",
            [40u64, 40, 40, 41, 41, 41]
                .map(u64::to_le_bytes)
                .as_flattened()
                .to_vec(),
        ),
        (
            "header_offset",
            [0u32, 2, 4, 0, 2, 4]
                .map(u32::to_le_bytes)
                .as_flattened()
                .to_vec(),
        ),
        (
            "payload",
            [0u8, 1, 2, 3, 4, 5]
                .map(|i| [i; 12])
                .as_flattened()
                .to_vec(),
        ),
    ] {
        let mut reader = runtime.block_on(index.batches(&session, name, &[], 6))?;
        let mut actual = vec![0; expected.len()];
        reader.read_into(&index, &[0, 1, 2, 3, 4, 5], &mut actual)?;
        assert_eq!(actual, expected);
    }
    Ok(())
}
