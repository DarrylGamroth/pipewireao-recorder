//! Own test executable because the allocation counter is process-wide.
use anyhow::Result;
use record_stream::{Compression, Facts, Observation, Offer, Profile};
use vortex::{
    VortexSessionDefault,
    io::{
        runtime::{BlockingRuntime, current::CurrentThreadRuntime},
        session::RuntimeSessionExt,
    },
    session::VortexSession,
};
use vortex_allocation_count::vx_allocation_count;

#[test]
fn warmed_rust_offers() -> Result<()> {
    check_offers(false)?;
    check_offers(true)
}

fn check_offers(preview_rows: bool) -> Result<()> {
    let runtime = CurrentThreadRuntime::new();
    let session = VortexSession::default().with_handle(runtime.handle());
    let mut plan: Profile = serde_json::from_str(include_str!("../examples/two-feeds.json"))?;
    for route in &mut plan.feeds {
        route.preview_rows = preview_rows;
    }
    plan.feeds[1].block_rows = 8;
    plan.feeds[1].rows_per_file = 64;
    plan.feeds[1].slots = 8;
    plan.feeds[0].slots = 64;
    plan.feeds[0].coalesce = true;
    plan.feeds[0]
        .compression
        .insert("payload".into(), Compression::Packed { bits: 12 });
    plan.feeds[0].rows_per_file = 64;
    let temp = tempfile::tempdir_in("/dev/shm")?;
    let mut run = Observation::open(&session, &temp.path().join("run"), plan)?;
    let [feed, batch] = run.feeds() else {
        unreachable!()
    };
    let facts = Facts::default();
    assert_eq!(feed.offer(0, &facts, &[0; 12])?, Offer::Accepted);
    assert_eq!(batch.offer(0, &facts, &[0; 12])?, Offer::Buffered);
    let before = vx_allocation_count();
    for t in 1..64 {
        let result = if t % 8 == 7 {
            Offer::Accepted
        } else {
            Offer::Buffered
        };
        assert_eq!(batch.offer(t, &facts, &[1; 12])?, result);
        assert_eq!(feed.offer(t, &facts, &[1; 12])?, Offer::Accepted);
    }
    let count = vx_allocation_count() - before;
    assert!(run.finish()?.iter().all(|r| r.durable == 64));
    assert_eq!(count, 0);
    Ok(())
}
