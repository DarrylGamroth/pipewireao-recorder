//! External PipeWireAO observation sinks backed by independent VortexStreams feeds.
#![deny(unsafe_code)]

#[cfg(not(all(target_os = "linux", target_endian = "little")))]
compile_error!("record-stream requires little-endian Linux");

pub mod native;
mod profile;
mod schema;
use anyhow::{Context, Result, ensure};
use pipewire::spa::param::format::NdArrayFormat;
pub use profile::{Compression, Element, Layout, Profile, Route};
pub use schema::Width;
use serde::Serialize;
use std::{
    fs::{self, File},
    io::Write,
    path::{Path, PathBuf},
};
use vortex::{
    dtype::{DType, Nullability::NonNullable, PType, extension::ExtDType},
    session::VortexSession,
};
use vortex_stream::{
    prelude::{Dataset, RowStatus, RowWriter},
    tensor_writer::{live::LiveView, recording::RowCounts},
};
use vortex_tensor::fixed_shape_tensor::{FixedShapeTensor, FixedShapeTensorMetadata};

// Header fields, followed by independent SDK 5 facts, in fixed schema order.
// The record arrays contain only pointer-free, padding-free little-endian fields.
const ROW_METADATA_BYTES: usize = 8 + 8 + 4 + 4 + 8 + 8 + 8 + 8 + 8 + 4 + 4 + 4 + 104;

#[derive(Default, Clone, Copy)]
pub struct Facts {
    pub sequence: u64,
    pub header_flags: u32,
    pub header_offset: u32,
    pub pts: i64,
    pub dts_offset: i64,
    pub chunk_offset: u64,
    pub stride: i64,
    pub chunk_flags: u32,
    pub present: u32,
    pub valid: u32,
    pub records: Records,
}

#[derive(Clone, Copy)]
pub struct Records(pub [u8; 104]);
impl Default for Records {
    fn default() -> Self {
        Self([0; 104])
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Offer {
    Accepted,
    Buffered,
    Full,
    Invalid,
}

#[derive(Serialize, Debug)]
pub struct Receipt {
    pub name: String,
    pub offered: u64,
    pub invalid: u64,
    pub full: u64,
    /// Kept for older receipt readers. Invalid offers never discard a valid prefix.
    pub discarded: u64,
    pub buffered: usize,
    pub rejected: u64,
    pub released: u64,
    pub written: u64,
    /// Nonconsecutive header sequence changes within one observed source epoch.
    pub sequence_discontinuities: u64,
    pub accepted: u64,
    pub published: u64,
    pub durable: u64,
    /// No upstream terminal watermark is available from an input port.
    pub source_tail_known: bool,
}

pub struct Feed {
    route: Route,
    format: NdArrayFormat<Vec<u32>>,
    writer: Option<RowWriter>,
    terminal: RowCounts,
    failed: bool,
    schema: schema::Schema,
    _live: LiveView,
    invalid: u64,
    full: u64,
    last_header: Option<(Option<[u8; 24]>, u64)>,
    sequence_discontinuities: u64,
    last_ingress: Option<i64>,
}

fn tensor(p: PType, shape: Vec<usize>, layout: Layout) -> Result<DType> {
    let rank = shape.len();
    let mut meta = FixedShapeTensorMetadata::new(p, shape);
    if matches!(layout, Layout::ColumnMajor) {
        meta = meta.with_permutation((0..rank).rev().collect())?;
    }
    Ok(DType::Extension(
        ExtDType::<FixedShapeTensor>::try_new(meta, NonNullable)?.erased(),
    ))
}

impl Feed {
    fn open(dataset: &Dataset, session: &VortexSession, route: Route) -> Result<Self> {
        let format = route.format()?;
        let (mut schema, dtype) = schema::Schema::new(&route)?;
        let table = dataset.create_table(&route.name, &dtype)?;
        let (stream, options) = route.recording_options();
        let pipelines = std::mem::take(&mut schema.pipelines);
        let (writer, live) = if route.compression.is_empty() {
            table.record_shared(session, stream, &vec![0; pipelines.len()], options, 1)?
        } else {
            table.record_pipelines_shared(session, stream, pipelines, options, 1, 0)?
        };
        let writer = writer.into_rows(schema.ordinal)?;
        Ok(Self {
            terminal: writer.counts(),
            writer: Some(writer),
            failed: false,
            route,
            format,
            schema,
            _live: live,
            invalid: 0,
            full: 0,
            last_header: None,
            sequence_discontinuities: 0,
            last_ingress: None,
        })
    }

    pub fn route(&self) -> &Route {
        &self.route
    }

    pub fn format(&self) -> &NdArrayFormat<Vec<u32>> {
        &self.format
    }

    fn invalid(&mut self) -> Result<Offer> {
        self.last_header = None;
        self.writer
            .as_mut()
            .context("feed stopped")?
            .reject()
            .inspect_err(|_| self.failed = true)?;
        self.invalid += 1;
        Ok(Offer::Invalid)
    }

    // Compare only adjacent observed headers. A jump can also be a publisher
    // reset. Never infer a number of recorder rejections from this evidence.
    fn observe_header(&mut self, facts: &Facts) {
        let valid = facts.present & facts.valid;
        if valid & 1 == 0 {
            self.last_header = None;
            return;
        }
        // Identity records start with flags + reserved, then domain and generation.
        let epoch = (valid & 2 != 0).then(|| facts.records.0[8..32].try_into().unwrap());
        if let Some((previous, sequence)) = self.last_header
            && previous == epoch
            && sequence != facts.sequence // Progressive blocks can share one frame number.
            && sequence.wrapping_add(1) != facts.sequence
        {
            self.sequence_discontinuities += 1;
        }
        self.last_header = Some((epoch, facts.sequence));
    }

    /// One nonblocking offer. Ingress is local monotonic time, independent
    /// of the producer clock. All application fields are filled before submit.
    pub fn offer(&mut self, ingress_ns: i64, facts: &Facts, bytes: &[u8]) -> Result<Offer> {
        ensure!(
            self.writer.is_some() && !self.failed,
            "feed stopped or failed"
        );
        if bytes.len() != self.format.byte_count()
            || (matches!(self.route.element, Element::Bool8) && bytes.iter().any(|&v| v > 1))
            || self.last_ingress.is_some_and(|t| ingress_ns < t)
        {
            return self.invalid();
        }
        let Some(values) = self.schema.values(facts) else {
            return self.invalid();
        };
        self.last_ingress = Some(ingress_ns);
        self.observe_header(facts);
        let writer = self.writer.as_mut().unwrap();
        let Some(mut row) = writer
            .try_acquire(ingress_ns)
            .inspect_err(|_| self.failed = true)?
        else {
            self.full += 1;
            return Ok(Offer::Full);
        };
        {
            let mut buffers = row.buffers();
            for &i in &self.schema.stored {
                let dst = buffers.next().unwrap();
                dst.copy_from_slice(&values[i].to_le_bytes()[..dst.len()]);
            }
            buffers.next().unwrap().copy_from_slice(bytes);
            debug_assert!(buffers.next().is_none());
        }
        Ok(match row.submit().inspect_err(|_| self.failed = true)? {
            RowStatus::Buffered => Offer::Buffered,
            RowStatus::Accepted => Offer::Accepted,
        })
    }

    pub fn status(&self) -> Receipt {
        let counts = self
            .writer
            .as_ref()
            .map_or(self.terminal, RowWriter::counts);
        let c = counts.progress;
        Receipt {
            name: self.route.name.clone(),
            offered: counts.offered,
            buffered: counts.buffered,
            invalid: self.invalid,
            full: self.full,
            discarded: 0,
            sequence_discontinuities: self.sequence_discontinuities,
            accepted: c.accepted,
            released: c.released,
            written: c.written,
            published: c.published,
            durable: c.durable,
            rejected: c.rejected,
            source_tail_known: false,
        }
    }

    /// Drain off the capture path. Even a failed drain consumes the writer.
    pub fn stop(&mut self) -> Result<()> {
        if let Some(writer) = self.writer.take() {
            self.terminal = writer.counts();
            self.terminal = writer.finish().inspect_err(|_| self.failed = true)?;
        }
        let c = self.terminal.progress;
        ensure!(
            !self.failed
                && self.terminal.buffered == 0
                && c.accepted == c.released
                && c.accepted == c.written
                && c.accepted == c.published
                && c.accepted == c.durable
                && c.rejected == self.full + self.invalid
                && c.accepted + c.rejected == self.terminal.offered,
            "failed or incomplete drain"
        );
        Ok(())
    }
}

pub struct Observation {
    root: PathBuf,
    feeds: Vec<Feed>,
}

fn publish(root: &Path, name: &str, value: &impl Serialize) -> Result<()> {
    let temp = root.join(format!(".{name}.part"));
    let mut file = File::create_new(&temp)?;
    serde_json::to_writer(&mut file, value)?;
    file.write_all(b"\n")?;
    file.sync_all()?;
    fs::rename(temp, root.join(name))?;
    File::open(root)?.sync_all()?;
    Ok(())
}

impl Observation {
    pub fn open(session: &VortexSession, root: &Path, profile: Profile) -> Result<Self> {
        profile.validate()?;
        fs::create_dir(root)?;
        publish(root, "profile.json", &profile)?;
        let dataset = Dataset::create(root.join("dataset"), 0)?;
        let feeds = profile
            .feeds
            .into_iter()
            .map(|route| Feed::open(&dataset, session, route))
            .collect::<Result<_>>()?;
        Ok(Self {
            root: root.to_owned(),
            feeds,
        })
    }
    pub fn feeds(&mut self) -> &mut [Feed] {
        &mut self.feeds
    }

    /// No receipt if acquisition failed or any worker failed to drain.
    pub fn finish(mut self) -> Result<Vec<Receipt>> {
        let mut error = None;
        for feed in &mut self.feeds {
            if let Err(e) = feed.stop() {
                error = Some(e);
            }
        }
        if let Some(e) = error {
            return Err(e);
        }
        let receipts: Vec<_> = self.feeds.iter().map(Feed::status).collect();
        publish(&self.root, "stop.json", &receipts)?;
        Ok(receipts)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use vortex::{
        VortexSessionDefault,
        io::{
            runtime::{BlockingRuntime, current::CurrentThreadRuntime},
            session::RuntimeSessionExt,
        },
    };

    #[test]
    fn cancelled_fill_is_replaced_before_submission() -> Result<()> {
        let runtime = CurrentThreadRuntime::new();
        let session = VortexSession::default().with_handle(runtime.handle());
        let temp = tempfile::tempdir_in("/dev/shm")?;
        let root = temp.path().join("run");
        let mut plan: Profile = serde_json::from_str(include_str!("../examples/two-feeds.json"))?;
        plan.feeds.truncate(1);
        plan.feeds[0].block_rows = 4;
        let mut run = Observation::open(&session, &root, plan)?;
        let feed = &mut run.feeds()[0];
        let facts = Facts::default();
        assert_eq!(feed.offer(1, &facts, &[1; 12])?, Offer::Buffered);
        {
            let mut row = feed.writer.as_mut().unwrap().try_acquire(100)?.unwrap();
            for field in row.buffers() {
                field.fill(0xff);
            }
        }
        assert_eq!(feed.status().offered, 1);
        assert_eq!(feed.offer(2, &facts, &[2; 12])?, Offer::Buffered);
        assert_eq!(run.finish()?[0].durable, 2);
        let table = Dataset::open(root.join("dataset"))?.table(&session, "grid")?;
        let index = table.time_index()?;
        for (name, expected) in [
            ("ordinal", 2u64.to_le_bytes().to_vec()),
            ("sequence", vec![0; 8]),
            ("payload", vec![2; 12]),
        ] {
            let mut reader = runtime.block_on(index.batches(&session, name, &[], 1))?;
            let mut got = vec![0; expected.len()];
            reader.read_into(&index, &[1], &mut got)?;
            assert_eq!(got, expected);
        }
        Ok(())
    }
}
