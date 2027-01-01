//! Compile the profile once. No name lookup, allocation or inference on capture.
use crate::{Facts, Route};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use vortex::{
    dtype::{DType, FieldName, Nullability::NonNullable, PType},
    temporal::datetime::{TimeUnit, Timestamp},
};
use vortex_stream::tensor_writer::pipeline::Pipeline;

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Width {
    U8,
    U16,
    U32,
    I32,
}

impl Width {
    fn physical(self) -> PType {
        match self {
            Self::U8 => PType::U8,
            Self::U16 => PType::U16,
            Self::U32 => PType::U32,
            Self::I32 => PType::I32,
        }
    }
}

const N: usize = 29;
type Values = [i128; N];

// Preserve every SDK 5 field, including reserved bits and invalid facts.
// Domain halves are consecutive little-endian words in wire order.
fn fields(f: &Facts) -> [(&'static str, PType, i128); N] {
    use PType::*;
    let b = &f.records.0;
    let word = |i: usize| u32::from_le_bytes(b[i..i + 4].try_into().unwrap()).into();
    let wide = |i: usize| u64::from_le_bytes(b[i..i + 8].try_into().unwrap()).into();
    [
        ("ordinal", U64, 0), // Filled by RowWriter.
        ("header_flags", U32, f.header_flags.into()),
        ("header_offset", U32, f.header_offset.into()),
        ("pts", I64, f.pts.into()),
        ("dts_offset", I64, f.dts_offset.into()),
        ("sequence", U64, f.sequence.into()),
        ("chunk_offset", U64, f.chunk_offset.into()),
        ("stride", I64, f.stride.into()),
        ("chunk_flags", U32, f.chunk_flags.into()),
        ("present", U32, f.present.into()),
        ("valid", U32, f.valid.into()),
        ("identity_flags", U32, word(0)),
        ("identity_reserved", U32, word(4)),
        ("domain_lo", U64, wide(8)),
        ("domain_hi", U64, wide(16)),
        ("generation", U64, wide(24)),
        ("acquisition_sequence", U64, wide(32)),
        ("exposure_flags", U32, word(40)),
        ("exposure_clock", U32, word(44)),
        (
            "exposure_start",
            I64,
            i64::from_le_bytes(b[48..56].try_into().unwrap()).into(),
        ),
        ("exposure_duration", U64, wide(56)),
        ("reference_clock", U32, word(64)),
        ("reference_reserved", U32, word(68)),
        ("reference_time", U64, wide(72)),
        ("reference_duration", U64, wide(80)),
        ("optical_flags", U32, word(88)),
        ("optical_class", U32, word(92)),
        ("trigger_flags", U32, word(96)),
        ("trigger_class", U32, word(100)),
    ]
}

pub(crate) struct Schema {
    pub pipelines: Vec<Pipeline>,
    pub ordinal: usize,
    pub stored: Vec<usize>,
    limits: Vec<(usize, i128, i128)>,
}

fn bounds(t: PType) -> (i128, i128) {
    let bits = t.byte_width() * 8;
    if matches!(t, PType::I32 | PType::I64) {
        (-(1 << (bits - 1)), (1 << (bits - 1)) - 1)
    } else {
        (0, (1 << bits) - 1)
    }
}

impl Schema {
    pub fn new(route: &Route) -> Result<(Self, DType)> {
        let mut constants = route.constants.clone();
        let mut widths = route.widths.clone();
        // Index zero is always the raw timestamp, including for compressed feeds.
        let mut compression = route.compression.clone();
        let mut pipelines = vec![Pipeline::Raw];
        let mut add_plan = |name: &str, ty| -> Result<()> {
            pipelines.push(match compression.remove(name) {
                Some(plan) => plan
                    .pipeline(ty)
                    .with_context(|| format!("{}.{}", route.name, name))?,
                None => Pipeline::Raw,
            });
            Ok(())
        };
        let mut columns = Vec::new();
        let mut stored = Vec::new();
        let mut ordinal = None;
        let mut limits = Vec::new();
        for (i, (name, ty, _)) in fields(&Facts::default()).into_iter().enumerate() {
            if name == "ordinal" {
                ensure!(
                    !constants.contains_key(name)
                        && !widths.contains_key(name)
                        && !route.compression.contains_key(name),
                    "ordinal must be a raw u64"
                );
                ordinal = Some(columns.len() + 1);
            } else if let Some(value) = constants.remove(name) {
                let (lo, hi) = bounds(ty);
                ensure!((lo..=hi).contains(&value), "invalid constant {name}");
                limits.push((i, value, value));
                continue;
            }
            let physical = if let Some(width) = widths.remove(name) {
                let p = width.physical();
                let (lo, hi) = bounds(p);
                ensure!(
                    p.byte_width() < ty.byte_width() && (lo < 0) == (bounds(ty).0 < 0),
                    "invalid width for {name}"
                );
                limits.push((i, lo, hi));
                p
            } else {
                ty
            };
            add_plan(name, physical)?;
            columns.push((name, DType::Primitive(physical, NonNullable)));
            if name != "ordinal" {
                stored.push(i);
            }
        }
        ensure!(
            constants.is_empty() && widths.is_empty(),
            "unknown or conflicting metadata field"
        );
        add_plan("payload", route.element.types().1)?;
        ensure!(
            compression.is_empty(),
            "compression requires a stored field: {:?}",
            compression.keys()
        );
        // Capacity planning and recording must use the same physical schema.
        let timestamp = Timestamp::new(TimeUnit::Nanoseconds, NonNullable);
        let shape = route.shape.iter().map(|&n| n as usize).collect();
        columns.push((
            "payload",
            super::tensor(route.element.types().1, shape, route.layout)?,
        ));
        let fields = std::iter::once(("timestamp", DType::Extension(timestamp.erased())))
            .chain(columns)
            .map(|(name, ty)| (FieldName::from(name), ty))
            .collect();
        let schema = Self {
            pipelines,
            ordinal: ordinal.context("missing source ordinal")?,
            stored,
            limits,
        };
        Ok((schema, DType::Struct(fields, NonNullable)))
    }

    pub fn values(&self, facts: &Facts) -> Option<Values> {
        let values = fields(facts).map(|(_, _, value)| value);
        self.limits
            .iter()
            .all(|&(i, lo, hi)| (lo..=hi).contains(&values[i]))
            .then_some(values)
    }
}
