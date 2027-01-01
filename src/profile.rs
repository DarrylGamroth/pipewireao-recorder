use anyhow::{Result, ensure};
use pipewire::spa::{
    param::format::{ElementType, NdArrayFormat, NdArrayLayout},
    utils::Fraction,
};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use vortex::{
    VortexSessionDefault, dtype::PType, encodings::alp::ALPFloat, session::VortexSession,
};
use vortex_stream::prelude::{RecordingOptions, StreamOptions};
use vortex_stream::tensor_writer::pipeline::{Exponents, Pipeline};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Profile {
    pub max_input_bytes: usize,
    pub feeds: Vec<Route>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Route {
    pub name: String,
    pub element: Element,
    pub shape: Vec<u32>,
    pub layout: Layout,
    #[serde(default)]
    pub rate: Option<[u32; 2]>,
    #[serde(default)]
    pub axes: Vec<String>,
    #[serde(default)]
    pub units: Option<String>,
    #[serde(default)]
    pub schema: Option<String>,
    #[serde(default)]
    pub constants: std::collections::BTreeMap<String, i128>,
    #[serde(default)]
    pub widths: std::collections::BTreeMap<String, super::Width>,
    #[serde(default)]
    pub coalesce: bool,
    /// Publish buffered rows to trusted shared readers before encoding.
    #[serde(default)]
    pub preview_rows: bool,
    #[serde(default)]
    pub compression: std::collections::BTreeMap<String, Compression>,
    pub slots: usize,
    #[serde(default = "single")]
    pub block_rows: usize,
    pub rows_per_file: usize,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Layout {
    ColumnMajor,
    RowMajor,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Element {
    Bool8,
    U8,
    U16,
    U32,
    U64,
    I8,
    I16,
    I32,
    I64,
    F32,
    F64,
}

impl Element {
    pub(crate) fn types(self) -> (ElementType, PType) {
        match self {
            Self::Bool8 => (ElementType::Bool8, PType::U8),
            Self::U8 => (ElementType::U8, PType::U8),
            Self::U16 => (ElementType::U16Le, PType::U16),
            Self::U32 => (ElementType::U32Le, PType::U32),
            Self::U64 => (ElementType::U64Le, PType::U64),
            Self::I8 => (ElementType::I8, PType::I8),
            Self::I16 => (ElementType::I16Le, PType::I16),
            Self::I32 => (ElementType::I32Le, PType::I32),
            Self::I64 => (ElementType::I64Le, PType::I64),
            Self::F32 => (ElementType::F32Le, PType::F32),
            Self::F64 => (ElementType::F64Le, PType::F64),
        }
    }
}

/// Fixed, checked numeric plans. Omitted fields remain raw.
#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(tag = "codec", rename_all = "snake_case", deny_unknown_fields)]
pub enum Compression {
    Packed {
        bits: u8,
    },
    #[serde(rename = "zigzag")]
    ZigZag {
        bits: u8,
    },
    Delta {
        bits: u8,
    },
    Alp {
        bits: u8,
        exponent: u8,
        factor: u8,
        patches: usize,
    },
}

impl Compression {
    pub(crate) fn pipeline(self, ty: PType) -> Result<Pipeline> {
        let bits = match self {
            Self::Packed { bits }
            | Self::ZigZag { bits }
            | Self::Delta { bits }
            | Self::Alp { bits, .. } => bits,
        };
        ensure!(
            bits > 0 && usize::from(bits) < ty.byte_width() * 8,
            "invalid packing width for {ty}"
        );
        let packed = Pipeline::Packed(bits);
        let signed = || Pipeline::ZigZag(Pipeline::Packed(bits).into());
        Ok(match self {
            Self::Packed { .. } if ty.is_unsigned_int() => packed,
            Self::ZigZag { .. } if ty.is_signed_int() => signed(),
            Self::Delta { .. } if ty.is_int() => {
                Pipeline::Delta(if ty.is_signed_int() { signed() } else { packed }.into())
            }
            Self::Alp {
                exponent,
                factor,
                patches,
                ..
            } if ty.is_float() => {
                let max = if ty == PType::F32 {
                    f32::MAX_EXPONENT
                } else {
                    f64::MAX_EXPONENT
                };
                ensure!(exponent <= max && factor <= max, "invalid ALP exponents");
                Pipeline::Alp {
                    exponents: Exponents {
                        e: exponent,
                        f: factor,
                    },
                    patches,
                    integers: signed().into(),
                }
            }
            _ => anyhow::bail!("incompatible compression plan for {ty}"),
        })
    }
}

fn single() -> usize {
    1
}

impl Route {
    pub(crate) fn recording_options(&self) -> (StreamOptions, RecordingOptions) {
        let mut stream = StreamOptions::new(self.rows_per_file, self.block_rows);
        stream.io_depth = 1;
        let mut options = RecordingOptions::new(self.slots);
        options.coalesce = self.coalesce;
        options.preview_rows = self.preview_rows;
        (stream, options)
    }

    pub fn format(&self) -> Result<NdArrayFormat<Vec<u32>>> {
        let layout = match self.layout {
            Layout::ColumnMajor => NdArrayLayout::ColumnMajor,
            Layout::RowMajor => NdArrayLayout::RowMajor,
        };
        let rate = self.rate.map(|[num, denom]| Fraction { num, denom });
        Ok(NdArrayFormat::new(
            self.element.types().0,
            self.shape.clone(),
            layout,
            rate,
        )?)
    }
}

impl Profile {
    /// Validate the whole inventory before allocating a writer or creating output.
    pub fn validate(&self) -> Result<()> {
        ensure!((1..=64).contains(&self.feeds.len()), "expected 1–64 feeds");
        let mut names = HashSet::new();
        let mut bytes = 0u128;
        let mut session = None;
        for route in &self.feeds {
            ensure!(
                (1..=63).contains(&route.name.len())
                    && route
                        .name
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
                    && names.insert(&route.name),
                "invalid or duplicate feed name"
            );
            ensure!(
                (2..=4096).contains(&route.slots)
                    && (1..=65536).contains(&route.rows_per_file)
                    && route.block_rows > 0
                    && route.rows_per_file.is_multiple_of(route.block_rows),
                "invalid queue or rotation"
            );
            ensure!(
                route.shape.len() <= 8
                    && (route.axes.is_empty() || route.axes.len() == route.shape.len()),
                "invalid rank or axis count"
            );
            if let Some(schema) = &route.schema {
                ensure!(
                    !schema.is_empty() && !schema.contains('\0'),
                    "invalid schema identifier"
                );
            }
            let format = route.format()?;
            ensure!(format.byte_count() <= i32::MAX as usize, "array too large");
            let logical = (format.byte_count() as u128 + super::ROW_METADATA_BYTES as u128)
                * route.slots as u128
                * route.block_rows as u128;
            ensure!(
                logical <= self.max_input_bytes as u128,
                "input pool exceeds budget"
            );
            let (schema, dtype) = super::schema::Schema::new(route)?;
            bytes += if route.preview_rows {
                // Vortex accounts for the mapped header, per-column padding and
                // extra physical slots. Rate and duration do not affect pool size.
                let session = session.get_or_insert_with(VortexSession::default);
                let (stream, options) = route.recording_options();
                let capacity = if route.compression.is_empty() {
                    stream.recording_capacity_with(
                        session,
                        &dtype,
                        &vec![0; schema.pipelines.len()],
                        &options,
                        1,
                        1,
                    )?
                } else {
                    stream.pipeline_capacity_with(
                        session,
                        &dtype,
                        schema.pipelines,
                        &options,
                        1,
                        1,
                    )?
                };
                logical.max(capacity.input_pool_bytes as u128)
            } else {
                logical
            };
            ensure!(
                bytes <= self.max_input_bytes as u128,
                "input pool exceeds budget"
            );
        }
        Ok(())
    }
}
