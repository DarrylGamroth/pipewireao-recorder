//! SDK 5 negotiation and capture. Only cold setup constructs or parses PODs.
use crate::{Facts, Feed, Offer, Route};
use anyhow::{Result, anyhow, ensure};
use pipewire::{
    buffer::Buffer,
    spa::{
        buffer::{ChunkFlags, DataType, meta::MetadataRecords},
        param::{
            Parameters,
            format::{NdArrayFormat, NdArrayLayout},
        },
        pod::{Object, Pod, Property, Value},
        sys,
    },
};

const RECORDS: [(u32, usize); 5] = [
    (sys::SPA_META_AcquisitionIdentity, 40),
    (sys::SPA_META_ExposureTiming, 24),
    (sys::SPA_META_ReferenceTimestamp, 24),
    (sys::SPA_META_OpticalChopping, 8),
    (sys::SPA_META_ElectricalTrigger, 8),
];

fn stride(format: &NdArrayFormat<Vec<u32>>) -> i64 {
    let shape = format.shape();
    let contiguous = if format.layout() == NdArrayLayout::ColumnMajor {
        shape[0]
    } else {
        shape[shape.len() - 1]
    };
    (format.byte_count() / format.element_count()) as i64 * i64::from(contiguous)
}

impl Route {
    pub fn parameters(&self) -> Result<Parameters> {
        let format = self.format()?;
        let mut properties = format.properties();
        if let Some(schema) = &self.schema {
            properties.push(Property::new(
                sys::SPA_FORMAT_NDARRAY_schema,
                Value::String(schema.clone()),
            ));
        }
        let mut params = Parameters::new([
            Value::Object(Object {
                type_: sys::SPA_TYPE_OBJECT_Format,
                id: sys::SPA_PARAM_EnumFormat,
                properties,
            }),
            Value::Object(Object {
                type_: sys::SPA_TYPE_OBJECT_ParamBuffers,
                id: sys::SPA_PARAM_Buffers,
                properties: vec![
                    Property::new(sys::SPA_PARAM_BUFFERS_blocks, Value::Int(1)),
                    Property::new(
                        sys::SPA_PARAM_BUFFERS_size,
                        Value::Long(format.byte_count() as i64),
                    ),
                    Property::new(sys::SPA_PARAM_BUFFERS_stride, Value::Long(stride(&format))),
                ],
            }),
        ]);
        for (id, size) in [(sys::SPA_META_Header, 32)].into_iter().chain(RECORDS) {
            params = params
                .with_metadata_record(id, size, false)
                .map_err(|e| anyhow!(e))?;
        }
        Ok(params)
    }

    // SPA fixation can wrap even a complete shape array in Choice(None).
    // Use the SDK's fixed-format parser, including duplicate-key checks.
    #[allow(unsafe_code)]
    pub fn matches(&self, pod: &Pod) -> bool {
        if !pod.is_object() {
            return false;
        }
        let Ok(expected) = self.format() else {
            return false;
        };
        let mut schema = std::ptr::null();
        // SAFETY: the live SDK callback lends the entire POD for this call.
        // All fields of spa_ndarray_info are integers. Zero unused dimensions
        // before the SDK fills the prefix. Neither parser retains a pointer.
        let mut info: sys::spa_ndarray_info = unsafe { std::mem::zeroed() };
        let parsed = unsafe {
            sys::spa_format_ndarray_parse(pod.as_raw_ptr(), &mut info) == 0
                && sys::spa_format_ndarray_parse_string(
                    pod.as_raw_ptr(),
                    sys::SPA_FORMAT_NDARRAY_schema,
                    &mut schema,
                ) == 0
        };
        if !parsed {
            return false;
        }
        let schema_ok = if schema.is_null() {
            self.schema.is_none()
        } else {
            let bytes = pod.as_bytes();
            let start = (schema as usize).wrapping_sub(bytes.as_ptr() as usize);
            let stored = bytes
                .get(start..)
                .and_then(|b| std::ffi::CStr::from_bytes_until_nul(b).ok());
            stored.is_some_and(|s| Some(s.to_bytes()) == self.schema.as_ref().map(String::as_bytes))
        };
        schema_ok
            && info.element_type == expected.element_type().as_raw()
            && info.layout == expected.layout().as_raw()
            && info.shape.get(..info.n_dimensions as usize) == Some(expected.shape())
            && [info.rate.num, info.rate.denom] == self.rate.unwrap_or([0, 0])
    }
}

fn metadata(records: MetadataRecords<'_>) -> Option<Facts> {
    let mut facts = Facts::default();
    if let Some(h) = records.header() {
        facts.present |= 1;
        facts.valid |= 1;
        facts.sequence = h.seq;
        facts.pts = h.pts;
        facts.dts_offset = h.dts_offset;
        facts.header_offset = h.offset;
        facts.header_flags = h.flags;
    }
    // No transport metadata or handles leave the lease. Reject unplanned facts
    // instead of silently discarding them or dumping an arbitrary native ABI.
    for record in records.iter() {
        let Some(bytes) = record.bytes() else {
            continue;
        };
        if record.type_id() == sys::SPA_META_Header {
            records.header()?;
            continue;
        }
        let mut start = 0;
        let mut found = false;
        for (i, (id, size)) in RECORDS.iter().copied().enumerate() {
            if record.type_id() == id && bytes.len() == size {
                let bit = 2 << i;
                facts.present |= bit;
                if record.validity()? {
                    facts.valid |= bit;
                }
                facts.records.0[start..start + size].copy_from_slice(bytes);
                found = true;
                break;
            }
            start += size;
        }
        if !found {
            return None;
        }
    }
    Some(facts)
}

fn span<'a>(
    data: &'a [u8],
    offset: u64,
    size: u64,
    step: i64,
    format: &NdArrayFormat<Vec<u32>>,
) -> Option<&'a [u8]> {
    if data.is_empty()
        || size != format.byte_count() as u64
        || (step != 0 && step != stride(format))
    {
        return None;
    }
    let first = (offset % data.len() as u64) as usize;
    data.get(first..first.checked_add(format.byte_count())?)
}

impl Feed {
    /// Caller owns the SDK lease. No borrow survives capture into recorder-owned storage.
    pub fn capture(&mut self, ingress_ns: i64, buffer: &mut Buffer<'_>) -> Result<Offer> {
        ensure!(
            self.writer.is_some() && !self.failed,
            "feed stopped or failed"
        );
        let Some(mut facts) = buffer.metadata_records(&[]).ok().and_then(metadata) else {
            return self.invalid();
        };
        let [plane] = buffer.datas_mut() else {
            return self.invalid();
        };
        if !matches!(plane.type_(), DataType::MemPtr | DataType::MemFd)
            || plane.as_raw().chunk.is_null()
        {
            return self.invalid();
        }
        let chunk = plane.chunk();
        if chunk
            .flags()
            .intersects(ChunkFlags::EMPTY | ChunkFlags::CORRUPTED)
        {
            return self.invalid();
        }
        facts.chunk_flags = chunk.flags().bits() as u32;
        facts.chunk_offset = chunk.offset();
        facts.stride = chunk.stride();
        let size = chunk.size();
        let Some(bytes) = plane
            .data()
            .and_then(|data| span(data, facts.chunk_offset, size, facts.stride, &self.format))
        else {
            return self.invalid();
        };
        self.offer(ingress_ns, &facts, bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Profile;

    #[test]
    fn valid_extent_only() {
        let profile: Profile =
            serde_json::from_str(include_str!("../examples/two-feeds.json")).unwrap();
        let format = profile.feeds[0].format().unwrap();
        let mut storage = [0xff; 16];
        storage[2..14].fill(5);
        assert_eq!(span(&storage, 18, 12, 4, &format), Some(&storage[2..14]));
        assert_eq!(span(&storage, 2, 12, 0, &format), Some(&storage[2..14]));
        assert!(span(&storage, 2, 11, 4, &format).is_none());
        assert!(span(&storage, 2, 12, 6, &format).is_none());
        assert!(span(&storage, 6, 12, 4, &format).is_none());
        assert!(span(&[], 0, 12, 4, &format).is_none());
    }
}
