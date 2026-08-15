// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use super::{
    raw_identity::{raw_value_offset, RawBatchRecord},
    raw_journal::read_item_kinds,
};
use lsm_tree::CompressionType;
use std::io::{Read, Seek, SeekFrom};

#[derive(Default)]
pub(super) struct RawDecodeWorkspace {
    encoded_value: Vec<u8>,
    decoded_value: Vec<u8>,
}

pub(super) fn validate_batch_decoding<R: Read + Seek>(
    reader: &mut R,
    workspace: &mut RawDecodeWorkspace,
    records: &[RawBatchRecord],
) -> crate::Result<bool> {
    let return_position = reader.stream_position()?;
    let result = (|| {
        for record in records {
            let RawBatchRecord::Item(item) = record else {
                continue;
            };
            let (_, compression) = read_item_kinds(reader, item)?;
            match compression {
                CompressionType::None => {}
                #[cfg(feature = "lz4")]
                CompressionType::Lz4 => {
                    let encoded_len = usize::try_from(item.encoded_value_len)
                        .map_err(|_| crate::Error::unrecoverable())?;
                    let decoded_len = usize::try_from(item.decoded_value_len)
                        .map_err(|_| crate::Error::unrecoverable())?;
                    resize_zeroed(&mut workspace.encoded_value, encoded_len)?;
                    resize_zeroed(&mut workspace.decoded_value, decoded_len)?;
                    #[cfg(feature = "test-faults")]
                    crate::test_faults::observe_recovery_record_workspace(
                        0,
                        workspace.encoded_value.capacity(),
                        workspace.decoded_value.capacity(),
                    );
                    reader.seek(SeekFrom::Start(raw_value_offset(item)?))?;
                    match reader.read_exact(&mut workspace.encoded_value[..encoded_len]) {
                        Ok(()) => {}
                        Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => {
                            return Ok(false);
                        }
                        Err(error) => return Err(error.into()),
                    }
                    let Ok(actual_len) = lz4_flex::decompress_into(
                        &workspace.encoded_value,
                        &mut workspace.decoded_value,
                    ) else {
                        return Ok(false);
                    };
                    if actual_len != decoded_len {
                        return Ok(false);
                    }
                }
            }
        }
        Ok(true)
    })();
    reader.seek(SeekFrom::Start(return_position))?;
    result
}

pub(super) fn resize_zeroed(bytes: &mut Vec<u8>, len: usize) -> crate::Result<()> {
    if bytes.capacity() < len {
        bytes
            .try_reserve_exact(len.saturating_sub(bytes.len()))
            .map_err(|_| crate::Error::unrecoverable())?;
    }
    bytes.resize(len, 0);
    Ok(())
}
