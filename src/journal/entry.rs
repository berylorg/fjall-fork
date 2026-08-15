// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

#[cfg(test)]
use crate::Slice;
use crate::{file::MAGIC_BYTES, keyspace::InternalKeyspaceId};
#[cfg(test)]
use byteorder::ReadBytesExt;
use byteorder::{LittleEndian, WriteBytesExt};
#[cfg(test)]
use lsm_tree::{coding::Decode, UserKey, UserValue};
use lsm_tree::{coding::Encode, CompressionType, SeqNo, ValueType};
#[cfg(test)]
use std::io::Read;
use std::io::Write;

pub(crate) const ITEM_FIXED_BYTES: u64 = 1 + 1 + 1 + 8 + 2 + 4 + 4;
pub(crate) const CLEAR_BYTES: u64 = 1 + 8;
pub(crate) const START_BYTES: usize = 1 + 4 + 8;
pub(crate) const END_BYTES: usize = 1 + 8 + MAGIC_BYTES.len();
pub(crate) const ITEM_BODY_BYTES: usize = 1 + 1 + 8 + 2 + 4 + 4;
pub(crate) const CLEAR_BODY_BYTES: usize = 8;

pub(crate) fn checked_atomic_batch_append_bytes(
    record_count: u64,
    aggregate_key_value_bytes: u64,
) -> Option<u64> {
    if record_count == 0 {
        return (aggregate_key_value_bytes == 0).then_some(0);
    }

    let marker_bytes = u64::try_from(START_BYTES)
        .ok()?
        .checked_add(u64::try_from(END_BYTES).ok()?)?;
    let item_framing_bytes = ITEM_FIXED_BYTES.checked_mul(record_count)?;

    marker_bytes
        .checked_add(item_framing_bytes)?
        .checked_add(aggregate_key_value_bytes)
}

/// Journal entry. Every batch is composed as a Start, followed by N items, followed by an End.
///
/// - The start entry contains the numbers of items. If the numbers of items following doesn't match, the batch is broken.
///
/// - The end entry contains a checksum value. If the checksum of the items doesn't match that, the batch is broken.
///
/// - The end entry terminates each batch with the magic string: [`TRAILER_MAGIC`].
///
/// - If a start entry is detected, while inside a batch, the batch is broken.
#[derive(Debug, Eq, PartialEq)]
pub enum Entry {
    Start {
        item_count: u32,
        seqno: SeqNo,
    },
    #[cfg(test)]
    Item {
        keyspace_id: InternalKeyspaceId,
        key: UserKey,
        value: UserValue,
        value_type: ValueType,
        compression: CompressionType,
    },
    End(u64),
    Clear {
        keyspace_id: InternalKeyspaceId,
    },
}

pub fn serialize_marker_item<W: Write>(
    writer: &mut W,
    keyspace_id: InternalKeyspaceId,
    key: &[u8],
    value: &[u8],
    value_type: ValueType,
    compression: CompressionType,
) -> Result<(), lsm_tree::Error> {
    writer.write_u8(Tag::Item.into())?;

    writer.write_u8(u8::from(value_type))?;

    compression.encode_into(writer)?;

    let compressed_value = match compression {
        CompressionType::None => std::borrow::Cow::Borrowed(value),

        #[cfg(feature = "lz4")]
        CompressionType::Lz4 => {
            let compressed = lz4_flex::compress(value);
            std::borrow::Cow::Owned(compressed)
        }
    };

    // NOTE: Truncation is okay and actually needed
    writer.write_u64::<LittleEndian>(keyspace_id)?;

    // NOTE: Truncation is okay and actually needed
    #[expect(clippy::cast_possible_truncation)]
    writer.write_u16::<LittleEndian>(key.len() as u16)?;

    // NOTE: Truncation is okay and actually needed
    #[expect(clippy::cast_possible_truncation)]
    writer.write_u32::<LittleEndian>(value.len() as u32)?;

    // NOTE: Truncation is okay and actually needed
    #[expect(clippy::cast_possible_truncation)]
    writer.write_u32::<LittleEndian>(compressed_value.len() as u32)?;

    writer.write_all(key)?;

    writer.write_all(&compressed_value)?;

    Ok(())
}

pub enum Tag {
    Start = 1,
    Item = 2,
    End = 3,
    Clear = 4,
}

impl TryFrom<u8> for Tag {
    type Error = crate::Error;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        use Tag::{Clear, End, Item, Start};

        match value {
            1 => Ok(Start),
            2 => Ok(Item),
            3 => Ok(End),
            4 => Ok(Clear),
            _ => Err(crate::Error::invalid_tag("JournalMarkerTag", value)),
        }
    }
}

impl From<Tag> for u8 {
    fn from(val: Tag) -> Self {
        val as Self
    }
}

impl Entry {
    #[cfg(test)]
    pub fn encode_into_vec(&self) -> Vec<u8> {
        let mut buf = Vec::new();
        self.encode_into(&mut buf).expect("should encode");
        buf
    }

    pub(crate) fn encode_into<W: Write>(&self, writer: &mut W) -> Result<(), crate::Error> {
        #[cfg(test)]
        use Entry::Item;
        use Entry::{Clear, End, Start};

        match self {
            Start { item_count, seqno } => {
                writer.write_u8(Tag::Start.into())?;
                writer.write_u32::<LittleEndian>(*item_count)?;
                writer.write_u64::<LittleEndian>(*seqno)?;
            }
            #[cfg(test)]
            Item {
                keyspace_id,
                key,
                value,
                value_type,
                compression,
            } => {
                serialize_marker_item(writer, *keyspace_id, key, value, *value_type, *compression)
                    .map_err(crate::Error::from_storage_read)?;
            }
            End(val) => {
                writer.write_u8(Tag::End.into())?;
                writer.write_u64::<LittleEndian>(*val)?;

                // NOTE: Write some fixed trailer bytes so we know the end marker is fully written
                // Otherwise we couldn't know if the checksum value is maybe mangled
                // (only partially written, with the rest being padding zeroes)
                writer.write_all(MAGIC_BYTES)?;
            }
            Clear { keyspace_id } => {
                writer.write_u8(Tag::Clear.into())?;
                writer.write_u64::<LittleEndian>(*keyspace_id)?;
            }
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn decode_from<R: Read>(reader: &mut R) -> Result<Self, crate::Error> {
        match reader.read_u8()?.try_into()? {
            Tag::Start => {
                let item_count = reader.read_u32::<LittleEndian>()?;
                let seqno = reader.read_u64::<LittleEndian>()?;
                Ok(Self::Start { item_count, seqno })
            }
            Tag::Item => {
                let value_type = reader.read_u8()?;
                let value_type = value_type
                    .try_into()
                    .map_err(|()| crate::Error::invalid_tag("ValueType", value_type))?;

                let compression = CompressionType::decode_from(reader)
                    .map_err(crate::Error::from_storage_read)?;

                // Read keyspace ID
                let keyspace_id = reader.read_u64::<LittleEndian>()?;

                // Read key len
                let key_len = reader.read_u16::<LittleEndian>()?;

                // Read real value size
                let value_len = reader.read_u32::<LittleEndian>()?;

                // Read on-disk value size
                let on_disk_value_len = reader.read_u32::<LittleEndian>()?;

                let key = Slice::from_reader(reader, usize::from(key_len))?;

                let value = match compression {
                    CompressionType::None => {
                        debug_assert_eq!(value_len, on_disk_value_len);
                        Slice::from_reader(reader, on_disk_value_len as usize)?
                    }

                    #[cfg(feature = "lz4")]
                    CompressionType::Lz4 => {
                        let compressed_value =
                            Slice::from_reader(reader, on_disk_value_len as usize)?;

                        #[warn(unsafe_code)]
                        let mut value = unsafe { Slice::builder_unzeroed(value_len as usize) };

                        let size = lz4_flex::decompress_into(&compressed_value, &mut value)
                            .map_err(|e| {
                                log::error!("LZ4 decompression failed: {e}");
                                crate::Error::decompress(CompressionType::Lz4)
                            })?;

                        if size != value.len() {
                            log::error!("Decompressed size does not match expected value size");
                            return Err(crate::Error::decompress(CompressionType::Lz4));
                        }

                        Slice::from(value.freeze())
                    }
                };

                Ok(Self::Item {
                    keyspace_id,
                    key,
                    value,
                    value_type,
                    compression,
                })
            }
            Tag::End => {
                let checksum = reader.read_u64::<LittleEndian>()?;

                // Check trailer
                let mut magic = [0u8; MAGIC_BYTES.len()];
                reader.read_exact(&mut magic)?;

                if magic != MAGIC_BYTES {
                    return Err(crate::Error::invalid_trailer());
                }

                Ok(Self::End(checksum))
            }
            Tag::Clear => {
                let keyspace_id = reader.read_u64::<LittleEndian>()?;
                Ok(Self::Clear { keyspace_id })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_log::test;

    #[test]
    fn test_serialize_and_deserialize_success() -> crate::Result<()> {
        let item = Entry::Item {
            keyspace_id: 0,
            key: vec![1, 2, 3].into(),
            value: vec![].into(),
            value_type: ValueType::Value,
            compression: CompressionType::None,
        };

        let serialized_data = item.encode_into_vec();
        let mut reader = &serialized_data[..];
        let deserialized_item = Entry::decode_from(&mut reader)?;

        assert_eq!(item, deserialized_item);

        Ok(())
    }

    #[test]
    fn test_invalid_deserialize() {
        let invalid_data = [Tag::Start as u8; 1]; // Should be followed by a u32

        // Try to deserialize with invalid data
        let mut reader = &invalid_data[..];
        let result = Entry::decode_from(&mut reader);

        let error = result.expect_err("should error");
        assert_eq!(
            error.class(),
            crate::ErrorClass::Io(std::io::ErrorKind::UnexpectedEof)
        );
    }

    #[test]
    fn test_invalid_tag() {
        let invalid_data = [5u8; 1]; // Invalid tag

        // Try to deserialize with invalid data
        let mut reader = &invalid_data[..];
        let result = Entry::decode_from(&mut reader);

        let error = result.expect_err("should error");
        assert_eq!(error.class(), crate::ErrorClass::Corruption);
    }

    #[test]
    fn atomic_batch_append_calculation_matches_entry_encoder() {
        let items = [
            Entry::Item {
                keyspace_id: 7,
                key: vec![b'a', b'b'].into(),
                value: vec![b'c'].into(),
                value_type: ValueType::Value,
                compression: CompressionType::None,
            },
            Entry::Item {
                keyspace_id: 9,
                key: vec![b'd'].into(),
                value: vec![b'e', b'f', b'g'].into(),
                value_type: ValueType::Value,
                compression: CompressionType::None,
            },
        ];
        let payload_bytes = 7;
        let actual_bytes = Entry::Start {
            item_count: u32::try_from(items.len()).expect("test item count is representable"),
            seqno: 1,
        }
        .encode_into_vec()
        .len()
            + items
                .iter()
                .map(Entry::encode_into_vec)
                .map(|encoded| encoded.len())
                .sum::<usize>()
            + Entry::End(0).encode_into_vec().len();

        assert_eq!(
            Some(u64::try_from(actual_bytes).expect("test encoded bytes are representable")),
            checked_atomic_batch_append_bytes(2, payload_bytes),
        );
    }
}
