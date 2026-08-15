// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use crate::keyspace::config::{fixed_policy_payload, DecodeConfig, EncodeConfig};
use byteorder::{LittleEndian, WriteBytesExt};

impl EncodeConfig for crate::config::BlockSizePolicy {
    fn encode(&self) -> crate::Slice {
        let mut v = vec![];

        // NOTE: Policies are limited to 255 entries
        #[expect(clippy::cast_possible_truncation)]
        #[expect(clippy::expect_used)]
        v.write_u8(self.len() as u8)
            .expect("cannot fail writing into a vec");

        for item in self.iter() {
            #[expect(clippy::expect_used)]
            v.write_u32::<LittleEndian>(*item)
                .expect("cannot fail writing into a vec");
        }

        v.into()
    }
}

impl DecodeConfig for crate::config::BlockSizePolicy {
    fn decode(bytes: &[u8]) -> crate::Result<Self> {
        let (item_count, payload) = fixed_policy_payload(bytes, size_of::<u32>())?;
        let mut policy = Vec::with_capacity(item_count);
        for item in payload.chunks_exact(size_of::<u32>()) {
            let encoded: [u8; size_of::<u32>()] =
                item.try_into().map_err(|_| crate::Error::unrecoverable())?;
            policy.push(u32::from_le_bytes(encoded));
        }

        Ok(Self::new(policy))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_log::test;

    #[test]
    fn roundtrip_block_size_policy() -> crate::Result<()> {
        let policy = crate::config::BlockSizePolicy::new([1024, 2048, 4096]);
        let encoded = policy.encode();
        let decoded = crate::config::BlockSizePolicy::decode(&encoded)?;
        assert_eq!(policy, decoded);
        Ok(())
    }
}
