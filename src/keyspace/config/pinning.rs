// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use crate::keyspace::config::{fixed_policy_payload, DecodeConfig, EncodeConfig};
use byteorder::WriteBytesExt;

impl EncodeConfig for crate::config::PinningPolicy {
    fn encode(&self) -> crate::Slice {
        let mut v = vec![];

        // NOTE: Policies are limited to 255 entries
        #[expect(clippy::cast_possible_truncation)]
        #[expect(clippy::expect_used)]
        v.write_u8(self.len() as u8).expect("cannot fail");

        for item in self.iter() {
            #[expect(clippy::expect_used)]
            v.write_u8(u8::from(*item)).expect("cannot fail");
        }

        v.into()
    }
}

impl DecodeConfig for crate::config::PinningPolicy {
    fn decode(bytes: &[u8]) -> crate::Result<Self> {
        let (item_count, payload) = fixed_policy_payload(bytes, size_of::<u8>())?;
        let mut policy = Vec::with_capacity(item_count);
        for item in payload {
            match item {
                0 => policy.push(false),
                1 => policy.push(true),
                _ => return Err(crate::Error::unrecoverable()),
            }
        }

        Ok(Self::new(policy))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_log::test;

    #[test]
    fn roundtrip_pinning_policy() -> crate::Result<()> {
        let policy = crate::config::PinningPolicy::new([true, true, false]);
        let encoded = policy.encode();
        let decoded = crate::config::PinningPolicy::decode(&encoded)?;
        assert_eq!(policy, decoded);
        Ok(())
    }
}
