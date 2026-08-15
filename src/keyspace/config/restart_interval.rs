// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use crate::keyspace::config::{fixed_policy_payload, DecodeConfig, EncodeConfig};
use byteorder::WriteBytesExt;

impl EncodeConfig for crate::config::RestartIntervalPolicy {
    fn encode(&self) -> crate::Slice {
        let mut v = vec![];

        // NOTE: Policies are limited to 255 entries
        #[expect(clippy::cast_possible_truncation)]
        #[expect(clippy::expect_used)]
        v.write_u8(self.len() as u8)
            .expect("cannot fail writing into a vec");

        for item in self.iter() {
            #[expect(clippy::expect_used)]
            v.write_u8(*item).expect("cannot fail writing into a vec");
        }

        v.into()
    }
}

impl DecodeConfig for crate::config::RestartIntervalPolicy {
    fn decode(bytes: &[u8]) -> crate::Result<Self> {
        let (_, payload) = fixed_policy_payload(bytes, size_of::<u8>())?;
        if payload.contains(&0) {
            return Err(crate::Error::unrecoverable());
        }

        Ok(Self::new(payload.to_vec()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_log::test;

    #[test]
    fn roundtrip_restart_interval_policy() -> crate::Result<()> {
        let policy = crate::config::RestartIntervalPolicy::new([8, 12, 16]);
        let encoded = policy.encode();
        let decoded = crate::config::RestartIntervalPolicy::decode(&encoded)?;
        assert_eq!(policy, decoded);
        Ok(())
    }
}
