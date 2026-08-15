// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use crate::keyspace::config::{DecodeConfig, EncodeConfig};
use byteorder::WriteBytesExt;

impl EncodeConfig for crate::config::FilterPolicy {
    fn encode(&self) -> crate::Slice {
        let mut v = vec![];

        // NOTE: Policies are limited to 255 entries
        #[expect(clippy::cast_possible_truncation)]
        #[expect(clippy::expect_used)]
        v.write_u8(self.len() as u8)
            .expect("cannot fail writing into a vec");

        for item in self.iter() {
            match item {
                crate::config::FilterPolicyEntry::None => {
                    v.write_u8(0).expect("cannot fail writing into a vec");
                }
                crate::config::FilterPolicyEntry::Bloom(bloom) => {
                    v.write_u8(1).expect("cannot fail writing into a vec");

                    match bloom {
                        crate::config::BloomConstructionPolicy::BitsPerKey(bits) => {
                            v.write_u8(0).expect("cannot fail writing into a vec");
                            v.write_f32::<byteorder::LittleEndian>(*bits)
                                .expect("cannot fail writing into a vec");
                        }
                        crate::config::BloomConstructionPolicy::FalsePositiveRate(fpr) => {
                            v.write_u8(1).expect("cannot fail writing into a vec");
                            v.write_f32::<byteorder::LittleEndian>(*fpr)
                                .expect("cannot fail writing into a vec");
                        }
                    }
                }
            }
        }

        v.into()
    }
}

impl DecodeConfig for crate::config::FilterPolicy {
    fn decode(bytes: &[u8]) -> crate::Result<Self> {
        let (item_count, mut remaining) =
            bytes.split_first().ok_or(crate::Error::unrecoverable())?;
        if *item_count == 0 {
            return Err(crate::Error::unrecoverable());
        }

        let mut policy = Vec::with_capacity(usize::from(*item_count));
        for _ in 0..*item_count {
            let (tag, next) = remaining
                .split_first()
                .ok_or(crate::Error::unrecoverable())?;
            remaining = next;
            match tag {
                0 => policy.push(crate::config::FilterPolicyEntry::None),
                1 => {
                    let (policy_type, next) = remaining
                        .split_first()
                        .ok_or(crate::Error::unrecoverable())?;
                    let encoded: [u8; size_of::<f32>()] = next
                        .get(..size_of::<f32>())
                        .and_then(|value| value.try_into().ok())
                        .ok_or(crate::Error::unrecoverable())?;
                    remaining = next
                        .get(size_of::<f32>()..)
                        .ok_or(crate::Error::unrecoverable())?;

                    let value = f32::from_le_bytes(encoded);
                    if !value.is_finite() {
                        return Err(crate::Error::unrecoverable());
                    }
                    let bloom = match policy_type {
                        0 if value >= 0.0 => {
                            crate::config::BloomConstructionPolicy::BitsPerKey(value)
                        }
                        1 if value >= 0.0 && value < 1.0 => {
                            crate::config::BloomConstructionPolicy::FalsePositiveRate(value)
                        }
                        _ => return Err(crate::Error::unrecoverable()),
                    };
                    policy.push(crate::config::FilterPolicyEntry::Bloom(bloom));
                }
                _ => return Err(crate::Error::unrecoverable()),
            }
        }

        if !remaining.is_empty() {
            return Err(crate::Error::unrecoverable());
        }

        Ok(Self::new(policy))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_log::test;

    #[test]
    fn roundtrip_filter_policy() -> crate::Result<()> {
        let policy = crate::config::FilterPolicy::new([
            crate::config::FilterPolicyEntry::Bloom(
                crate::config::BloomConstructionPolicy::BitsPerKey(10.0),
            ),
            crate::config::FilterPolicyEntry::Bloom(
                crate::config::BloomConstructionPolicy::FalsePositiveRate(0.01),
            ),
            crate::config::FilterPolicyEntry::Bloom(
                crate::config::BloomConstructionPolicy::FalsePositiveRate(0.0),
            ),
            crate::config::FilterPolicyEntry::None,
        ]);

        let encoded = policy.encode();
        let decoded = crate::config::FilterPolicy::decode(&encoded)?;

        assert_eq!(policy, decoded);
        Ok(())
    }
}
