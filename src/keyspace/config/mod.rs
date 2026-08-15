// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

mod block_size;
mod compression;
mod filter;
mod hash_ratio;
mod pinning;
mod restart_interval;

pub trait EncodeConfig {
    fn encode(&self) -> crate::Slice;
}

pub trait DecodeConfig {
    fn decode(bytes: &[u8]) -> crate::Result<Self>
    where
        Self: Sized;
}

fn fixed_policy_payload(bytes: &[u8], item_width: usize) -> crate::Result<(usize, &[u8])> {
    let (item_count, payload) = bytes.split_first().ok_or(crate::Error::unrecoverable())?;
    if *item_count == 0 {
        return Err(crate::Error::unrecoverable());
    }

    let item_count = usize::from(*item_count);
    let expected_len = item_count
        .checked_mul(item_width)
        .ok_or(crate::Error::unrecoverable())?;
    if payload.len() != expected_len {
        return Err(crate::Error::unrecoverable());
    }

    Ok((item_count, payload))
}
