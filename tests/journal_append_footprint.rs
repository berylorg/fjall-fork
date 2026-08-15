use fjall::{ErrorClass, JournalAppendFootprint};

#[test]
fn empty_batch_has_no_journal_append_footprint() -> fjall::Result<()> {
    let footprint = JournalAppendFootprint::try_from_batch_totals(0, 0, 0)?;

    assert_eq!(0, footprint.max_encoded_bytes());
    Ok(())
}

#[test]
fn footprint_includes_batch_and_item_framing() -> fjall::Result<()> {
    let footprint = JournalAppendFootprint::try_from_batch_totals(25, 1_328_212, 0)?;

    assert_eq!(1_328_763, footprint.max_encoded_bytes());
    Ok(())
}

#[test]
fn overflowing_totals_are_checked_configuration_errors() {
    let error = JournalAppendFootprint::try_from_batch_totals(1, u64::MAX, 1)
        .expect_err("aggregate key and value bytes must not wrap");

    assert_eq!(ErrorClass::Configuration, error.class());
    assert_eq!(None, error.commit_state());
}

#[test]
fn invalid_totals_are_checked_configuration_errors() {
    for (record_count, key_bytes, value_bytes) in [
        (0, 1, 0),
        (u64::from(u32::MAX) + 1, 0, 0),
        (1, u64::MAX, 1),
        (1, u64::MAX - 46, 0),
    ] {
        let error =
            JournalAppendFootprint::try_from_batch_totals(record_count, key_bytes, value_bytes)
                .expect_err("invalid totals must not produce a footprint");

        assert_eq!(ErrorClass::Configuration, error.class());
        assert_eq!(None, error.commit_state());
    }
}
