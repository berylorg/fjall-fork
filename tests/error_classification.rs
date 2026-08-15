#![cfg(feature = "test-faults")]

use fjall::{CommitState, ErrorClass, StorageResource};

#[cfg(feature = "test-faults")]
mod support;

#[cfg(feature = "test-faults")]
fn expect_keyspace_error(result: fjall::Result<fjall::Keyspace>, context: &str) -> fjall::Error {
    match result {
        Ok(_) => panic!("{context}"),
        Err(error) => error,
    }
}

fn expected_dependency(name: &str) -> (ErrorClass, Option<CommitState>) {
    match name {
        "io" => (ErrorClass::Io(std::io::ErrorKind::PermissionDenied), None),
        "decompress" => (ErrorClass::Corruption, None),
        "read_limit" => (
            ErrorClass::PolicyDenied {
                resource: StorageResource::EncodedBlockBytes,
                requested: 5,
                limit: 4,
            },
            None,
        ),
        "memtable_limit" => (
            ErrorClass::PolicyDenied {
                resource: StorageResource::MemtablePayloadBytes,
                requested: 7,
                limit: 6,
            },
            None,
        ),
        "foreign_memtable" => (ErrorClass::KeyspaceIdentity, None),
        "cleanup" => (ErrorClass::Integrity, Some(CommitState::NotCommitted)),
        "manifest_durability"
        | "manifest_maintenance"
        | "prepared_open_committed"
        | "flush_durability"
        | "flush_maintenance"
        | "clear_durability"
        | "clear_maintenance"
        | "ingestion_durability" => (ErrorClass::Durability, Some(CommitState::Committed)),
        "ingestion_aborted_after_flush_commit" | "ingestion_aborted_after_flush" => {
            (ErrorClass::Durability, Some(CommitState::NotCommitted))
        }
        "checksum" => (ErrorClass::Integrity, None),
        "invalid_version"
        | "invalid_tag"
        | "invalid_trailer"
        | "invalid_header"
        | "invalid_block_length"
        | "utf8" => (ErrorClass::Corruption, None),
        "invalid_key_length"
        | "invalid_value_length"
        | "compaction_cancelled"
        | "cursor_terminated"
        | "ingestion_terminated"
        | "ingestion_memtables_not_empty"
        | "unrecoverable" => (ErrorClass::Other, None),
        unexpected => panic!("missing dependency expectation for {unexpected}"),
    }
}

#[test]
fn every_dependency_outcome_maps_to_fjall_semantics() {
    let cases = fjall::error_whitebox::dependency_error_cases();
    assert_eq!(30, cases.len());

    for (name, error) in cases {
        let (class, commit_state) = expected_dependency(name);
        assert_eq!(class, error.class(), "{name}");
        assert_eq!(commit_state, error.commit_state(), "{name}");
    }
}

#[test]
fn unknown_dependency_outcomes_remain_conservative() {
    let (read, mutation) = fjall::error_whitebox::unknown_dependency_outcomes();

    assert_eq!(ErrorClass::Other, read.class());
    assert_eq!(None, read.commit_state());
    assert_eq!(ErrorClass::Other, mutation.class());
    assert_eq!(Some(CommitState::Indeterminate), mutation.commit_state());
}

#[test]
fn every_dependency_policy_resource_maps_exactly() {
    for (name, resource, error) in fjall::error_whitebox::dependency_resource_cases() {
        assert_eq!(
            ErrorClass::PolicyDenied {
                resource,
                requested: 9,
                limit: 8,
            },
            error.class(),
            "{name}"
        );
        assert_eq!(None, error.commit_state(), "{name}");
    }
}

#[test]
fn dependency_diagnostics_never_expose_dependency_errors() {
    use std::error::Error as _;

    for (name, error) in fjall::error_whitebox::dependency_error_cases() {
        let mut source = error.source();
        while let Some(current) = source {
            assert!(
                current.downcast_ref::<lsm_tree::Error>().is_none(),
                "{name} exposed lsm_tree::Error"
            );
            source = current.source();
        }
    }
}

fn expected_outer(name: &str) -> (ErrorClass, Option<CommitState>) {
    match name {
        "invalid_storage_policy" | "database_path_not_absolute" => {
            (ErrorClass::Configuration, None)
        }
        "policy_denied" => (
            ErrorClass::PolicyDenied {
                resource: StorageResource::EncodedJournalRecordBytes,
                requested: 5,
                limit: 4,
            },
            None,
        ),
        "io" => (ErrorClass::Io(std::io::ErrorKind::PermissionDenied), None),
        "recovery_commit" | "recovery_followup" => {
            (ErrorClass::Integrity, Some(CommitState::Indeterminate))
        }
        "cleanup" => (ErrorClass::Integrity, Some(CommitState::NotCommitted)),
        "background_maintenance"
        | "maintenance_followup"
        | "maintenance_channel_closed"
        | "maintenance_shutdown"
        | "maintenance_worker_panicked"
        | "maintenance_generation_exhausted" => (
            ErrorClass::MaintenanceTerminal,
            Some(CommitState::Indeterminate),
        ),
        "catalog_maintenance" => (
            ErrorClass::MaintenanceTerminal,
            Some(CommitState::Committed),
        ),
        "journal_corruption" | "invalid_version" | "decompress" | "invalid_trailer"
        | "invalid_tag" => (ErrorClass::Corruption, None),
        "journal_checksum" => (ErrorClass::Integrity, None),
        "poisoned" => (ErrorClass::Poisoned, Some(CommitState::Indeterminate)),
        "foreign_keyspace" => (ErrorClass::KeyspaceIdentity, None),
        "database_already_exists"
        | "database_missing"
        | "invalid_keyspace_name"
        | "keyspace_already_exists"
        | "keyspace_missing"
        | "locked"
        | "unrecoverable" => (ErrorClass::Other, None),
        unexpected => panic!("missing outer expectation for {unexpected}"),
    }
}

#[test]
fn every_fjall_outer_outcome_has_a_stable_mapping() {
    let cases = fjall::error_whitebox::outer_error_cases();
    assert_eq!(29, cases.len());

    for (name, error) in cases {
        let (class, commit_state) = expected_outer(name);
        assert_eq!(class, error.class(), "{name}");
        assert_eq!(commit_state, error.commit_state(), "{name}");
    }
}

#[test]
fn outer_compounds_do_not_flatten_nested_policy_denials() {
    for (name, error) in fjall::error_whitebox::outer_error_cases() {
        match name {
            "recovery_commit" => {
                assert_eq!(ErrorClass::Integrity, error.class());
                assert_eq!(Some(CommitState::Indeterminate), error.commit_state());
                assert_eq!(
                    Some(fjall::RecoveryCommitStage::DatabaseDirectoryReconciliation),
                    error.recovery_stage()
                );
                assert!(error.recovery_progress().is_some());
            }
            "cleanup" => {
                assert_eq!(ErrorClass::Integrity, error.class());
                assert_eq!(Some(CommitState::NotCommitted), error.commit_state());
            }
            "catalog_maintenance" => {
                assert_eq!(ErrorClass::MaintenanceTerminal, error.class());
                assert_eq!(Some(CommitState::Committed), error.commit_state());
            }
            _ => {}
        }
    }
}

#[test]
fn explicit_context_cannot_erase_a_known_commit() {
    let (_, committed) = fjall::error_whitebox::dependency_error_cases()
        .into_iter()
        .find(|(name, _)| *name == "manifest_durability")
        .expect("manifest fixture should exist");
    let committed = fjall::error_whitebox::with_commit_state(committed, CommitState::Indeterminate);
    assert_eq!(Some(CommitState::Committed), committed.commit_state());

    let (_, direct) = fjall::error_whitebox::outer_error_cases()
        .into_iter()
        .find(|(name, _)| *name == "policy_denied")
        .expect("policy fixture should exist");
    let direct = fjall::error_whitebox::with_commit_state(direct, CommitState::NotCommitted);
    assert_eq!(Some(CommitState::NotCommitted), direct.commit_state());
}

#[cfg(feature = "test-faults")]
#[test]
fn persist_preserves_io_kind_and_indeterminate_durability() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let db = fjall::Database::create(fjall::Config::new(
        support::storage_policy(),
        folder.path(),
    )?)?;

    let _fault = fjall::test_faults::fail_next_journal_persist();
    let error = db
        .persist(fjall::PersistMode::SyncAll)
        .expect_err("the injected persistence failure should surface");

    assert_eq!(
        ErrorClass::Io(std::io::ErrorKind::PermissionDenied),
        error.class()
    );
    assert_eq!(Some(CommitState::Indeterminate), error.commit_state());

    let health = db
        .health()
        .expect_err("persistence failure should poison later mutation health");
    assert_eq!(ErrorClass::Poisoned, health.class());
    assert_eq!(Some(CommitState::Indeterminate), health.commit_state());
    Ok(())
}

#[cfg(feature = "test-faults")]
#[test]
fn journal_write_failure_is_indeterminate_and_poisons_health() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let db = fjall::Database::create(fjall::Config::new(
        support::storage_policy(),
        folder.path(),
    )?)?;
    let keyspace = db.create_keyspace("items")?;

    let _fault = fjall::test_faults::fail_next_journal_write();
    let error = keyspace
        .insert("key", "value")
        .expect_err("the injected journal write failure must surface");
    assert!(matches!(error.class(), ErrorClass::Io(_)));
    assert_eq!(Some(CommitState::Indeterminate), error.commit_state());

    let health = db
        .health()
        .expect_err("the journal write failure must poison later mutation health");
    assert_eq!(ErrorClass::Poisoned, health.class());
    assert_eq!(Some(CommitState::Indeterminate), health.commit_state());
    Ok(())
}

#[cfg(feature = "test-faults")]
#[test]
fn batch_journal_write_failure_is_indeterminate() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let db = fjall::Database::create(fjall::Config::new(
        support::storage_policy(),
        folder.path(),
    )?)?;
    let keyspace = db.create_keyspace("items")?;
    let mut batch = support::write_batch(&db, 1, 3, 5, fjall::PersistMode::Buffer)?;
    batch.insert(&keyspace, support::owned(b"key"), support::owned(b"value"))?;

    let _fault = fjall::test_faults::fail_next_journal_write();
    let error = batch
        .commit()
        .expect_err("the injected batch journal write failure must surface");
    assert!(matches!(error.class(), ErrorClass::Io(_)));
    assert_eq!(Some(CommitState::Indeterminate), error.commit_state());
    Ok(())
}

#[cfg(feature = "test-faults")]
#[test]
fn catalog_publication_reports_precommit_and_committed_outcomes() -> fjall::Result<()> {
    use lsm_tree::test_faults::{arm_once, trigger, Fault};

    let folder = tempfile::tempdir()?;
    let db = fjall::Database::create(fjall::Config::new(
        support::storage_policy(),
        folder.path(),
    )?)?;

    let candidate_fault = arm_once(Fault::ManifestPostCommit, 1);
    let candidate = expect_keyspace_error(
        db.create_keyspace("rolled-back-candidate"),
        "committed candidate storage must remain unpublished catalog state",
    );
    assert_eq!(ErrorClass::Durability, candidate.class());
    assert_eq!(Some(CommitState::NotCommitted), candidate.commit_state());
    assert!(!db.keyspace_exists("rolled-back-candidate")?);
    assert!(trigger(Fault::ManifestPostCommit).is_ok());
    drop(candidate_fault);

    let precommit_fault = arm_once(Fault::ManifestPreCommit, 2);
    let precommit = expect_keyspace_error(
        db.create_keyspace("precommit"),
        "metadata publication must fail before commit",
    );
    assert!(matches!(precommit.class(), ErrorClass::Io(_)));
    assert_eq!(Some(CommitState::NotCommitted), precommit.commit_state());
    assert!(!db.keyspace_exists("precommit")?);
    assert!(trigger(Fault::ManifestPreCommit).is_ok());
    drop(precommit_fault);

    let committed_fault = arm_once(Fault::ManifestPostCommit, 2);
    let committed = expect_keyspace_error(
        db.create_keyspace("committed"),
        "metadata publication must report its committed durability failure",
    );
    assert_eq!(ErrorClass::Durability, committed.class());
    assert_eq!(Some(CommitState::Committed), committed.commit_state());
    assert!(db.keyspace_exists("committed")?);
    assert!(trigger(Fault::ManifestPostCommit).is_ok());
    drop(committed_fault);
    Ok(())
}

#[cfg(feature = "test-faults")]
#[test]
fn catalog_wake_failure_is_committed_maintenance() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let db = fjall::Database::create(fjall::Config::new(
        support::storage_policy(),
        folder.path(),
    )?)?;
    let wake_fault = fjall::test_faults::fail_next_maintenance_wake();

    let error = expect_keyspace_error(
        db.create_keyspace("committed"),
        "a failed catalog wake must surface after publication",
    );
    assert_eq!(ErrorClass::MaintenanceTerminal, error.class());
    assert_eq!(Some(CommitState::Committed), error.commit_state());
    assert!(db.keyspace_exists("committed")?);
    drop(wake_fault);
    Ok(())
}
