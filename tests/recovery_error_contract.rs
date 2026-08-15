// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use fjall::RecoveryCommitProgress;

#[test]
fn recovery_commit_progress_default_is_exposed_through_every_getter() {
    let progress = RecoveryCommitProgress::default();

    assert_eq!(0, progress.journal_repairs_completed());
    assert!(!progress.active_journal_ready());
    assert!(!progress.metadata_tree_finished());
    assert_eq!(0, progress.application_trees_finished());
    assert_eq!(0, progress.orphan_keyspaces_retired());
    assert_eq!(0, progress.sealed_journals_retired());
    assert_eq!(0, progress.runtime_keyspaces_installed());
    assert_eq!(0, progress.recovered_maintenance_items());
    assert_eq!(0, progress.workers_started());
    assert!(!progress.recovery_wake_published());
}
