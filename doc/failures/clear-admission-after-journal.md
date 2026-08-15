# Clear Admission After Journal Publication

## Invalidated Approach

Fjall's live clear could first append and persist its durable journal intent, then call the
dependency's ordinary clear operation. A separate dependency preflight appeared sufficient to
discover version-history pressure before writing the journal.

## Why It Failed

The dependency owns the version write lock and snapshot-safe history retirement. A preflight that
returns before Fjall's journal step cannot keep that admitted base stable: flush, compaction, or
another publisher may consume the capacity before clear reacquires the dependency lock. Admitting
only after journal publication can therefore leave durable clear intent without the corresponding
tree publication, while retry, spare headroom, or connection-wide exclusion would not establish
the required per-tree atomic boundary.

## Retained Lesson

The dependency must expose one non-cloneable prepared clear that retains publication exclusion,
the empty candidate, exact discard, and admitted and reserved history capacity across Fjall's
journal durability step. Finishing publishes that prepared candidate; dropping it leaves the
installed tree unchanged. Fjall owns journal ordering, while lsm-tree owns the stable admission and
publication boundary. This is authoritative in both repositories' `doc/design.md` files and is
sequenced as nested lsm-tree Phase 22.

## Revalidation

Fjall Phase 18 completion review on 2026-07-27 found that the dependency-signature cutover had
regressed to the invalidated direct-clear ordering. The live path was corrected to prepare under
the journal-mutation lock before sequence allocation, retain the preparation through journal write
and required persistence, and finish only afterward. Both committed clear error variants complete
logical-charge retirement, sequence publication, and sealed-journal watermark invalidation.
