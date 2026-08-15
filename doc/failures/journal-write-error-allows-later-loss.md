# Journal Write Errors Cannot Remain Nonterminal

## Invalidated Approach

Propagating a failed live `write_raw`, `write_batch`, or `write_clear` call while leaving the
database writable is not safe. Reserving memtable residency before the journal does not change
that conclusion.

## Evidence

Batch encoding writes a start marker, individual records, and an end marker through a buffered
writer. An I/O error can leave an uncertain cursor and buffered suffix before the end marker. A
later append may appear successful, but recovery repairs the unterminated batch back to the prior
complete boundary and therefore discards that later append as well.

A complete journal clear followed by a precommit tree-clear failure has the related inverse
problem: later in-memory writes could succeed, while reopen replays the earlier clear and produces
a different state.

## Decision

Every live journal mutation error poisons the database before the journal mutex is released, keeps
the original failure provenance, and consumes no prospective memtable reservation. A precommit
tree-clear failure after a journal clear is also terminal. Background journal rotation is
suppressed once poison is visible. Online seek, truncate, or writer replacement is not attempted;
staged reopen owns checksum validation and repair to the last complete batch boundary.

Deterministic fault coverage and richer ambiguous-outcome reporting remain later Fjall work, but
no live path may append after an uncertain journal tail.
