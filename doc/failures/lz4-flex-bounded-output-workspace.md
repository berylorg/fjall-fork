# Scope

Fjall Phase 5 LZ4 journal-record encoding under the independent encoded-record byte ceiling.

# Invalidated Approach

Cap the output slice passed to `lz4_flex::block::compress_into` at the configured remaining encoded
record bytes, then classify `CompressError::OutputTooSmall` as the typed encoded-record denial.

# Evidence

`lz4_flex` 0.13.1 checks that the supplied output capacity is at least
`get_maximum_output_size(input.len())` before compression begins. It returns `OutputTooSmall` for
every smaller slice even when the deterministic compressed output would fit.

The bounded-slice experiment compiled, but the focused all-feature nextest run failed both the
compressible exact-limit case and the incompressible exact-limit case. Their actual encoded records
fit the configured limits, while `compress_into` rejected the smaller-than-worst-case workspaces.

# Why It Failed

The dependency API couples output workspace capacity to a decoded-input worst case rather than the
actual encoded extent. Fjall therefore cannot both admit actual exact-limit compressed records and
bound its workspace by the encoded-record policy through that API. Allocating the dependency's
worst case first and checking actual output afterward violates pre-allocation admission and retains
decoded-size-derived capacity after denial.

# Course Correction

The failed bounded-slice change was removed and the last passing encoder restored. Phase 5 was kept
blocked rather than weakening the configured ceiling or silently changing journal compression.

Resolution requires an explicit architecture choice: add a bounded/exact block-compression API in
a maintained `lz4_flex` fork, implement and own an equivalent encoder inside Fjall, or change the
authoritative policy semantics to permit decoded-worst-case compression workspace. The first option
best preserves the journal format and current compression behavior but expands the maintained fork
set.

The Operator selected the independent fork. Its 0.13.1-based `lz4_flex-fork` branch now provides an
independently accepted one-pass bounded API with byte parity and exact required-capacity reporting;
Fjall Phase 5 consumes that local API. The first integration review found two remaining defects:
Fjall selected a plain record from LZ4's worst-case extent before asking for the exact extent, and
plain/clear framing could trigger amortized record-buffer growth beyond the admitted workspace.

The corrected writer uses worst-case extent only to cap workspace sizing; exact bounded-compressor
extent alone decides encoded-length-field representability. Plain, compressed, and clear records
prepare one admitted reusable workspace, while fixed-size journal framing uses stack buffers.
Focused and full verification pass, and fresh independent completion review accepted the complete
Phase 5 boundary without findings.

Phase 105 later exposed one missing consequence: a successful compressed result could be larger
than its plain value while still satisfying the encoded-record policy. A public conservative
journal-append footprint therefore could not use the plain encoded extent as its upper bound. The
accepted correction selects compressed bytes only when they are strictly smaller than the plain
value; otherwise the unchanged plain journal record is written. This preserves the storage format
while making the format-owned footprint bound true for incompressible input.

# Affected Work

- `doc/plan.md` Phase 5 is finished and compacted; Phase 6 has no unresolved compressor prerequisite.
- Exact-limit, one-over, incompressible, denial rollback, retained-workspace, and allocation-free
  representability-boundary tests cover the selected replacement.
- Phase 105 adds encoder-coupled footprint and incompressible-expansion selection proofs so the
  public append bound cannot drift from writer behavior.
- The local fork remains a separately versioned AIPM and Git project beneath `crates/lz4_flex`.

# Remaining Risk

Future compressor upgrades must preserve journal byte compatibility, exact required-capacity
reporting, and the absence of a second content-sized output or temporary workspace. The accepted
fork tests and Fjall integration tests now guard those properties.
