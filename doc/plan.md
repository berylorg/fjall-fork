# Scope

Expose one checked Fjall-owned atomic-batch journal append footprint calculator, derived from the
authoritative journal encoder framing, without changing storage format or consumer policy.

# Phase 105: Journal append footprint boundary (finished)

Fjall now exposes a checked format-owned journal append footprint derived from the actual encoder;
LZ4 is retained only when strictly smaller than plain encoding. Full test-fault verification passes
251/251, focused independent re-review passes 15/15, checks/docs/format/diff validation pass, and the
completion reviewer closed all findings.
