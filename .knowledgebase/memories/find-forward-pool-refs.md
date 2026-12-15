---
id: find-forward-pool-refs
title: Forward pool references are legal within a native chunk; definitions must land before END_OF_PARTITION
kind: finding
tags: [pools, streaming, decision, writer, reader]
applies_to: [doc/TraceContainerFormat.md, doc/tcf-rfc.md, doc/writer-design.md, validators/, benchmarks/]
source: early-adopter-feedback/deferred-string-table
status: active
recorded: 2026-12-15
valid_at: 2026-12-15
---


An early adopter (Ruby writer) asked two things: whether VIREL is meant for
sample-by-sample streaming rather than minute-scale buffering, and whether a
writer may cite a string-table key before emitting the string (reserve id 1
now, define it later). Decisions, both recorded in the draft (§3.9.6
streaming granularity, §4.4/§5.4 forward pool references) and mirrored in
the RFC:

- The chunk is the pool/metadata unit, not the visibility unit. Events
  append to the open chunk and a live reader consumes each as it arrives;
  batching is writer/sink policy. Rotation cost (find-rotation-amortization)
  is a writer sizing decision, never a visibility requirement.
- In a native chunk an event MAY cite a pool key whose definition arrives in
  a LATER state snapshot of the same chunk. Definitions MUST land in the
  same chunk: by END_OF_PARTITION every key cited in a COMPLETE chunk is
  defined. Live readers hold a pending value until the defining snapshot
  arrives; a reference unresolved at its chunk's end is reported as
  unresolved — never silently null — and in a truncated chunk is lost with
  the tail (§3.9.4). Cross-chunk forward references remain invalid (§5.4
  chunk-valid pools); the JFR annex stays byte-frozen.

Constraints honored: entries keep FULL payload (skipping stays re-parse
free), the pooled-ref encoding split is untouched, and ("@key", k) markers
for non-string pools already deferred resolution to consumers — the change
only makes string POOL-REFs equally late-binding. Reservation (a writer
handing out keys before wiring definitions) stays a writer-internal concept:
registration handles and wire pool keys remain different things
(find-writer-encoding-direction). Coexists with find-pool-skip (per-pool
snapshot shape) and find-rotation-amortization (cadence cost): this memory
adds the definition-ordering rule, it does not change the snapshot shape or
the cadence findings.

Proof: tcf_reader resolves forward references at chunk end and reports
still-unresolved ones; generation_writer gained --deferred-definitions
(events committed before their definitions' snapshots, both value pools and
stack/method pools); validate_generation_output checks chunk-scoped
resolution in that mode; gate 7 runs the deferred writer through a FIFO and
a file, validates the output, and checks a live-tail cut between an event
and its definitions leaves the reference unresolved without a parse error.
