# Ruby VIREL prototype review

**Not ready for a recording trial.** The pinned branch builds on Linux, but both the recording command and the standalone serializer test abort on invalid allocator arguments. No real capture was produced. The checked-in metadata decodes under the VIREL reference reader’s convention, but that convention disagrees with the draft’s native preamble.

## Scope

- Ruby [branch comparison][compare], pinned to base `652db646c5cba8e37ee180e9ce9e57da1dc9c80f` and head `06d99ded6dc7ddc9acb64e6f2042463bf8c2c724`. The merge base is `6a1df80aa001f3d8d2292e2231a2e8ccb719d7cc`; the branches have diverged. The review focuses on the [exporter change][change] and the capture, consumer, and serializer code it uses at that head. It does not attribute every difference in the compare to the exporter.
- Contract: [VIREL v0.1](TraceContainerFormat.md) at `633749228613b269f382637934898aad79551d90`. Scope is the finalized, uncompressed VIRL path and its writer correctness, not upload, VIRC, streaming chunks, or performance.

## Writer findings

### Blocker — Allocator arguments abort both paths

`miteruby_allocator_free` takes the **allocation pointer**, not the address of a pointer slot. It finds its allocation header immediately before the address it receives. The recorder constructs the worker at `record.rb:9`; the worker constructs the existing pprof serializer even for this local recording. That serializer calls `miteruby_allocator_free(&state->compressed_serialization_buffer)` in its constructor’s reset path. Linux reproduced `[BUG] Invalid miteruby allocation header` there, before sampling began. This call predates the exporter commit on the reviewed head; the requested base’s consumer uses the pointer-value API.

The new exporter independently repeats the mistake: its first preparation calls `miteruby_allocator_free(&state->events)` before assigning the detached queue. The address is non-null even when the slot contains `NULL`. The same error appears in its ensure, fork reset, and destructor. The standalone test reproduced the allocator abort at the first `test_varints` cleanup, before any chunk was written. Fix the affected shared and VIRL callers and explicitly clear the slots that must not outlive the allocation. Re-run the native gate and the real recorder before treating either path as usable.

Evidence: [worker initialization][worker-init], [pprof reset and constructor][pprof-alloc], [allocator contract][allocator], [VIRL preparation][prep], [VIRL cleanup][cleanup], [fork reset][fork], [destructor][destructor], and [native test cleanup][test-free].

### High — A rejected preparation discards the next batch

Source-traced; the allocator abort prevents an end-to-end test. The first `prepare_serialize` detaches a batch and releases the consumer mutex before encoding without the GVL. The consumer can then intern a second batch. If another thread calls `prepare_serialize` on the same serializer while the first is encoding, the shared preparation path zeroes `interned_events_pos` and clears the dedup indexes **before** checking `VIREL_NO_GVL`. The check raises, and the ensure clears the second batch’s metadata. Retrying after the first call finishes cannot recover that batch. The native concurrency test calls the availability check directly; it does not go through the destructive shared path. Reject a busy call before changing the consumer, and test that a queued second batch survives the rejection.

Evidence: [shared preparation and ensure][consumer], [availability check][busy], [no-GVL phase][cleanup], and [concurrency test][test-busy].

### Medium — Qualified frame names can lose characters

Source-traced; the encoding transformation was verified separately on Ruby 4.0.7. The frame helper copies the bytes of the owner and method name without carrying their string encodings. The writer then labels the assembled bytes UTF-8, so `write_string` skips transcoding and scrubs any bytes that are invalid UTF-8. A method defined as `café` in ISO-8859-1 has an instruction-sequence label with bytes `63 61 66 e9`. Marking the assembled name UTF-8 and scrubbing gives `ReviewProbe#caf�`; transcoding from the source encoding gives `ReviewProbe#café`. This creates a valid UTF-8 field with the wrong name. The test that sends an ISO-8859-1 Ruby string directly to `write_string` does not exercise the qualified-name path. Preserve the source encodings through assembly or transcode the components before assembly.

Evidence: [name assembly][names], [VIRL frame resolution][frame], [string writer][string], and [direct string tests][test-string].

## Format interoperability

**Native metadata preamble — draft/reference mismatch.** The [Ruby generator][metadata] emits `[typeId=0][startTicks=0][duration=0][metadataId=1][encodingId=0][XML-v2 payload]` after the size. The [reference reader][reader] reads that layout, and VIREL’s [benchmark generator](../benchmarks/gen_metadata.py#L82) emits it too. Draft [§5.2](TraceContainerFormat.md#52-metadata-event) explicitly names `metadataId` in the annex preamble, but its native layout puts the envelope immediately after the time words. Reading the checked-in 668-byte record from that literal offset yields encoding `1` (flat-binary), not `0` (XML-v2). Treating the envelope as omitted and starting XML-v2 there also fails. Using the reader’s extra ID slot consumes the exact record and yields nine declared types, including the sample and fieldless end marker. Resolve the native grammar and add a byte-level contract test shared with independent writers; do not remove the word from Ruby alone while the maintained reader requires it.

**`FINAL-CHUNK` — clarify what it promises after concatenation.** The exporter sets the flag on every returned chunk, documents concatenating those bytes unchanged, and its checker explicitly expects `0x8002` on each chunk. This is valid for individual completed files, and draft [§3.9](TraceContainerFormat.md#39-virl-files-and-the-vireljfr-chunk-stream-payloads) explicitly permits byte concatenation, so intermediate set bits are not grounds to reject a concatenation. They cannot also be treated as end-of-stream markers. [§3.9.3](TraceContainerFormat.md#393-chunk-live-write-protocol-seqlock) calls the bit the crash-versus-clean marker, and [§3.9.6](TraceContainerFormat.md#396-streaming-chunks-and-finalization-native-only-proposed) describes setting it on the last chunk when finalizing a stream. Define how a consumer interprets the bit in a concatenation and how an exporter building one stream publishes its final marker. The reference reader advances by chunk size, so decoding a concatenation does not verify clean-close semantics. See the [header writer][header], [concatenation instructions][concat], and [Ruby checker][checker].

**Other checked wire paths (source only).** The header uses `VIRL` 0.1, the native signature, a writer ID, and a 1 GHz tick rate. It fills the size and the metadata and last-snapshot offsets in memory before returning bytes. Pool keys are nonzero and local to the chunk; composite references use bare varints. Pool snapshots have zero relative ticks and backward links. The raw queue stamps accepted records under its producer lock; the encoder rejects decreasing timestamps and puts the cumulative sample summary after the samples and before the fieldless type-8 terminator. The integer writer uses the eight 7-bit groups plus raw ninth-byte form when needed. These checks do not substitute for decoding output from the full path. See [header and pools][header], [queue timestamp][queue-time], [sample and summary emission][emit], and [integer writer][varint].

## Verification

| Check | Result |
|---|---|
| `bundle exec rake compile` on Linux arm64, Ruby 4.0.10, GCC 14.2.0 | Built the native extension. Docker image: `ruby@sha256:d5115d88dd8b35eaea515d02f12c29aba5d2c4db287016914201b2f008a76476`. |
| `timeout 15s bundle exec ruby -Ilib tools/virel/record.rb "$output" "$workload"` on that build, with a 500 ms Ruby busy loop | Exit 134; invalid allocation header in the pprof serializer constructor. No recording to decode. |
| `bundle exec rake 'test:miteruby_virel[/path/to/virel]'` on that build | The test binary compiled and aborted on the invalid allocator argument before the Python checker ran. |
| Same Rake task on macOS arm64, Ruby 4.0.7 | Native extension build stopped at `consumer.c:19`: `fatal error: 'threads.h' file not found`. |
| Checked-in `virel_metadata.h` bytes vs. `generate_metadata.py`; decode at the two preamble offsets | Exact generator match; nine declared types with the reference preamble, encoding `1` at the draft’s explicit-envelope offset. This is a metadata-only check. |
| `python3 -B validators/tcf_reader.py --selftest` | `selftest native chunks: 2, foreign: 1`; `selftest truncated tail: spans 1`. These are VIREL’s internal fixtures, not Ruby output. |

[compare]: https://github.com/DataDog/dd-trace-rb/compare/652db646c5cba8e37ee180e9ce9e57da1dc9c80f...06d99ded6dc7ddc9acb64e6f2042463bf8c2c724
[change]: https://github.com/DataDog/dd-trace-rb/commit/06d99ded6dc7ddc9acb64e6f2042463bf8c2c724
[worker-init]: https://github.com/DataDog/dd-trace-rb/blob/06d99ded6dc7ddc9acb64e6f2042463bf8c2c724/lib/datadog/profiling/collectors/cpu_and_wall_time_worker.rb#L92-L99
[pprof-alloc]: https://github.com/DataDog/dd-trace-rb/blob/06d99ded6dc7ddc9acb64e6f2042463bf8c2c724/ext/datadog_profiling_native_extension/miteruby/serializer.c#L310-L327
[allocator]: https://github.com/DataDog/dd-trace-rb/blob/06d99ded6dc7ddc9acb64e6f2042463bf8c2c724/ext/datadog_profiling_native_extension/miteruby/allocator.c#L91-L105
[prep]: https://github.com/DataDog/dd-trace-rb/blob/06d99ded6dc7ddc9acb64e6f2042463bf8c2c724/ext/datadog_profiling_native_extension/miteruby/virel_serializer.c#L218-L236
[cleanup]: https://github.com/DataDog/dd-trace-rb/blob/06d99ded6dc7ddc9acb64e6f2042463bf8c2c724/ext/datadog_profiling_native_extension/miteruby/virel_serializer.c#L415-L434
[fork]: https://github.com/DataDog/dd-trace-rb/blob/06d99ded6dc7ddc9acb64e6f2042463bf8c2c724/ext/datadog_profiling_native_extension/miteruby/virel_serializer.c#L473-L484
[destructor]: https://github.com/DataDog/dd-trace-rb/blob/06d99ded6dc7ddc9acb64e6f2042463bf8c2c724/ext/datadog_profiling_native_extension/miteruby/virel_serializer.c#L73-L79
[test-free]: https://github.com/DataDog/dd-trace-rb/blob/06d99ded6dc7ddc9acb64e6f2042463bf8c2c724/spec/datadog/profiling/miteruby_virel_serializer_test.c#L114-L129
[consumer]: https://github.com/DataDog/dd-trace-rb/blob/06d99ded6dc7ddc9acb64e6f2042463bf8c2c724/ext/datadog_profiling_native_extension/miteruby/consumer.c#L431-L501
[busy]: https://github.com/DataDog/dd-trace-rb/blob/06d99ded6dc7ddc9acb64e6f2042463bf8c2c724/ext/datadog_profiling_native_extension/miteruby/virel_serializer.c#L213-L216
[test-busy]: https://github.com/DataDog/dd-trace-rb/blob/06d99ded6dc7ddc9acb64e6f2042463bf8c2c724/spec/datadog/profiling/miteruby_virel_serializer_test.c#L268-L282
[names]: https://github.com/DataDog/dd-trace-rb/blob/06d99ded6dc7ddc9acb64e6f2042463bf8c2c724/ext/datadog_profiling_native_extension/private_vm_api_access.c#L1128-L1169
[frame]: https://github.com/DataDog/dd-trace-rb/blob/06d99ded6dc7ddc9acb64e6f2042463bf8c2c724/ext/datadog_profiling_native_extension/miteruby/virel_serializer.c#L273-L285
[string]: https://github.com/DataDog/dd-trace-rb/blob/06d99ded6dc7ddc9acb64e6f2042463bf8c2c724/ext/datadog_profiling_native_extension/miteruby/virel_serializer.c#L175-L196
[test-string]: https://github.com/DataDog/dd-trace-rb/blob/06d99ded6dc7ddc9acb64e6f2042463bf8c2c724/spec/datadog/profiling/miteruby_virel_serializer_test.c#L149-L180
[metadata]: https://github.com/DataDog/dd-trace-rb/blob/06d99ded6dc7ddc9acb64e6f2042463bf8c2c724/tools/virel/generate_metadata.py#L62-L70
[reader]: ../validators/tcf_reader.py#L440-L450
[header]: https://github.com/DataDog/dd-trace-rb/blob/06d99ded6dc7ddc9acb64e6f2042463bf8c2c724/ext/datadog_profiling_native_extension/miteruby/virel_serializer.c#L237-L304
[concat]: https://github.com/DataDog/dd-trace-rb/blob/06d99ded6dc7ddc9acb64e6f2042463bf8c2c724/ext/datadog_profiling_native_extension/miteruby/design/VirelSerializer.md#L29-L37
[checker]: https://github.com/DataDog/dd-trace-rb/blob/06d99ded6dc7ddc9acb64e6f2042463bf8c2c724/spec/datadog/profiling/validate_virel.py#L33-L47
[queue-time]: https://github.com/DataDog/dd-trace-rb/blob/06d99ded6dc7ddc9acb64e6f2042463bf8c2c724/ext/datadog_profiling_native_extension/miteruby/raw_events_queue.c#L121-L154
[emit]: https://github.com/DataDog/dd-trace-rb/blob/06d99ded6dc7ddc9acb64e6f2042463bf8c2c724/ext/datadog_profiling_native_extension/miteruby/virel_serializer.c#L306-L412
[varint]: https://github.com/DataDog/dd-trace-rb/blob/06d99ded6dc7ddc9acb64e6f2042463bf8c2c724/ext/datadog_profiling_native_extension/miteruby/virel_serializer.c#L126-L135
