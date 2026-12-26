# `llm-d-async` Wire Contract (`v1`)

This directory is the language-neutral specification for the `llm-d-async` `v1` JSON wire format shared between the Go processor and producers/consumers in any language.

## Files

- `envelope.schema.json`: JSON Schema (Draft 2020-12) for queued request envelopes (`api.InternalRequest` in Go).
- `result.schema.json`: JSON Schema (Draft 2020-12) for persisted worker results (`api.InternalResult` in Go).
- `testdata/envelopes.jsonl`: Golden request envelopes (inline payload, out-of-band payload, minimal).
- `testdata/results.jsonl`: Golden worker results (HTTP 200 JSON, base64 binary body, non-HTTP error).

## Normative Rules

1. **Timestamps:** `created` and `deadline` are whole Unix seconds encoded as JSON integers (not strings).
2. **Tokens:** `request_token` is 32 lowercase hex characters encoding 16 random bytes. Consumers must tolerate an absent or empty `request_token` on `ResultMessage` from legacy Redis workers.
3. **Payload passthrough:** `data.payload` is an arbitrary JSON object forwarded byte-for-byte to the inference gateway, or explicit JSON `null` when stored out-of-band (`payload_ref` set).
4. **Open enums:** Consumers must ignore unknown top-level fields and preserve unknown `error_code` and `payload_encoding` values rather than failing deserialization.
5. **Go zero/null compatibility:** On `ResultMessage`, `status_code: 0` or `null` means no HTTP response arrived; `null` on `payload` or `headers` deserializes as empty; duplicate JSON keys keep their last value.
