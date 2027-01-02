# Request Body Transform Reference


Some providers need a different body shape at dispatch time — for example multi-modal endpoints (Whisper transcription, OCR) that expect `multipart/form-data` with a `url` field rather than JSON. Request body-transform plugins handle this without special-casing the worker: they rewrite the outgoing body and `Content-Type` based on per-message `metadata`, and the default JSON path is preserved byte-for-byte when no plugin applies.

When a transform handles a request, its `Content-Type` replaces caller-supplied values regardless of header-name casing. Other headers are preserved, and the original per-message headers remain intact for retries.

Transforms are configured with `--transform-config-file`, pointing at a JSON object that groups plugins by direction:

```json
{
  "requestTransforms": [
    {
      "name": "whisper-multipart",
      "type": "gcs_uri_multipart",
      "parameters": { "providers": ["whisper"] }
    }
  ]
}
```

Each entry has a unique `name`, a registered plugin `type`, and opaque `parameters`. Unknown top-level fields are rejected. When the flag is empty, no transforms are loaded and behavior is unchanged.

With the Helm chart, set `ap.transformConfig` to this same object; the chart renders it to a config file and wires `--transform-config-file` automatically:

```yaml
ap:
  transformConfig:
    requestTransforms:
      - name: "whisper-multipart"
        type: "gcs_uri_multipart"
        parameters:
          providers: ["whisper"]
```

## Which plugin handles a request

The chain does not work out which plugin owns a request; each plugin decides for itself. The worker runs it in two steps:

1. **Validate, before dispatch:** the worker calls each plugin's `Validate` in `requestTransforms` order. The first error fails the request with `INVALID_REQUEST`. Otherwise, no plugin is skipped at this step.
2. **Transform, at each dispatch attempt:** plugins run in order until one handles the request (`handled=true`), whose body is sent; the rest are skipped. An error ends the chain, and the request is handled as described in [Failures](#failures).

An error from any plugin, at either step, stops the chain, even when that plugin was not the one meant to handle the request: no later plugin gets to run. A `Validate` error fails the request; a `Transform` error is retried or fails it as described in [Failures](#failures). So each plugin must claim only the requests it owns and pass on the rest, in both steps:

- A request a plugin owns carries the payload field the plugin reads (for example `gcs_uri`).
- When two plugins read the same field, configuration decides: the plugin's own filter (for example `gcs_uri_multipart`'s `providers`, matched against `metadata.provider`), then the order in `requestTransforms`.
- For any other request, a plugin passes: `Validate` returns no error and `Transform` returns `handled=false` with no error, so the next plugin gets the request. A plugin returns an error only for a request it has claimed.

## Failures

Transforms run on every dispatch attempt, including retries. A plugin that also implements the optional `ContextTransform` interface gets a context and the dispatch URL through `TransformContext`; other plugins keep using `Transform` unchanged. The context ends at the attempt's deadline, the earlier of `--request-timeout` and the request's own deadline, and is cancelled on shutdown or when the producer cancels the request. How a transform failure ends depends on the error it returns:

- An error carrying the `RATE_LIMIT` or `SERVER_ERROR` category (an `api.InferenceError` anywhere in its `%w` chain, such as storage being temporarily unavailable) is retried with backoff until the request deadline.
- If the request's own deadline expires while the transform runs, the result is `DEADLINE_EXCEEDED`.
- If `--request-timeout`, which limits one attempt, stops the transform while the request's deadline is still ahead, the request is retried with backoff.
- If the processor shuts down while the transform runs, the request is re-enqueued and the interrupted attempt is not counted.
- `AUTH_ERROR` and `PARSE_ERROR` fail the request with the corresponding result code. For example, storage credentials rejected while fetching an object yield `AUTH_ERROR`.
- `INVALID_REQ`, an empty category, and errors without an `api.InferenceError` yield `INVALID_REQUEST`. An explicit `UNKNOWN` or any other unrecognized non-empty category yields `INFERENCE_ERROR`.

For an `api.ClientError`, the error result, the span and the retry log carry its category and message but not the cause it wraps in `RawError`, so a plugin can keep an SDK error (with request IDs or signed URLs) for `errors.Is`/`errors.As` without it reaching results or traces. This only drops `RawError`: other errors, and any text wrapped around the `ClientError`, are reported as they are.

## Response body transforms

Response body-transform plugins rewrite a successful response body before it is published as the result `payload`, for example to override a model name or unwrap a provider-specific envelope. They are configured in the same file under `responseTransforms`, with the same entry shape:

```json
{
  "responseTransforms": [
    {
      "name": "my-response-rewrite",
      "type": "<registered response plugin type>",
      "parameters": {}
    }
  ]
}
```

- **Activation:** only 2xx responses are passed to the chain; 3xx and error responses are published unchanged. Each plugin's `TransformResponse` method receives a `transform.ResponseInput` with the response body, content type, status code, request URL, and message metadata; the metadata map is read-only and must not be modified. One plugin type may implement both `RequestTransform` and `ResponseTransform` (for example, a model override).
- **Ordering:** plugins run in order and the first one that handles the response wins. When no plugin handles it, the body is published byte-for-byte.
- **Content type:** a plugin may return a content type along with the new body; it replaces the result's `content_type`. An empty value keeps the response's. The status code and forwarded headers are always published unchanged.
- **Context:** each plugin receives its own `--request-timeout` budget bounded by the request's own deadline (independent of the time the inference call used), and is cancelled on shutdown or when the producer cancels the request.
- **Errors:** a plugin error publishes an `INFERENCE_ERROR` result and is not retried, since the inference call already succeeded; the span records the plugin's category when it has one. As for request transforms, an `api.ClientError`'s `RawError` is left out of the result and the span. If the context ends mid-transform, shutdown re-enqueues the request (taking precedence over producer cancellation), producer cancellation publishes `CANCELLED` (a transform that returns without an error is still published, as on the send path), and a context error after deadline expiry publishes `DEADLINE_EXCEEDED` (if the request deadline passed) or retries the request (if `--request-timeout` fired with time left). A deterministic non-context plugin error is published as `INFERENCE_ERROR` even if the deadline expired meanwhile.
- **Names:** plugin names must be unique across `requestTransforms` and `responseTransforms`. A plugin type listed in both is built as two separate instances, one per entry.

## `gcs_uri_multipart` plugin

Rewrites a JSON body into `multipart/form-data` for endpoints that take a signed object URL. Because producers can't put raw media bytes on the broker, the queued `payload` carries a signed URL (e.g. a GCS V4 signed URL) in a `gcs_uri` field.

- **Activation:** the message's `metadata.provider` must match one of the configured `providers`, and the `payload` must contain a non-empty `gcs_uri`. Otherwise the default JSON path is used unchanged.
- **Transform:** writes the `gcs_uri` value as a `url` form field (a plain field, not a file upload), passes the remaining payload fields through as form fields, and drops `gcs_uri`. A non-empty `file_base64` is rejected as a fatal, non-retryable error (inline media is not supported on this path).
- **Preflight:** parses the signed URL's expiry (V4 `X-Goog-Date` + `X-Goog-Expires`, or V2 `Expires`). V4 expiry query keys are matched case-insensitively, and duplicate matching expiry keys are rejected. If the URL expires at or before the message deadline, the request fails fatally before dispatch so the broker doesn't retry a request that cannot succeed.

## `gcs_file_multipart` plugin

Rewrites an audio JSON request into `multipart/form-data` with the actual GCS object bytes in the `file` part. The queued `payload` carries a signed HTTPS GCS URL in `gcs_uri`.

- **`New`:** requires non-empty `providers` and `allowedHosts`, plus a positive `maxFileBytes`. `allowedHosts` can be a hostname array or a JSON string holding one, and `maxFileBytes` can be an integer or an integer string, as in the example below. It builds an HTTP client whose redirect policy checks each redirect target.
- **`Validate`:** if `metadata.provider` is in `providers` and `payload.gcs_uri` is a non-empty string, runs the URL validation below against the original request deadline, so a URL that expires first fails before dispatch. This check runs before endpoint matching, so configure this plugin with providers dedicated to audio requests.
- **`TransformContext`:**
  - **Request matching:** handles requests whose `metadata.provider` is in `providers`, whose URL path ends with `/v1/audio/transcriptions` or `/v1/audio/translations` (a trailing slash is ignored), and whose payload has a non-empty `gcs_uri`. Other requests return `handled=false`.
  - **URL validation:** requires a V4-signed HTTPS URL on an `allowedHosts` hostname, with expiry later than the attempt deadline. V4 query keys are matched case-insensitively, and duplicate matching keys are rejected. A present `gcs_uri` must be a string. RSA signatures must be non-empty hex; HMAC-SHA256 signatures must be 32-byte hex. Path-style URLs (`storage.googleapis.com/BUCKET/OBJECT`) and virtual-hosted URLs (`BUCKET.storage.googleapis.com/OBJECT`) are accepted; list the exact hostname the URL uses in `allowedHosts`. Only hosts ending in `.storage.googleapis.com` are recognized as virtual-hosted; custom CNAME hosts are treated as path-style and need `/BUCKET/OBJECT`. Unsigned URLs, `gs://` URIs, unapproved hosts, and bad signature formats fail as invalid requests.
  - **Download:** performs a context-aware `GET` and streams at most `maxFileBytes` directly into the multipart `file` part. A request that also contains `file` or a non-empty `file_base64` is rejected; a present `file_base64` must be a string. The signed URL and GCS credentials aren't copied into the multipart body.
  - **Multipart fields:** remaining payload fields become form fields; arrays become repeated `name[]` fields and `null` values are left out. `gcs_uri` is removed.
- **Errors:** missing objects and other 4xx responses, except 408 and 429, are invalid requests. 408, 429, 5xx, and connection failures (including dial and TLS timeouts) are retryable. Request cancellation and shutdown stop the download.
- **Timeout and capacity:** the download shares the per-attempt `--request-timeout` with the inference call. If that timeout ends the download while the request deadline is still ahead, the request is retried with backoff. If the request deadline expires, it reports `DEADLINE_EXCEEDED`. The download runs after gate admission, holds the in-flight slot, and is not included in the inference-latency metric.
- **Memory:** the multipart body is buffered in memory, at roughly `maxFileBytes` per active transform. The example below sets `maxFileBytes` to 4 MiB; with the chart's default concurrency of 64, file bodies use about 256 MiB before multipart and buffer overhead. Lower concurrency or raise `ap.resources.limits.memory` for larger files.

Example:

```yaml
ap:
  transformConfig:
    requestTransforms:
      - name: gcs-file-audio
        type: gcs_file_multipart
        parameters:
          providers: ["whisper-file"]
          allowedHosts: '["storage.googleapis.com"]'
          maxFileBytes: "4194304"
      - name: gcs-url-audio
        type: gcs_uri_multipart
        parameters:
          providers: ["whisper-url"]
```

Other transform plugin types can be added as additional `requestTransforms` entries in the example.

## `s3_multipart` plugin

Turns JSON media requests into the `multipart/form-data` bodies their endpoints require, resolving media from S3-compatible object storage (AWS S3, SeaweedFS, MinIO, ...). It picks requests by the path of the URL they're dispatched to and by the field it reads: on an audio path it claims only a body that has a `file` field, and on the image-edit path only one that has an `images` field. Any other request, including one meant for a later transform in the chain (e.g. a `gcs_uri` body), passes on untouched. Once the field is present, a bad value fails the request rather than passing on.

| Endpoint path | What the plugin does |
| --- | --- |
| `.../v1/audio/transcriptions`, `.../v1/audio/translations` (vLLM) | Reads `file`, an `s3://bucket/key` reference or a base64 `data:` URL, and sends its bytes as the multipart `file` part. Every other field becomes a form field. |
| `.../v1/images/edits` (vllm-omni) | Maps each `images[].image_url` to a `url` form field, which vllm-omni fetches itself: `s3://bucket/key` references are presigned, base64 `data:image/` URLs pass through, and any other URL is rejected. Every other field becomes a form field. The worker never downloads the image. |

`/v1/audio/speech` and `/v1/images/generations` already take JSON, so they need no transform; the plugin leaves them unchanged.

```json
{
  "requestTransforms": [
    {
      "name": "media",
      "type": "s3_multipart",
      "parameters": {
        "endpoint": "http://seaweedfs.batch.svc:8333",
        "region": "us-east-1",
        "usePathStyle": true,
        "allowedBuckets": ["batch-files"]
      }
    }
  ]
}
```

| Parameter | Default | Meaning |
| --- | --- | --- |
| `allowedBuckets` | required | The only buckets an `s3://` reference may name. Other buckets are rejected. |
| `endpoint` | AWS S3 | S3 API URL of a non-AWS store. |
| `region` | `AWS_REGION` | Signing region. Startup fails if neither is set. |
| `usePathStyle` | `false` | Put the bucket in the URL path, `http://seaweedfs:8333/batch-files/a.wav`, instead of the host name, `https://batch-files.s3.amazonaws.com/a.wav`. Most S3-compatible stores (SeaweedFS, MinIO) need `true`, since they don't serve a host name per bucket; leave it `false` for AWS S3. |
| `maxFileBytes` | 25 MiB | Largest file read into a request body, matching vLLM's default `VLLM_MAX_AUDIO_CLIP_FILESIZE_MB`. |

- **Credentials** come from the AWS SDK default chain, never from the parameters: `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY`, shared config files, or a workload identity. With the Helm chart, set them through `ap.env` from a Secret. Only read access to the allowed buckets is needed.
- **A failure to get credentials fails the request; it is not retried.** With no other credentials, the default chain falls back to the EC2 metadata service, which off AWS fails like a network error, so a missing or misnamed key Secret would otherwise make every request retry until its deadline. The cost is that on AWS a temporary metadata-service or STS outage also fails requests. Off EC2, `AWS_EC2_METADATA_DISABLED=true` skips the metadata lookup (up to about 5 seconds per request) before that failure; the chart's `ap.env` example shows it with keys from a Secret.
- **`allowedBuckets` is a bucket boundary, not per-user authorization.** Any reference to an object in an allowed bucket is fetched with the processor's credentials. When several users or tenants share a bucket, the producer must ensure each request only references objects its caller may read (e.g. batch-gateway checking the key is under the job's tenant prefix). The list guards only the requests this plugin claims; a later transform in the chain applies its own checks. Keys with a `.` or `..` path segment (split on `/` or `\`) are rejected: the AWS SDK sends them unchanged, and a store that resolves them could read outside the allowed bucket. Such keys are legal in S3 but AWS recommends against them.
- **Memory:** each in-flight audio request holds its multipart body, about the file's size (at most `maxFileBytes`) plus the other fields, so plan for that times the worker concurrency. The file is streamed from storage, or decoded from base64, straight into that body, sized up front from the object's declared length; a store that sends no length makes the body grow as it reads, briefly using more. With the chart defaults (`concurrency: 64`, 512Mi memory limit), 64 full 25 MiB files alone need about 1.6 GiB: lower `concurrency` or `maxFileBytes`, or raise the memory limit, before enabling this plugin.
- **Prefer `s3://` for anything but small clips.** A `data:` URL carries the audio inside the queued message (base64, about 4/3 of the file size), so the transport stores it and the worker holds that encoded copy, and the decoded field, in memory along with the request body.
- **Presigned URLs** are signed for the configured `endpoint` host, so vllm-omni must reach the store at that same address (in-cluster, the store's Service name). Each URL stays valid until the dispatch attempt's deadline: `--request-timeout` or the request's own deadline, whichever comes first, capped at S3's 7 days. Every retry signs a fresh URL. With short-lived credentials (STS, workload identity) the URL ends a second before the expiry the SDK reports for them, which can be sooner than the attempt's deadline; clock skew between the processor and the store can shorten it further. URLs that would be valid for less than a second are not signed; the request is retried.
- **Image edits accept `image_url` only.** OpenAI's `file_id` image inputs are rejected, and so is a `mask`, which vllm-omni would otherwise silently ignore. vllm-omni fetches every image source without a host allowlist, so anything but an allowlisted `s3://` or a `data:image/` URL is rejected. So are caller-supplied `url`, `url[]`, `mask_image` and `reference_image` fields.
- **Form fields:** JSON strings are sent unquoted; arrays become repeated `name[]` fields (e.g. `timestamp_granularities[]`); `null` fields are omitted; other values (numbers, booleans, objects such as `vllm_xargs`) are sent as their JSON text.
- **Failures:** storage errors the AWS SDK itself retries are retried until the request deadline (see [Failures](#failures)): throttling (`SlowDown`, 429), server errors (500/502/503/504), S3 `RequestTimeout`, network timeouts, refused or reset connections, and a download cut off mid-read. These fail the request: a non-string `file`, any other URL scheme, a bucket outside `allowedBuckets`, a non-base64 `data:` URL or an invalid media type, a file over `maxFileBytes`, a missing object (404), denied access (401/403), and any failure to get credentials. Storage errors in results, logs and traces name the operation, the object and the storage error code (e.g. `AccessDenied`) rather than the storage service's error text. The AWS SDK's own warnings go to the processor's stderr unfiltered.
