#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::BTreeMap;

use llm_d_async_wire::{
    BodyError, Envelope, ErrorCode, PayloadEncoding, PayloadPlacement, QueueName, Request,
    RequestId, RequestToken, ResultMessage, Route, UnixSeconds,
};
use serde_json::value::RawValue;

const ENVELOPE_SCHEMA: &str = include_str!("../../../../api/wire/v1/envelope.schema.json");
const RESULT_SCHEMA: &str = include_str!("../../../../api/wire/v1/result.schema.json");
const GOLDEN_ENVELOPES: &str = include_str!("../../../../api/wire/v1/testdata/envelopes.jsonl");
const GOLDEN_RESULTS: &str = include_str!("../../../../api/wire/v1/testdata/results.jsonl");

fn raw(json: &str) -> Box<RawValue> {
    RawValue::from_string(json.to_owned()).unwrap()
}

fn token() -> RequestToken {
    RequestToken::from_bytes([0xab; 16])
}

fn sample_request() -> Request {
    let mut request = Request::new(
        RequestId::new("req-1").unwrap(),
        token(),
        UnixSeconds(1_700_000_000),
        UnixSeconds(1_700_003_600),
        Some(raw(r#"{"model":"m","prompt":"a long prompt"}"#)),
    );
    request.metadata.insert("tenant".into(), "t".into());
    request.headers.insert("x-h".into(), "v".into());
    request.endpoint = Some("/v1/chat/completions".into());
    request.model = Some("m".into());
    request
}

#[test]
fn envelopes_match_golden_fixtures_and_json_schema() {
    let schema_json: serde_json::Value = serde_json::from_str(ENVELOPE_SCHEMA).unwrap();
    let validator = jsonschema::validator_for(&schema_json).unwrap();

    let requests = QueueName::new("requests").unwrap();
    let results = QueueName::new("results").unwrap();
    let full = sample_request();
    let bare = Request::new(
        RequestId::new("no-ep").unwrap(),
        token(),
        UnixSeconds(1),
        UnixSeconds(2),
        None,
    );
    let route = |enqueue_seq, payload_ref| Route {
        request_queue_name: &requests,
        result_queue_name: &results,
        enqueue_seq,
        payload_ref,
    };

    let encoded = [
        Envelope::new(&full, route(Some(-1), None), PayloadPlacement::Inline),
        Envelope::new(
            &full,
            route(Some(-1), Some("request-payload:req-1:abab")),
            PayloadPlacement::Apart,
        ),
        Envelope::new(&bare, route(None, None), PayloadPlacement::Apart),
    ]
    .map(|env| env.to_json().unwrap());

    let golden: Vec<&str> = GOLDEN_ENVELOPES.lines().collect();
    assert_eq!(golden.len(), encoded.len());

    for (ours, want) in encoded.iter().zip(golden) {
        assert_eq!(ours, want);
        let value: serde_json::Value = serde_json::from_str(ours).unwrap();
        assert!(
            validator.is_valid(&value),
            "envelope failed JSON Schema validation: {ours}"
        );
    }
}

#[test]
fn results_match_golden_fixtures_and_json_schema() {
    let schema_json: serde_json::Value = serde_json::from_str(RESULT_SCHEMA).unwrap();
    let validator = jsonschema::validator_for(&schema_json).unwrap();

    let mut parsed = Vec::new();
    for line in GOLDEN_RESULTS.lines() {
        let value: serde_json::Value = serde_json::from_str(line).unwrap();
        assert!(
            validator.is_valid(&value),
            "result fixture failed JSON Schema validation: {line}"
        );
        parsed.push(ResultMessage::from_json(line.as_bytes()).unwrap());
    }

    let [success, binary, cancelled] = parsed.as_slice() else {
        panic!("expected three golden results, got {parsed:?}");
    };
    for result in &parsed {
        assert_eq!(result.id.as_str(), "req-1");
        assert_eq!(result.request_token, Some(token()));
    }
    assert_eq!(success.status_code, Some(200));
    assert_eq!(
        success.body().unwrap().as_ref(),
        br#"{"object":"chat.completion"}"#
    );
    assert_eq!(
        success.headers,
        BTreeMap::from([("x-request-id".into(), "abc".into())])
    );
    assert_eq!(binary.payload_encoding, Some(PayloadEncoding::Base64));
    assert_eq!(binary.body().unwrap().as_ref(), [0xff, 0x00, 0xfe]);
    assert_eq!(
        binary.content_type.as_deref(),
        Some("application/octet-stream")
    );
    assert_eq!(cancelled.status_code, None);
    assert_eq!(cancelled.error_code, Some(ErrorCode::Cancelled));
    assert_eq!(cancelled.error_message.as_deref(), Some("cancelled"));
    assert_eq!(cancelled.payload, r#"{"error":"cancelled"}"#);
}

#[test]
fn tolerates_unknown_fields_and_open_enums() {
    let raw_json = br#"{"id":"r","payload":"{}","error_code":"QUOTA_EXHAUSTED","payload_encoding":"gzip","future":{"nested":[1,2]}}"#;
    let schema_json: serde_json::Value = serde_json::from_str(RESULT_SCHEMA).unwrap();
    let validator = jsonschema::validator_for(&schema_json).unwrap();
    let value: serde_json::Value = serde_json::from_slice(raw_json).unwrap();
    assert!(validator.is_valid(&value));

    let got = ResultMessage::from_json(raw_json).unwrap();
    assert_eq!(
        got.error_code,
        Some(ErrorCode::Unknown("QUOTA_EXHAUSTED".into()))
    );
    assert_eq!(
        got.payload_encoding,
        Some(PayloadEncoding::Unknown("gzip".into()))
    );
    assert_eq!(got.body(), Err(BodyError::UnknownEncoding("gzip".into())));
}

#[test]
fn debug_redacts_secrets() {
    let mut request = sample_request();
    request
        .headers
        .insert("authorization".to_owned(), "Bearer sk-secret".to_owned());
    let debug = format!("{request:?}");
    assert!(debug.contains("authorization"), "{debug}");
    assert!(!debug.contains("sk-secret"), "{debug}");
    assert!(!debug.contains("a long prompt"), "{debug}");
}
