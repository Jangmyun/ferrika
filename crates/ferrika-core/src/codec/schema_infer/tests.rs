use serde_json::{json, Value};

use super::*;

fn sampler(values: &[Value]) -> Sampler {
    let mut s = Sampler::new();
    for v in values {
        s.add(v);
    }
    s
}

fn opts() -> InferOptions {
    InferOptions {
        name: "orders".into(),
        ..InferOptions::default()
    }
}

fn json_schema(values: &[Value], opts: &InferOptions) -> Value {
    let inferred = sampler(values)
        .infer(InferFormat::JsonSchema, opts)
        .unwrap();
    serde_json::from_str(&inferred.schema).unwrap()
}

fn avro(values: &[Value], opts: &InferOptions) -> (Value, InferReport) {
    let inferred = sampler(values).infer(InferFormat::Avro, opts).unwrap();
    (
        serde_json::from_str(&inferred.schema).unwrap(),
        inferred.report,
    )
}

fn proto(values: &[Value], opts: &InferOptions) -> (String, InferReport) {
    let inferred = sampler(values).infer(InferFormat::Protobuf, opts).unwrap();
    (inferred.schema, inferred.report)
}

fn avro_field<'a>(record: &'a Value, name: &str) -> &'a Value {
    record["fields"]
        .as_array()
        .unwrap()
        .iter()
        .find(|f| f["name"] == name)
        .unwrap_or_else(|| panic!("no field {name} in {record}"))
}

#[test]
fn flat_records_get_types_and_required_fields() {
    let values = [
        json!({"id": 1, "amount": 9.5, "paid": true, "note": "a"}),
        json!({"id": 2, "amount": 3, "paid": false}),
    ];
    let schema = json_schema(&values, &opts());
    assert_eq!(
        schema["$schema"],
        "https://json-schema.org/draft/2020-12/schema"
    );
    assert_eq!(schema["title"], "orders");
    assert_eq!(schema["type"], "object");
    assert_eq!(schema["properties"]["id"], json!({"type": "integer"}));
    // An integer and a fraction at one place: a number, no conflict.
    assert_eq!(schema["properties"]["amount"], json!({"type": "number"}));
    assert_eq!(schema["properties"]["paid"], json!({"type": "boolean"}));
    assert_eq!(schema["required"], json!(["amount", "id", "paid"]));
    assert!(schema.get("additionalProperties").is_none());
}

#[test]
fn the_required_ratio_decides_what_is_required() {
    let mut values: Vec<Value> = (0..9).map(|i| json!({"id": i, "tag": "x"})).collect();
    values.push(json!({"id": 10}));
    let schema = json_schema(&values, &opts());
    assert_eq!(schema["required"], json!(["id"]));
    let lenient = InferOptions {
        required_ratio: 0.9,
        ..opts()
    };
    let schema = json_schema(&values, &lenient);
    assert_eq!(schema["required"], json!(["id", "tag"]));
    let report = sampler(&values)
        .infer(InferFormat::JsonSchema, &lenient)
        .unwrap()
        .report;
    let tag = report.fields.iter().find(|f| f.path == "$.tag").unwrap();
    assert_eq!((tag.present, tag.objects, tag.ratio), (9, 10, 0.9));
    assert!(tag.required);
}

#[test]
fn a_ratio_outside_zero_to_one_is_refused() {
    let bad = InferOptions {
        required_ratio: 1.5,
        ..opts()
    };
    assert!(sampler(&[json!({"a": 1})])
        .infer(InferFormat::JsonSchema, &bad)
        .is_err());
}

#[test]
fn nothing_sampled_is_an_error() {
    assert!(Sampler::new().infer(InferFormat::Avro, &opts()).is_err());
}

#[test]
fn nulls_make_fields_nullable() {
    let values = [json!({"note": null}), json!({"note": "x"})];
    let schema = json_schema(&values, &opts());
    assert_eq!(
        schema["properties"]["note"],
        json!({"type": ["string", "null"]})
    );
    let (avro, _) = avro(&values, &opts());
    let note = avro_field(&avro, "note");
    assert_eq!(note["type"], json!(["null", "string"]));
    assert_eq!(note["default"], Value::Null);
    let (proto, _) = proto(&values, &opts());
    assert!(proto.contains("optional string note = 1;"), "{proto}");
}

#[test]
fn only_nulls_are_null_and_noted() {
    let values = [json!({"x": null}), json!({"x": null})];
    let schema = json_schema(&values, &opts());
    assert_eq!(schema["properties"]["x"], json!({"type": "null"}));
    let (avro, report) = avro(&values, &opts());
    assert_eq!(avro_field(&avro, "x")["type"], "null");
    assert!(report.notes.iter().any(|n| n.contains("$.x: only null")));
    let (proto, report) = proto(&values, &opts());
    assert!(proto.contains("google.protobuf.Value x = 1;"), "{proto}");
    assert!(proto.contains("import \"google/protobuf/struct.proto\";"));
    assert!(report.notes.iter().any(|n| n.contains("$.x")));
}

#[test]
fn conflicting_types_become_unions_and_are_reported() {
    let values = [
        json!({"code": "A1"}),
        json!({"code": 7}),
        json!({"code": "B2"}),
    ];
    let inferred = sampler(&values)
        .infer(InferFormat::JsonSchema, &opts())
        .unwrap();
    let schema: Value = serde_json::from_str(&inferred.schema).unwrap();
    assert_eq!(
        schema["properties"]["code"],
        json!({"type": ["string", "integer"]})
    );
    assert_eq!(
        inferred.report.conflicts,
        vec![Conflict {
            path: "$.code".into(),
            types: vec![("string", 2), ("integer", 1)],
        }]
    );
    let (avro, _) = avro(&values, &opts());
    assert_eq!(avro_field(&avro, "code")["type"], json!(["string", "long"]));
    let (proto, report) = proto(&values, &opts());
    assert!(proto.contains("google.protobuf.Value code = 1;"), "{proto}");
    assert!(report.notes.iter().any(|n| n.contains("several types")));
}

#[test]
fn conflicts_with_null_and_objects_keep_every_member() {
    let values = [
        json!({"v": {"a": 1}}),
        json!({"v": [1, 2]}),
        json!({"v": null}),
        json!({"v": true}),
    ];
    let schema = json_schema(&values, &opts());
    let v = &schema["properties"]["v"];
    assert_eq!(v["type"], json!(["object", "array", "boolean", "null"]));
    assert_eq!(v["properties"]["a"], json!({"type": "integer"}));
    assert_eq!(v["items"], json!({"type": "integer"}));
    let (avro, _) = avro(&values, &opts());
    let t = &avro_field(&avro, "v")["type"];
    assert_eq!(t[0], "null");
    assert_eq!(t[1]["type"], "record");
    assert_eq!(t[2], json!({"type": "array", "items": "long"}));
    assert_eq!(t[3], "boolean");
}

#[test]
fn empty_arrays_leave_items_open() {
    let values = [json!({"tags": []}), json!({"tags": []})];
    let schema = json_schema(&values, &opts());
    assert_eq!(schema["properties"]["tags"], json!({"type": "array"}));
    let (avro, report) = avro(&values, &opts());
    assert_eq!(
        avro_field(&avro, "tags")["type"],
        json!({"type": "array", "items": "string"})
    );
    assert!(report.notes.iter().any(|n| n.contains("only empty arrays")));
    let (proto, _) = proto(&values, &opts());
    assert!(proto.contains("repeated string tags = 1;"), "{proto}");
}

#[test]
fn array_items_from_every_array_are_merged() {
    let values = [
        json!({"items": [{"sku": "a", "qty": 1}]}),
        json!({"items": [{"sku": "b"}, {"sku": "c", "qty": 2, "gift": true}]}),
        json!({"items": []}),
    ];
    let schema = json_schema(&values, &opts());
    let items = &schema["properties"]["items"]["items"];
    assert_eq!(items["required"], json!(["sku"]));
    assert_eq!(
        items["properties"]
            .as_object()
            .unwrap()
            .keys()
            .collect::<Vec<_>>(),
        ["gift", "qty", "sku"]
    );
    let (avro, _) = avro(&values, &opts());
    let item = &avro_field(&avro, "items")["type"]["items"];
    assert_eq!(item["name"], "OrdersItemsItem");
    assert_eq!(avro_field(item, "qty")["type"], json!(["null", "long"]));
    assert_eq!(avro_field(item, "sku")["type"], "string");
    let (proto, _) = proto(&values, &opts());
    assert!(proto.contains("repeated ItemsItem items = 1;"), "{proto}");
    assert!(proto.contains("message ItemsItem {"), "{proto}");
    assert!(proto.contains("optional bool gift = 1;"), "{proto}");
    assert!(proto.contains("string sku = 3;"), "{proto}");
}

#[test]
fn deep_nesting_names_records_after_their_path() {
    let values = [json!({"a": {"b": {"c": {"d": {"e": 1}}}}})];
    let (avro, _) = avro(&values, &opts());
    let a = &avro_field(&avro, "a")["type"];
    assert_eq!(a["name"], "OrdersA");
    let b = &avro_field(a, "b")["type"];
    assert_eq!(b["name"], "OrdersAB");
    let schema = json_schema(&values, &opts());
    assert_eq!(
        schema["properties"]["a"]["properties"]["b"]["properties"]["c"]["properties"]["d"]
            ["properties"]["e"],
        json!({"type": "integer"})
    );
    let (proto, _) = proto(&values, &opts());
    assert!(proto.contains("      message D {"), "{proto}");
}

#[test]
fn values_past_the_depth_limit_are_open() {
    let mut v = json!(1);
    for _ in 0..(MAX_DEPTH + 5) {
        v = json!({ "n": v });
    }
    let inferred = sampler(&[v.clone()])
        .infer(InferFormat::JsonSchema, &opts())
        .unwrap();
    assert!(inferred.schema.contains("{}"), "deep values are any value");
    let (_, report) = avro(&[v], &opts());
    assert!(report.notes.iter().any(|n| n.contains("too deep")));
}

#[test]
fn numeric_edge_cases() {
    let values = [
        json!({"big": u64::MAX, "neg": i64::MIN, "f": 1.0, "zero": 0, "exp": 1e300}),
        json!({"big": 1, "neg": -1, "f": 2.5, "zero": -0, "exp": -1e-300}),
    ];
    let schema = json_schema(&values, &opts());
    assert_eq!(schema["properties"]["big"], json!({"type": "integer"}));
    assert_eq!(schema["properties"]["neg"], json!({"type": "integer"}));
    // 1.0 is written as a fraction, so the place is a number.
    assert_eq!(schema["properties"]["f"], json!({"type": "number"}));
    assert_eq!(schema["properties"]["zero"], json!({"type": "integer"}));
    assert_eq!(schema["properties"]["exp"], json!({"type": "number"}));
    let (avro, report) = avro(&values, &opts());
    assert_eq!(avro_field(&avro, "big")["type"], "double");
    assert!(report.notes.iter().any(|n| n.contains("$.big")));
    assert_eq!(avro_field(&avro, "neg")["type"], "long");
    assert_eq!(avro_field(&avro, "f")["type"], "double");
    let (proto, _) = proto(&values, &opts());
    assert!(proto.contains("uint64 big = 1;"), "{proto}");
    assert!(proto.contains("int64 neg = 4;"), "{proto}");
    assert!(proto.contains("double f = 3;"), "{proto}");
}

#[test]
fn string_formats_are_detected_only_when_every_value_matches() {
    let values = [
        json!({"at": "2024-05-01T10:00:00Z", "day": "2024-05-01", "id": "123e4567-e89b-12d3-a456-426614174000",
               "mail": "a@example.com", "url": "https://example.com/x", "mixed": "2024-05-01"}),
        json!({"at": "2024-05-01T10:00:00.123+09:00", "day": "2024-02-29", "id": "00000000-0000-0000-0000-000000000000",
               "mail": "b.c@mail.example.org", "url": "s3://bucket/key", "mixed": "soon"}),
    ];
    let schema = json_schema(&values, &opts());
    let p = &schema["properties"];
    assert_eq!(p["at"]["format"], "date-time");
    assert_eq!(p["day"]["format"], "date");
    assert_eq!(p["id"]["format"], "uuid");
    assert_eq!(p["mail"]["format"], "email");
    assert_eq!(p["url"]["format"], "uri");
    assert!(p["mixed"].get("format").is_none());
}

#[test]
fn format_checks_are_strict() {
    assert!(is_date("2024-02-29"));
    assert!(!is_date("2023-02-29"));
    assert!(!is_date("2024-13-01"));
    assert!(!is_date("２０２４-01-01"));
    assert!(is_date_time("2024-01-01T00:00:60Z"));
    assert!(!is_date_time("2024-01-01 00:00:00Z"));
    assert!(!is_date_time("2024-01-01T24:00:00Z"));
    assert!(!is_date_time("2024-01-01T10:00:00"));
    assert!(!is_date_time("2024-01-01T10:00:00.Z"));
    assert!(!is_date_time("é024-01-01T10:00:00Z"));
    assert!(!is_uuid("123e4567e89b12d3a456426614174000"));
    assert!(!is_email("not an@example.com"));
    assert!(!is_email("a@localhost"));
    assert!(!is_uri("example.com/x"));
    assert!(!is_uri("mailto:a@example.com"));
    assert!(!is_uri("http://a b"));
}

#[test]
fn enums_only_when_asked_and_with_few_values() {
    let values: Vec<Value> = ["PAID", "NEW", "PAID", "SHIPPED", "NEW", "PAID"]
        .iter()
        .map(|s| json!({"status": s, "note": format!("n{s}")}))
        .collect();
    let schema = json_schema(&values, &opts());
    assert!(schema["properties"]["status"].get("enum").is_none());
    let with_enums = InferOptions {
        enums: true,
        ..opts()
    };
    let schema = json_schema(&values, &with_enums);
    assert_eq!(
        schema["properties"]["status"]["enum"],
        json!(["NEW", "PAID", "SHIPPED"])
    );
    let (avro, report) = avro(&values, &with_enums);
    assert_eq!(
        avro_field(&avro, "status")["type"],
        json!({"type": "enum", "name": "OrdersStatus", "symbols": ["NEW", "PAID", "SHIPPED"]})
    );
    let status = report.fields.iter().find(|f| f.path == "$.status").unwrap();
    assert_eq!(status.enum_values, Some(3));
    // Too few observations per value: no enum.
    let few = [json!({"s": "a"}), json!({"s": "b"}), json!({"s": "c"})];
    assert!(json_schema(&few, &with_enums)["properties"]["s"]
        .get("enum")
        .is_none());
}

#[test]
fn nullable_enums_list_null() {
    let mut values: Vec<Value> = (0..6).map(|_| json!({"s": "on"})).collect();
    values.push(json!({"s": null}));
    let with_enums = InferOptions {
        enums: true,
        ..opts()
    };
    let schema = json_schema(&values, &with_enums);
    assert_eq!(
        schema["properties"]["s"]["enum"],
        json!(["on", Value::Null])
    );
}

#[test]
fn enum_values_never_come_from_pii_or_sensitive_keys() {
    let with_enums = InferOptions {
        enums: true,
        ..opts()
    };
    let values: Vec<Value> = (0..10)
        .map(|i| {
            json!({
                "email": if i % 2 == 0 { "kim@example.com" } else { "lee@example.com" },
                "password": if i % 2 == 0 { "hunter2" } else { "hunter3" },
                "name": "Kim",
                "nested": {"api_token": "abc"},
            })
        })
        .collect();
    let schema = json_schema(&values, &with_enums);
    let text = schema.to_string();
    for secret in ["kim@example.com", "hunter2", "Kim", "abc"] {
        assert!(
            !text.contains(&format!("\"{secret}\"")),
            "{secret} in {text}"
        );
    }
}

#[test]
fn objects_keyed_by_data_are_maps() {
    let values = [
        json!({"by_user": {"kim@example.com": 1, "lee@example.com": 2}}),
        json!({"by_user": {"park@example.com": 3}}),
    ];
    let schema = json_schema(&values, &opts());
    assert_eq!(
        schema["properties"]["by_user"],
        json!({"type": "object", "additionalProperties": {"type": "integer"}})
    );
    // The keys (data) never reach the schema.
    assert!(!schema.to_string().contains("example.com"));
    let (avro, _) = avro(&values, &opts());
    assert_eq!(
        avro_field(&avro, "by_user")["type"],
        json!({"type": "map", "values": "long"})
    );
    let (proto, _) = proto(&values, &opts());
    assert!(proto.contains("map<string, int64> by_user = 1;"), "{proto}");
}

#[test]
fn many_rare_keys_make_a_map() {
    let values: Vec<Value> = (0..20)
        .map(|i| json!({"counts": { format!("sku_{i}"): i }}))
        .collect();
    let schema = json_schema(&values, &opts());
    assert!(schema["properties"]["counts"]
        .get("additionalProperties")
        .is_some());
    // A few optional fields are still a record.
    let values = [json!({"o": {"a": 1, "b": 2}}), json!({"o": {"a": 1}})];
    let schema = json_schema(&values, &opts());
    assert!(schema["properties"]["o"].get("properties").is_some());
}

#[test]
fn keys_past_the_limit_fold_into_a_map() {
    let mut big = serde_json::Map::new();
    for i in 0..(MAX_OBJECT_KEYS + 10) {
        big.insert(format!("k{i:04}"), json!(i));
    }
    let schema = json_schema(&[json!({ "m": big })], &opts());
    assert_eq!(
        schema["properties"]["m"]["additionalProperties"],
        json!({"type": "integer"})
    );
}

#[test]
fn keys_avro_cannot_name_become_a_map_with_a_note() {
    let values = [json!({"first-name": "a", "age": 3})];
    let (avro, report) = avro(&values, &opts());
    assert_eq!(avro["type"], "map");
    assert_eq!(avro["values"], json!(["string", "long"]));
    assert!(report.notes.iter().any(|n| n.contains("'first-name'")));
    // JSON Schema keeps them as properties.
    let schema = json_schema(&values, &opts());
    assert!(schema["properties"].get("first-name").is_some());
    // Protobuf refuses at the top level.
    assert!(sampler(&values)
        .infer(InferFormat::Protobuf, &opts())
        .is_err());
}

#[test]
fn deny_additional_properties_closes_records_only() {
    let closed = InferOptions {
        additional_properties: false,
        ..opts()
    };
    let values = [json!({"a": {"x": 1}, "m": {"kim@example.com": 1}})];
    let schema = json_schema(&values, &closed);
    assert_eq!(schema["additionalProperties"], false);
    assert_eq!(schema["properties"]["a"]["additionalProperties"], false);
    assert_eq!(
        schema["properties"]["m"]["additionalProperties"],
        json!({"type": "integer"})
    );
}

#[test]
fn logical_types_only_when_asked() {
    let values = [
        json!({"ts": 1_700_000_000_000i64, "id": "123e4567-e89b-12d3-a456-426614174000", "at": "2024-05-01T10:00:00Z", "n": 5}),
        json!({"ts": 1_700_000_100_000i64, "id": "00000000-0000-0000-0000-000000000000", "at": "2024-05-02T10:00:00Z", "n": 6}),
    ];
    let (plain, _) = avro(&values, &opts());
    assert_eq!(avro_field(&plain, "ts")["type"], "long");
    assert_eq!(avro_field(&plain, "id")["type"], "string");
    let logical = InferOptions {
        logical_types: true,
        ..opts()
    };
    let (avro, _) = avro(&values, &logical);
    assert_eq!(
        avro_field(&avro, "ts")["type"],
        json!({"type": "long", "logicalType": "timestamp-millis"})
    );
    assert_eq!(
        avro_field(&avro, "id")["type"],
        json!({"type": "string", "logicalType": "uuid"})
    );
    // Small integers are not timestamps.
    assert_eq!(avro_field(&avro, "n")["type"], "long");
    let (proto, _) = proto(&values, &logical);
    assert!(
        proto.contains("google.protobuf.Timestamp at = 1;"),
        "{proto}"
    );
    assert!(proto.contains("import \"google/protobuf/timestamp.proto\";"));
}

#[test]
fn avro_names_and_namespace() {
    let named = InferOptions {
        name: "user-events.v2".into(),
        namespace: Some("com.acme".into()),
        ..opts()
    };
    let (avro, _) = avro(&[json!({"a": 1})], &named);
    assert_eq!(avro["name"], "UserEventsV2");
    assert_eq!(avro["namespace"], "com.acme");
    let keys: Vec<&String> = avro.as_object().unwrap().keys().collect();
    assert_eq!(keys, ["type", "name", "namespace", "fields"]);
    assert_eq!(pascal_case("1topic", "Record"), "Record1topic");
    assert_eq!(pascal_case("---", "Record"), "Record");
    let bad = InferOptions {
        namespace: Some("com.1acme".into()),
        ..opts()
    };
    assert!(sampler(&[json!({"a": 1})])
        .infer(InferFormat::Avro, &bad)
        .is_err());
}

#[test]
fn avro_record_names_are_unique() {
    // `a_b.c` and `a.b_c` would both be `OrdersABC`.
    let values = [json!({"a_b": {"c": {"x": 1}}, "a": {"b_c": {"y": 1}}})];
    let (avro, _) = avro(&values, &opts());
    let text = avro.to_string();
    assert!(text.contains("\"OrdersABC\""), "{text}");
    assert!(text.contains("\"OrdersABC2\""), "{text}");
}

#[test]
fn top_level_scalars_and_unions() {
    let values = [json!("a"), json!("b"), json!(null)];
    let schema = json_schema(&values, &opts());
    assert_eq!(schema["type"], json!(["string", "null"]));
    let (avro, _) = avro(&values, &opts());
    assert_eq!(avro, json!(["null", "string"]));
    assert!(sampler(&values)
        .infer(InferFormat::Protobuf, &opts())
        .is_err());
}

#[test]
fn protobuf_messages_number_fields_in_name_order() {
    let values = [json!({"b": "x", "a": 1, "c": {"d": [1.5]}})];
    let ns = InferOptions {
        namespace: Some("acme.orders".into()),
        ..opts()
    };
    let (proto, _) = proto(&values, &ns);
    let expected = "syntax = \"proto3\";\n\npackage acme.orders;\n\nmessage Orders {\n  int64 a = 1;\n  string b = 2;\n  C c = 3;\n\n  message C {\n    repeated double d = 1;\n  }\n}\n";
    assert_eq!(proto, expected);
}

#[test]
fn protobuf_lists_of_lists_and_nullable_items() {
    let values = [json!({"grid": [[1, 2], [3]], "xs": [1, null]})];
    let (proto, report) = proto(&values, &opts());
    assert!(
        proto.contains("repeated google.protobuf.Value grid = 1;"),
        "{proto}"
    );
    assert!(proto.contains("repeated int64 xs = 2;"), "{proto}");
    assert!(report.notes.iter().any(|n| n.contains("cannot hold null")));
}

#[test]
fn output_does_not_depend_on_sample_order() {
    let a = json!({"z": 1, "a": {"y": "s", "b": [true]}, "m": null});
    let b = json!({"a": {"b": [], "y": "t", "q": 1.5}, "z": "x"});
    for format in [
        InferFormat::JsonSchema,
        InferFormat::Avro,
        InferFormat::Protobuf,
    ] {
        let one = sampler(&[a.clone(), b.clone()]).infer(format, &opts());
        let two = sampler(&[b.clone(), a.clone()]).infer(format, &opts());
        match (one, two) {
            (Ok(one), Ok(two)) => {
                assert_eq!(one.schema, two.schema, "{format}");
                assert_eq!(one.report, two.report, "{format}");
            }
            (one, two) => assert_eq!(one.is_err(), two.is_err()),
        }
    }
}

#[test]
fn payloads_are_parsed_or_counted() {
    let mut s = Sampler::new();
    assert_eq!(s.add_payload(b"{\"a\":1}", false), Added::Used);
    assert_eq!(
        s.add_payload("\u{FEFF}{\"a\":2}".as_bytes(), false),
        Added::Used
    );
    assert_eq!(s.add_payload(b"plain text", false), Added::NotJson);
    assert_eq!(
        s.add_payload(&[0, 0, 0, 0, 7, 2, 3], false),
        Added::SchemaEncoded(7)
    );
    assert_eq!(s.add_payload(&[0xff, 0xfe], true), Added::NotJson);
    assert_eq!(s.samples(), 2);
    // Keys: plain text is a string.
    let mut keys = Sampler::new();
    assert_eq!(keys.add_payload(b"order-1", true), Added::Used);
    let schema = keys.infer(InferFormat::JsonSchema, &opts()).unwrap().schema;
    assert!(schema.contains("\"type\": \"string\""), "{schema}");
}

#[test]
fn report_paths_cover_arrays_and_maps() {
    let values =
        [json!({"items": [{"sku": "a"}], "m": {"kim@example.com": {"n": 1}}, "odd.key": 1})];
    let report = sampler(&values)
        .infer(InferFormat::JsonSchema, &opts())
        .unwrap()
        .report;
    let paths: Vec<&str> = report.fields.iter().map(|f| f.path.as_str()).collect();
    assert_eq!(
        paths,
        [
            "$.items",
            "$.items[*].sku",
            "$.m",
            "$.m.*.n",
            "$[\"odd.key\"]"
        ]
    );
    assert_eq!(report.samples, 1);
}

#[test]
fn format_names_parse() {
    assert_eq!("avro".parse::<InferFormat>(), Ok(InferFormat::Avro));
    assert_eq!(
        "JSON-SCHEMA".parse::<InferFormat>(),
        Ok(InferFormat::JsonSchema)
    );
    assert_eq!("proto".parse::<InferFormat>(), Ok(InferFormat::Protobuf));
    assert!("xml".parse::<InferFormat>().is_err());
    assert_eq!(InferFormat::Protobuf.schema_type(), "PROTOBUF");
    assert_eq!(InferFormat::JsonSchema.to_string(), "json-schema");
}
