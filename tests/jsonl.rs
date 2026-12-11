use sonic_rs::{Value, json};
use std::{
    fs,
    io::Write,
    path::Path,
    process::{Command, Output},
};

fn job() -> Value {
    json!({
        "input": [{
            "id": "data", "format": "jsonl", "path": "input.jsonl",
            "fields": [
                {"name": "amount", "type": "decimal", "precision": 38, "scale": 4},
                {"name": "note", "source_name": "備考", "nullable": true},
                {"name": "enabled", "type": "boolean", "nullable": true},
                {"name": "metadata", "type": "json", "nullable": true}
            ]
        }],
        "output": [{
            "id": "result", "format": "jsonl", "path": "output.jsonl", "mode": "overwrite",
            "sql": "SELECT * FROM data"
        }]
    })
}

fn invoke(dir: &Path, job: &Value, args: &[&str]) -> Output {
    let config = dir.join("job.yml");
    let temp = dir.join("tmp");
    fs::create_dir_all(&temp).unwrap();
    fs::write(&config, job.to_string()).unwrap();
    Command::new(env!("CARGO_BIN_EXE_dxt"))
        .arg(args[0])
        .arg(config)
        .args(&args[1..])
        .args(["--threads", "2", "--temp-dir"])
        .arg(temp)
        .output()
        .unwrap()
}

fn successful(output: Output) -> Output {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

#[test]
fn typed_jsonl_round_trip_preserves_decimal_nulls_and_order_with_compression() {
    let dir = tempfile::tempdir().unwrap();
    let mut job = job();
    job["input"][0]["compression"] = json!("gzip");
    job["output"][0]["compression"] = json!("zstd");
    job["output"][0]["sql"] = json!(
        "SELECT amount, note, enabled, metadata, make_array(enabled, NULL) AS flags FROM data"
    );
    let mut input = flate2::write::GzEncoder::new(
        fs::File::create(dir.path().join("input.jsonl")).unwrap(),
        flate2::Compression::fast(),
    );
    input.write_all(concat!(
        r#"{"enabled":true,"\u5099考":"日本\n語\u000b\\uZZZZ","amount":9007199254740993123456789.2500,"metadata":{"a": [1e+400, null], "s": "\u0061"},"ignored":42}"#, "\r\n",
        r#"{"amount":-125e-2,"備考":"","enabled":false}"#, "\n",
        r#"{"amount":0e999999999999999999999,"備考":null,"metadata":null}"#,
    ).as_bytes()).unwrap();
    input.finish().unwrap();

    let scan = successful(invoke(dir.path(), &job, &["check", "--scan"]));
    assert!(String::from_utf8_lossy(&scan.stdout).contains("3 records scanned"));
    successful(invoke(dir.path(), &job, &["run"]));
    let output = fs::File::open(dir.path().join("output.jsonl")).unwrap();
    let output = String::from_utf8(zstd::stream::decode_all(output).unwrap()).unwrap();
    let lines: Vec<_> = output.lines().collect();
    assert_eq!(lines.len(), 3);
    assert!(output.ends_with('\n'));
    assert!(lines[0].contains("\"amount\":9007199254740993123456789.2500"));
    let first: Value = sonic_rs::from_str(lines[0]).unwrap();
    assert_eq!(first["note"], "日本\n語\u{000b}\\uZZZZ");
    assert_eq!(first["metadata"], r#"{"a": [1e+400, null], "s": "\u0061"}"#);
    assert_eq!(first["flags"], json!([true, null]));
    let second: Value = sonic_rs::from_str(lines[1]).unwrap();
    assert_eq!(
        second,
        json!({"amount": -1.25,"note":"","enabled":false,"metadata":null,"flags":[false,null]})
    );
    let third: Value = sonic_rs::from_str(lines[2]).unwrap();
    assert_eq!(
        third,
        json!({"amount":0.0,"note":null,"enabled":null,"metadata":null,"flags":[null,null]})
    );
}

#[test]
fn invalid_lines_report_the_record_and_preserve_existing_outputs() {
    let dir = tempfile::tempdir().unwrap();
    let job = job();
    let output_path = dir.path().join("output.jsonl");
    fs::write(&output_path, b"existing\n").unwrap();
    let valid = b"{\"amount\":0}\r\n";
    for (invalid, reason) in [
        (&b"\n"[..], "EOF"),
        (&b"[]"[..], "one JSON object"),
        (&b"{\"amount\":1,\"amount\":2}"[..], "duplicate JSON key"),
        (
            &br#"{"amount":1,"ignored":0,"\u0069gnored":1}"#[..],
            "duplicate JSON key",
        ),
        (&br#"{"amount":1} {}"#[..], "trailing characters"),
        (
            &br#"{"amount":1,"ignored":["\uZZZZ"]}"#[..],
            "Unicode escape",
        ),
        (&b"{\"amount\":1e-5}"[..], "excess fractional digits"),
        (&b"{\"amount\":\"1\"}"[..], "column amount"),
        (&b"{}"[..], "NULL in non-nullable column"),
        (
            &b"{\"amount\":1,\"enabled\":\"true\"}"[..],
            "expected a JSON boolean",
        ),
        (&b"{\"amount\":1,\"extra\":\"\xff\"}"[..], "UTF-8"),
    ] {
        fs::write(
            dir.path().join("input.jsonl"),
            [valid.as_slice(), invalid].concat(),
        )
        .unwrap();
        let failure = invoke(dir.path(), &job, &["check", "--scan"]);
        let log = String::from_utf8_lossy(&failure.stderr);
        assert_eq!(failure.status.code(), Some(3), "{log}");
        assert!(
            log.contains(&format!("record 2 byte {}", valid.len())),
            "{log}"
        );
        assert!(log.contains(reason), "{log}");
    }
    let failure = invoke(dir.path(), &job, &["run"]);
    assert_eq!(failure.status.code(), Some(3));
    assert_eq!(fs::read(output_path).unwrap(), b"existing\n");
}
