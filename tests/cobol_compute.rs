use serde_json::{Value, json};
use std::{
    fs,
    path::Path,
    process::{Command, Output},
};

fn job(directory: &Path, mode: Option<&str>, sql: &str) -> Value {
    fs::write(
        directory.join("input.csv"),
        "id,amount,divisor\na,1,6\nb,-1,6\nc,,0\n",
    )
    .unwrap();
    let mut job = json!({
        "input": [{
            "id": "data", "path": "input.csv", "format": "csv", "encoding": "utf-8",
            "fields": [
                {"name": "id"},
                {"name": "amount", "type": "decimal", "precision": 8, "nullable": true},
                {"name": "divisor", "type": "decimal", "precision": 8}
            ]
        }],
        "output": [{
            "id": "result", "path": "result.csv", "format": "csv", "encoding": "utf-8",
            "mode": "overwrite", "sql": sql
        }]
    });
    if let Some(mode) = mode {
        job["cobol"] = json!({ "mode": mode });
    }
    job
}

fn run(directory: &Path, job: &Value, operation: &str) -> Output {
    let path = directory.join("job.yml");
    fs::write(&path, job.to_string()).unwrap();
    Command::new(env!("CARGO_BIN_EXE_dxt"))
        .arg(operation)
        .arg(path)
        .output()
        .unwrap()
}

#[test]
fn process_and_output_use_the_same_receiving_scale_and_rounding_rules() {
    let directory = tempfile::tempdir().unwrap();
    let mut job = job(
        directory.path(),
        Some("fujitsu-18"),
        "SELECT id, truncated, rounded, cobol_compute_rounded(amount / divisor * 6, 2) AS chained, 1 / 6 AS native FROM amounts",
    );
    job["process"] = json!([{"id":"amounts","sql":
        "SELECT id, amount, divisor, cobol_compute(amount / divisor, 2) AS truncated, COBOL_COMPUTE_ROUNDED(amount / divisor, 2) AS rounded FROM data"
    }]);
    let result = run(directory.path(), &job, "run");
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert_eq!(
        fs::read_to_string(directory.path().join("result.csv")).unwrap(),
        "id,truncated,rounded,chained,native\na,0.16,0.17,1.00,0\nb,-0.16,-0.17,-1.00,0\nc,,,,0\n"
    );
}

#[test]
fn the_five_modes_apply_their_own_intermediate_precision() {
    let directory = tempfile::tempdir().unwrap();
    let sql = "SELECT
        cobol_compute(1000000000000000 * 1000000000000000 / 1000000000000000, 0) AS wide31,
        cobol_compute(100000000000000000 * 100000000000000000 / 100000000000000000, 0) AS wide35,
        cobol_compute((1 / 6) * 6, 2) AS chained,
        arrow_typeof(cobol_compute(0, 2)) AS result_type";
    for (mode, expected) in [
        (
            "standard-2002",
            "1000000000000000,100000000000000000,1.00,\"Decimal128(38, 2)\"",
        ),
        ("ibm-compat", "0,0,0.96,\"Decimal128(18, 2)\""),
        (
            "ibm-extend",
            "1000000000000000,0,0.96,\"Decimal128(31, 2)\"",
        ),
        ("fujitsu-18", "0,0,0.96,\"Decimal128(18, 2)\""),
        (
            "fujitsu-31",
            "1000000000000000,100000000000000000,0.96,\"Decimal128(31, 2)\"",
        ),
    ] {
        let job = job(directory.path(), Some(mode), sql);
        let result = run(directory.path(), &job, "run");
        assert!(
            result.status.success(),
            "{mode}: {}",
            String::from_utf8_lossy(&result.stderr)
        );
        let output = fs::read_to_string(directory.path().join("result.csv")).unwrap();
        assert_eq!(
            output,
            format!("wide31,wide35,chained,result_type\n{expected}\n"),
            "{mode}"
        );
    }
}

#[test]
fn decimal_literals_and_receiving_rounding_do_not_pass_through_float() {
    let directory = tempfile::tempdir().unwrap();
    let job = job(directory.path(), Some("standard-2002"),
        "SELECT cobol_compute(123456789012345678.01 - 123456789012345678, 2) AS cents,
                cobol_compute(CAST(123456789012345678.01 AS DECIMAL(22, 2)) - 123456789012345678, 2) AS cast_cents,
                cobol_compute_rounded(-(123 + 0.455), 2) AS negative,
                cobol_compute_rounded(155, -1) AS tens,
                cobol_compute(1 + 0.00000000000000000000000000000005 - 1, 32) AS standard_intermediate,
                cobol_compute(1 / 7, 32) AS standard_assignment");
    let result = run(directory.path(), &job, "run");
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert_eq!(
        fs::read_to_string(directory.path().join("result.csv")).unwrap(),
        "cents,cast_cents,negative,tens,standard_intermediate,standard_assignment\n0.01,0.01,-123.46,160,0.00000000000000000000000000000010,0.14285714285714285714285714285710\n"
    );
}

#[test]
fn cobol_compute_validates_configuration_scale_operand_types_and_size_errors() {
    let directory = tempfile::tempdir().unwrap();
    for (mode, expression, operation, code, message) in [
        (
            None,
            "cobol_compute(1, 2)",
            "check",
            4,
            "requires cobol.mode",
        ),
        (
            Some("fujitsu-18-rounded"),
            "1",
            "check",
            2,
            "unknown variant",
        ),
        (
            Some("fujitsu-18"),
            "cobol_compute(1)",
            "check",
            4,
            "requires exactly two arguments",
        ),
        (
            Some("fujitsu-18"),
            "cobol_compute(1, 19)",
            "check",
            4,
            "scale must be an integer literal",
        ),
        (
            Some("fujitsu-18"),
            "cobol_compute(1, 1.5)",
            "check",
            4,
            "scale must be an integer literal",
        ),
        (
            Some("fujitsu-18"),
            "cobol_compute(1, amount)",
            "check",
            4,
            "scale must be an integer literal",
        ),
        (
            Some("fujitsu-18"),
            "cobol_compute(CAST(amount AS DOUBLE), 2)",
            "check",
            4,
            "requires integer or Decimal",
        ),
        (
            Some("fujitsu-18"),
            "cobol_compute(1 % 2, 2)",
            "check",
            4,
            "unsupported COBOL arithmetic operator",
        ),
        (
            Some("ibm-extend"),
            "cobol_compute_rounded(1, 31)",
            "check",
            4,
            "does not support scale 31",
        ),
        (
            Some("fujitsu-18"),
            "cobol_compute(amount / (divisor - divisor), 2)",
            "run",
            4,
            "division by zero",
        ),
        (
            Some("fujitsu-18"),
            "cobol_compute_rounded(999999999999999999.5 * amount, 0)",
            "run",
            4,
            "numeric overflow",
        ),
    ] {
        let sql = format!("SELECT {expression} AS value FROM data");
        let job = job(directory.path(), mode, &sql);
        let result = run(directory.path(), &job, operation);
        let stderr = String::from_utf8_lossy(&result.stderr);
        assert_eq!(result.status.code(), Some(code), "{sql}\n{stderr}");
        assert!(stderr.contains(message), "{sql}\n{stderr}");
        assert!(!directory.path().join("result.csv").exists(), "{sql}");
    }
}
