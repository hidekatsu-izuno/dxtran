//! Line-delimited Arrow JSON output with explicit nulls and bounded records.
use crate::{
    compression::Output,
    config::Format,
    encoding::TextEncoding,
    error::{Error, Result},
    framing::MAX_RECORD,
    layout::RecordLayout,
};
use datafusion::arrow::{
    array::StructArray,
    datatypes::{Field, FieldRef, Schema, SchemaRef},
    json::writer::{EncoderOptions, make_encoder},
    record_batch::RecordBatch,
};
use std::{collections::BTreeSet, io::Write, sync::Arc};

fn root(schema: &Schema) -> FieldRef {
    Arc::new(Field::new_struct("", schema.fields().clone(), false))
}

pub(crate) fn layout(schema: SchemaRef) -> Result<RecordLayout> {
    let mut names = BTreeSet::new();
    for field in schema.fields() {
        if !crate::config::identifier(field.name()) || !names.insert(field.name()) {
            return Err(Error::config(
                "JSONL output column names must be unique public identifiers",
            ));
        }
    }
    let field = root(&schema);
    let empty = StructArray::from(RecordBatch::new_empty(schema.clone()));
    make_encoder(&field, &empty, &EncoderOptions::default()).map_err(|e| {
        Error::config(format!(
            "unsupported JSONL output schema: {e}; use SQL CAST"
        ))
    })?;
    Ok(RecordLayout {
        fields: Vec::new(),
        schema,
        length: 0,
        rest: false,
        separator: Vec::new(),
        max_record_length: MAX_RECORD,
        format: Format::Jsonl,
        encoding: TextEncoding::UTF_8,
        lines: None,
        conditional: None,
        repeated: None,
        checks: Default::default(),
    })
}

pub(super) struct Writer {
    output: Output,
    buffer: Vec<u8>,
}

impl Writer {
    pub(super) fn new(output: Output) -> Self {
        Self {
            output,
            buffer: Vec::new(),
        }
    }

    pub(super) fn write_batch(
        &mut self,
        batch: RecordBatch,
        rows: &mut u64,
        id: &str,
    ) -> Result<()> {
        let batch_rows = batch.num_rows();
        let field = root(batch.schema_ref());
        let array = StructArray::from(batch);
        let options = EncoderOptions::default().with_explicit_nulls(true);
        let mut encoder = make_encoder(&field, &array, &options).map_err(|e| {
            Error::output(e.to_string()).context(format!("output {id} record {}", *rows + 1))
        })?;
        for row in 0..batch_rows {
            let context = |e: Error| e.context(format!("output {id} record {}", *rows + 1));
            self.buffer.clear();
            encoder.encode(row, &mut self.buffer);
            if self.buffer.len() >= MAX_RECORD {
                return Err(context(Error::output("JSONL record exceeds 16 MiB")));
            }
            self.buffer.push(b'\n');
            self.output
                .write_all(&self.buffer)
                .map_err(|e| context(Error::output(e.to_string())))?;
            *rows += 1;
        }
        Ok(())
    }

    pub(super) fn finish(self) -> Result<()> {
        self.output
            .finish()
            .map_err(|e| Error::output(e.to_string()))
    }
}
