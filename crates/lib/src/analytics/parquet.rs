//! Pure-Rust AES-256-GCM uniform Parquet Modular Encryption writer and reader (#232 / A-01, #231 / E-05).
//!
//! Uses `WriterVersion::PARQUET_1_0` (`DataPageV1`) and uniform `footer_key` encryption so files
//! written by `bedrock-analytics` decrypt cleanly in DuckDB (`read_parquet(..., encryption_config := ...)`).

use std::sync::Arc;

use arrow_array::{
    Array, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray, TimestampNanosecondArray,
};
use axum::body::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::{ArrowReaderOptions, ParquetRecordBatchReaderBuilder};
use parquet::basic::Compression;
use parquet::encryption::decrypt::FileDecryptionProperties;
use parquet::encryption::encrypt::FileEncryptionProperties;
use parquet::file::metadata::{KeyValue, PageIndexPolicy};
use parquet::file::properties::{WriterProperties, WriterVersion};

use super::schema::{EventRow, FileStats, LogRow, MetricRow, RowBatch, SpanRow, TableKind};
use crate::crypto::{CryptoError, DerivedKey};

const FILE_ID_METADATA_KEY: &str = "bedrock.file_id";
const ENCRYPTED_MAGIC: &[u8] = b"PARE";

/// Sorts `batch` by timestamp and writes an AES-256-GCM encrypted Parquet buffer with no plaintext fallback.
pub fn write_encrypted_parquet(
    batch: &RowBatch,
    key: &DerivedKey,
    file_id: &str,
) -> Result<(Vec<u8>, FileStats), CryptoError> {
    if batch.is_empty() {
        return Err(CryptoError::InvalidInput(
            "cannot write empty Parquet batch".into(),
        ));
    }
    if file_id.is_empty() {
        return Err(CryptoError::InvalidInput(
            "Parquet file_id must not be empty".into(),
        ));
    }
    let mut sorted = batch.clone();
    sorted.sort_by_timestamp();
    let stats = sorted.stats();
    let record_batch = to_record_batch(&sorted)?;

    // Omit `aad_prefix` because DuckDB ignores it when computing GCM AAD (parquet_crypto.cpp).
    // `aad_file_unique` (8 random bytes) stays enabled per PME, and `bedrock.file_id` is bound
    // inside the AES-256-GCM encrypted footer metadata instead.
    let encryption = FileEncryptionProperties::builder(key.as_bytes().to_vec())
        .build()
        .map_err(|e| CryptoError::InvalidInput(format!("parquet encryption config: {e}")))?;

    let props = WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_1_0)
        .set_compression(Compression::ZSTD(Default::default()))
        .set_key_value_metadata(Some(vec![KeyValue::new(
            FILE_ID_METADATA_KEY.into(),
            Some(file_id.to_owned()),
        )]))
        .with_file_encryption_properties(encryption)
        .build();

    let mut out = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut out, record_batch.schema(), Some(props))
        .map_err(|e| CryptoError::InvalidInput(format!("parquet writer init: {e}")))?;
    writer
        .write(&record_batch)
        .map_err(|e| CryptoError::InvalidInput(format!("parquet write: {e}")))?;
    writer
        .close()
        .map_err(|e| CryptoError::InvalidInput(format!("parquet close: {e}")))?;
    Ok((out, stats))
}

/// Decrypts and decodes an AES-256-GCM encrypted Parquet buffer into a [`RowBatch`].
///
/// Maps all decryption, authentication, AAD mismatch, and decode failures to [`CryptoError::Corruption`].
pub fn read_encrypted_parquet(
    bytes: Bytes,
    table: TableKind,
    key: &DerivedKey,
    expected_file_id: Option<&str>,
) -> Result<RowBatch, CryptoError> {
    // The decoder reads a plaintext file without using the key, so require an encrypted footer.
    if !(bytes.starts_with(ENCRYPTED_MAGIC) && bytes.ends_with(ENCRYPTED_MAGIC)) {
        return Err(CryptoError::Corruption(
            "parquet file is not encrypted".into(),
        ));
    }
    let decryption = FileDecryptionProperties::builder(key.as_bytes().to_vec())
        .build()
        .map_err(|e| CryptoError::Corruption(format!("parquet decryption config: {e}")))?;
    let options = ArrowReaderOptions::new()
        .with_file_decryption_properties(decryption)
        .with_page_index_policy(PageIndexPolicy::Optional);
    let reader_builder = ParquetRecordBatchReaderBuilder::try_new_with_options(bytes, options)
        .map_err(|e| CryptoError::Corruption(format!("parquet open/auth failed: {e}")))?;
    if let Some(expected) = expected_file_id {
        let actual = reader_builder
            .metadata()
            .file_metadata()
            .key_value_metadata()
            .and_then(|entries| {
                entries
                    .iter()
                    .find(|kv| kv.key == FILE_ID_METADATA_KEY)
                    .and_then(|kv| kv.value.as_deref())
            });
        if actual != Some(expected) {
            return Err(CryptoError::Corruption(format!(
                "parquet file_id mismatch: expected {expected}, got {actual:?}"
            )));
        }
    }
    let reader = reader_builder
        .build()
        .map_err(|e| CryptoError::Corruption(format!("parquet reader build failed: {e}")))?;

    let mut batches = Vec::new();
    for item in reader {
        let batch =
            item.map_err(|e| CryptoError::Corruption(format!("parquet read/auth failed: {e}")))?;
        batches.push(batch);
    }
    from_record_batches(table, &batches)
}

fn to_record_batch(batch: &RowBatch) -> Result<RecordBatch, CryptoError> {
    let schema = batch.table().arrow_schema();
    let columns: Vec<Arc<dyn Array>> = match batch {
        RowBatch::Events(rows) => vec![
            Arc::new(
                TimestampNanosecondArray::from(
                    rows.iter().map(|r| r.timestamp_ns).collect::<Vec<_>>(),
                )
                .with_timezone("UTC"),
            ),
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.committed_at_ms).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter()
                    .map(|r| r.event_name.as_str())
                    .collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter()
                    .map(|r| r.index_key.as_deref())
                    .collect::<Vec<_>>(),
            )),
            Arc::new(Float64Array::from(
                rows.iter().map(|r| r.value).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter()
                    .map(|r| r.attributes_json.as_deref())
                    .collect::<Vec<_>>(),
            )),
        ],
        RowBatch::Logs(rows) => vec![
            Arc::new(
                TimestampNanosecondArray::from(
                    rows.iter().map(|r| r.timestamp_ns).collect::<Vec<_>>(),
                )
                .with_timezone("UTC"),
            ),
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.committed_at_ms).collect::<Vec<_>>(),
            )),
            Arc::new(Int32Array::from(
                rows.iter().map(|r| r.severity_number).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter()
                    .map(|r| r.severity_text.as_str())
                    .collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter()
                    .map(|r| r.service_name.as_str())
                    .collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter()
                    .map(|r| r.trace_id.as_deref())
                    .collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter()
                    .map(|r| r.span_id.as_deref())
                    .collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.body.as_str()).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter()
                    .map(|r| r.attributes_json.as_deref())
                    .collect::<Vec<_>>(),
            )),
        ],
        RowBatch::Spans(rows) => vec![
            Arc::new(
                TimestampNanosecondArray::from(
                    rows.iter().map(|r| r.timestamp_ns).collect::<Vec<_>>(),
                )
                .with_timezone("UTC"),
            ),
            Arc::new(
                TimestampNanosecondArray::from(
                    rows.iter().map(|r| r.end_timestamp_ns).collect::<Vec<_>>(),
                )
                .with_timezone("UTC"),
            ),
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.duration_ns).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.committed_at_ms).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter()
                    .map(|r| r.service_name.as_str())
                    .collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.trace_id.as_str()).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.span_id.as_str()).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter()
                    .map(|r| r.parent_span_id.as_deref())
                    .collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.name.as_str()).collect::<Vec<_>>(),
            )),
            Arc::new(Int32Array::from(
                rows.iter().map(|r| r.kind).collect::<Vec<_>>(),
            )),
            Arc::new(Int32Array::from(
                rows.iter().map(|r| r.status_code).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter()
                    .map(|r| r.status_message.as_deref())
                    .collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter()
                    .map(|r| r.attributes_json.as_deref())
                    .collect::<Vec<_>>(),
            )),
        ],
        RowBatch::Metrics(rows) => vec![
            Arc::new(
                TimestampNanosecondArray::from(
                    rows.iter().map(|r| r.timestamp_ns).collect::<Vec<_>>(),
                )
                .with_timezone("UTC"),
            ),
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.committed_at_ms).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter()
                    .map(|r| r.service_name.as_str())
                    .collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter()
                    .map(|r| r.metric_name.as_str())
                    .collect::<Vec<_>>(),
            )),
            Arc::new(Int32Array::from(
                rows.iter().map(|r| r.metric_type).collect::<Vec<_>>(),
            )),
            Arc::new(Float64Array::from(
                rows.iter().map(|r| r.value_f64).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.value_i64).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.unit.as_deref()).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter()
                    .map(|r| r.attributes_json.as_deref())
                    .collect::<Vec<_>>(),
            )),
        ],
    };
    RecordBatch::try_new(schema, columns)
        .map_err(|e| CryptoError::InvalidInput(format!("arrow record batch: {e}")))
}

fn col<T: 'static>(batch: &RecordBatch, idx: usize) -> Result<&T, CryptoError> {
    batch
        .columns()
        .get(idx)
        .and_then(|column| column.as_any().downcast_ref::<T>())
        .ok_or_else(|| CryptoError::Corruption(format!("unexpected column {idx} type")))
}

fn opt_str(col: &StringArray, row: usize) -> Option<String> {
    (!col.is_null(row)).then(|| col.value(row).to_owned())
}

fn opt_f64(col: &Float64Array, row: usize) -> Option<f64> {
    (!col.is_null(row)).then(|| col.value(row))
}

fn opt_i64(col: &Int64Array, row: usize) -> Option<i64> {
    (!col.is_null(row)).then(|| col.value(row))
}

fn from_record_batches(table: TableKind, batches: &[RecordBatch]) -> Result<RowBatch, CryptoError> {
    match table {
        TableKind::Events => {
            let mut rows = Vec::new();
            for b in batches {
                let ts = col::<TimestampNanosecondArray>(b, 0)?;
                let committed = col::<Int64Array>(b, 1)?;
                let name = col::<StringArray>(b, 2)?;
                let index_key = col::<StringArray>(b, 3)?;
                let value = col::<Float64Array>(b, 4)?;
                let attrs = col::<StringArray>(b, 5)?;
                for i in 0..b.num_rows() {
                    rows.push(EventRow {
                        timestamp_ns: ts.value(i),
                        committed_at_ms: committed.value(i),
                        event_name: name.value(i).to_owned(),
                        index_key: opt_str(index_key, i),
                        value: opt_f64(value, i),
                        attributes_json: opt_str(attrs, i),
                    });
                }
            }
            Ok(RowBatch::Events(rows))
        }
        TableKind::Logs => {
            let mut rows = Vec::new();
            for b in batches {
                let ts = col::<TimestampNanosecondArray>(b, 0)?;
                let committed = col::<Int64Array>(b, 1)?;
                let sev_num = col::<Int32Array>(b, 2)?;
                let sev_txt = col::<StringArray>(b, 3)?;
                let svc = col::<StringArray>(b, 4)?;
                let trace = col::<StringArray>(b, 5)?;
                let span = col::<StringArray>(b, 6)?;
                let body = col::<StringArray>(b, 7)?;
                let attrs = col::<StringArray>(b, 8)?;
                for i in 0..b.num_rows() {
                    rows.push(LogRow {
                        timestamp_ns: ts.value(i),
                        committed_at_ms: committed.value(i),
                        severity_number: sev_num.value(i),
                        severity_text: sev_txt.value(i).to_owned(),
                        service_name: svc.value(i).to_owned(),
                        trace_id: opt_str(trace, i),
                        span_id: opt_str(span, i),
                        body: body.value(i).to_owned(),
                        attributes_json: opt_str(attrs, i),
                    });
                }
            }
            Ok(RowBatch::Logs(rows))
        }
        TableKind::Spans => {
            let mut rows = Vec::new();
            for b in batches {
                let ts = col::<TimestampNanosecondArray>(b, 0)?;
                let end_ts = col::<TimestampNanosecondArray>(b, 1)?;
                let dur = col::<Int64Array>(b, 2)?;
                let committed = col::<Int64Array>(b, 3)?;
                let svc = col::<StringArray>(b, 4)?;
                let trace = col::<StringArray>(b, 5)?;
                let span = col::<StringArray>(b, 6)?;
                let parent = col::<StringArray>(b, 7)?;
                let name = col::<StringArray>(b, 8)?;
                let kind = col::<Int32Array>(b, 9)?;
                let status_code = col::<Int32Array>(b, 10)?;
                let status_msg = col::<StringArray>(b, 11)?;
                let attrs = col::<StringArray>(b, 12)?;
                for i in 0..b.num_rows() {
                    rows.push(SpanRow {
                        timestamp_ns: ts.value(i),
                        end_timestamp_ns: end_ts.value(i),
                        duration_ns: dur.value(i),
                        committed_at_ms: committed.value(i),
                        service_name: svc.value(i).to_owned(),
                        trace_id: trace.value(i).to_owned(),
                        span_id: span.value(i).to_owned(),
                        parent_span_id: opt_str(parent, i),
                        name: name.value(i).to_owned(),
                        kind: kind.value(i),
                        status_code: status_code.value(i),
                        status_message: opt_str(status_msg, i),
                        attributes_json: opt_str(attrs, i),
                    });
                }
            }
            Ok(RowBatch::Spans(rows))
        }
        TableKind::Metrics => {
            let mut rows = Vec::new();
            for b in batches {
                let ts = col::<TimestampNanosecondArray>(b, 0)?;
                let committed = col::<Int64Array>(b, 1)?;
                let svc = col::<StringArray>(b, 2)?;
                let mname = col::<StringArray>(b, 3)?;
                let mtype = col::<Int32Array>(b, 4)?;
                let vf64 = col::<Float64Array>(b, 5)?;
                let vi64 = col::<Int64Array>(b, 6)?;
                let unit = col::<StringArray>(b, 7)?;
                let attrs = col::<StringArray>(b, 8)?;
                for i in 0..b.num_rows() {
                    rows.push(MetricRow {
                        timestamp_ns: ts.value(i),
                        committed_at_ms: committed.value(i),
                        service_name: svc.value(i).to_owned(),
                        metric_name: mname.value(i).to_owned(),
                        metric_type: mtype.value(i),
                        value_f64: opt_f64(vf64, i),
                        value_i64: opt_i64(vi64, i),
                        unit: opt_str(unit, i),
                        attributes_json: opt_str(attrs, i),
                    });
                }
            }
            Ok(RowBatch::Metrics(rows))
        }
    }
}
