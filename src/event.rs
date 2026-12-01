use anyhow::{Result, bail};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use mysql_binlog_connector_rust::column::column_value::ColumnValue;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Map, Value, json};
use std::sync::Arc;

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ColumnSchema {
    pub name: String,
    pub sql_type: String,
    pub unsigned: bool,
    pub binary: bool,
    pub primary_key: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Operation {
    Insert,
    Update,
    Delete,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct CdcEvent {
    pub event_id: String,
    pub source: SourceIdentity,
    pub operation: Operation,
    pub timestamp_unix_seconds: u32,
    pub transaction_id: Option<String>,
    /// Stable SHA-256 fingerprint of the table schema used to decode this row.
    pub schema_version: String,
    /// Column metadata for this version, allowing consumers to retain schema history.
    /// Always available to sinks (Kafka keys use it); omitted from the serialized
    /// row in `compact` output, which publishes it once per version instead.
    #[serde(default, skip_serializing_if = "EventSchema::is_hidden")]
    pub schema: EventSchema,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub position: Option<EventPosition>,
    pub row_ordinal: usize,
    pub before: Option<Map<String, Value>>,
    pub after: Option<Map<String, Value>>,
}

/// A row event together with its JSON encoding. The pipeline serializes each
/// event exactly once (it needs the size for transaction limits); sinks write
/// these bytes instead of serializing again.
#[derive(Clone, Debug)]
pub struct EncodedEvent {
    pub event: CdcEvent,
    pub json: Vec<u8>,
}

impl EncodedEvent {
    pub fn new(event: CdcEvent) -> serde_json::Result<Self> {
        let json = serde_json::to_vec(&event)?;
        Ok(Self { event, json })
    }
}

/// Shared column metadata for one schema version plus whether rows embed it.
#[derive(Clone, Debug, Default)]
pub struct EventSchema {
    pub columns: Arc<Vec<ColumnSchema>>,
    pub embedded: bool,
}

impl EventSchema {
    fn is_hidden(&self) -> bool {
        !self.embedded
    }

    pub fn iter(&self) -> std::slice::Iter<'_, ColumnSchema> {
        self.columns.iter()
    }
}

impl Serialize for EventSchema {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.columns.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for EventSchema {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Ok(Self {
            columns: Arc::new(Vec::deserialize(deserializer)?),
            embedded: true,
        })
    }
}

/// One schema version, published once (per process run) in `compact` output so
/// row events can refer to it by `schema_version` alone.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct SchemaRecord {
    /// Always `"schema"`, so a mixed JSON Lines stream can tell records apart.
    pub record_type: String,
    pub schema_version: String,
    pub database: String,
    pub table: String,
    pub schema: Vec<ColumnSchema>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct SourceIdentity {
    pub database: String,
    pub table: String,
    pub server_id: u32,
}
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct EventPosition {
    pub binlog_file: String,
    pub binlog_position: u32,
}

pub fn row(
    values: &[ColumnValue],
    included: &[bool],
    schema: &[ColumnSchema],
) -> Result<Map<String, Value>> {
    if values.len() != schema.len() || included.len() != schema.len() {
        bail!("row image width does not match resolved table schema");
    }
    let mut object = Map::new();
    for ((value, present), column) in values.iter().zip(included).zip(schema) {
        if *present {
            object.insert(
                column.name.clone(),
                value_json(value, column.unsigned, column.binary)?,
            );
        }
    }
    Ok(object)
}

/// Keep only the columns of an UPDATE `before` image whose value differs from
/// (or is absent in) the `after` image.
pub fn changed_columns(before: Map<String, Value>, after: &Map<String, Value>) -> Map<String, Value> {
    before
        .into_iter()
        .filter(|(name, value)| after.get(name) != Some(value))
        .collect()
}

fn value_json(value: &ColumnValue, unsigned: bool, binary: bool) -> Result<Value> {
    let value = match value {
        ColumnValue::None => Value::Null,
        ColumnValue::Tiny(n) if unsigned => json!(*n as u8),
        ColumnValue::Short(n) if unsigned => json!(*n as u16),
        ColumnValue::Long(n) if unsigned => json!(*n as u32),
        ColumnValue::LongLong(n) if unsigned => json!(*n as u64),
        ColumnValue::Tiny(n) => json!(n),
        ColumnValue::Short(n) => json!(n),
        ColumnValue::Long(n) => json!(n),
        ColumnValue::LongLong(n) => json!(n),
        ColumnValue::Float(n) if n.is_finite() => json!(n),
        ColumnValue::Double(n) if n.is_finite() => json!(n),
        ColumnValue::Float(_) | ColumnValue::Double(_) => {
            bail!("non-finite floating point value is not valid JSON")
        }
        ColumnValue::Decimal(v)
        | ColumnValue::Time(v)
        | ColumnValue::Date(v)
        | ColumnValue::DateTime(v) => json!(v),
        ColumnValue::Timestamp(micros) => json!({"$timestamp_micros": micros}),
        ColumnValue::Year(v) => json!(v),
        ColumnValue::String(bytes) if binary => json!({"$base64": STANDARD.encode(bytes)}),
        ColumnValue::String(bytes) => match std::str::from_utf8(bytes) {
            Ok(s) => json!(s),
            Err(_) => json!({"$base64": STANDARD.encode(bytes)}),
        },
        ColumnValue::Blob(bytes) | ColumnValue::Json(bytes) => {
            json!({"$base64": STANDARD.encode(bytes)})
        }
        ColumnValue::Bit(v) | ColumnValue::Set(v) => json!(v),
        ColumnValue::Enum(v) => json!(v),
    };
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn changed_columns_keeps_only_differing_or_missing_values() {
        let before = json!({"id": 1, "note": "old", "qty": 3, "gone": null});
        let after = json!({"id": 1, "note": "new", "qty": 3});
        let changed = changed_columns(
            before.as_object().unwrap().clone(),
            after.as_object().unwrap(),
        );
        assert_eq!(Value::Object(changed), json!({"note": "old", "gone": null}));
    }

    #[test]
    fn hidden_schema_and_absent_position_are_not_serialized() {
        let mut event = CdcEvent {
            event_id: "1:f:4:0".into(),
            source: SourceIdentity { database: "d".into(), table: "t".into(), server_id: 1 },
            operation: Operation::Insert,
            timestamp_unix_seconds: 0,
            transaction_id: None,
            schema_version: "sha256:x".into(),
            schema: EventSchema {
                columns: Arc::new(vec![ColumnSchema {
                    name: "id".into(),
                    sql_type: "int".into(),
                    unsigned: false,
                    binary: false,
                    primary_key: true,
                }]),
                embedded: true,
            },
            position: Some(EventPosition { binlog_file: "f".into(), binlog_position: 4 }),
            row_ordinal: 0,
            before: None,
            after: Some(Map::new()),
        };
        let full = serde_json::to_value(&event).unwrap();
        assert_eq!(full["schema"][0]["name"], "id");
        assert_eq!(full["position"]["binlog_position"], 4);
        let round_trip: CdcEvent = serde_json::from_value(full).unwrap();
        assert!(round_trip.schema.embedded && round_trip.position.is_some());

        event.schema.embedded = false;
        event.position = None;
        let compact = serde_json::to_value(&event).unwrap();
        assert!(compact.get("schema").is_none() && compact.get("position").is_none());
        assert_eq!(compact["schema_version"], "sha256:x");
    }

    #[test]
    fn unsigned_bigint_keeps_full_u64_range() {
        let got = value_json(&ColumnValue::LongLong(-1), true, false).unwrap();
        assert_eq!(got, json!(u64::MAX));
    }

    #[test]
    fn invalid_text_and_binary_are_explicitly_base64_encoded() {
        assert_eq!(
            value_json(&ColumnValue::String(vec![0xff]), false, false).unwrap(),
            json!({"$base64":"/w=="})
        );
    }

    #[test]
    fn binary_text_column_is_never_mistaken_for_utf8() {
        assert_eq!(
            value_json(&ColumnValue::String(b"valid utf8".to_vec()), false, true).unwrap(),
            json!({"$base64":"dmFsaWQgdXRmOA=="})
        );
    }
}
