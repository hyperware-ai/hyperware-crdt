use std::{collections::HashSet, marker::PhantomData};

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Map as JsonMap, Value as JsonValue};
use thiserror::Error;
use yrs::{
    Any, Array, ArrayPrelim, GetString, In, Map, MapPrelim, Out, ReadTxn, Transaction,
    TransactionMut, WriteTxn,
    types::{array::ArrayRef, map::MapRef},
};

/// Errors that can occur while translating state to or from the underlying CRDT.
#[derive(Debug, Error)]
pub enum CodecError {
    #[error("serde serialisation failed: {0}")]
    Serde(#[from] serde_json::Error),
    #[error("committee state root map missing")]
    MissingStateRoot,
    #[error("serialised state must be a JSON object at the root")]
    RootNotObject,
    #[error("unsupported value encountered: {0}")]
    UnsupportedValue(String),
}

/// Trait for converting `S` to/from a Yrs document.
pub trait StateCodec<S> {
    /// Populate empty document structures and write the initial state.
    fn initialise(&self, txn: &mut TransactionMut, state: &S) -> Result<(), CodecError>;

    /// Replace the committee state with a fresh value.
    fn write(&self, txn: &mut TransactionMut, state: &S) -> Result<(), CodecError>;

    /// Load the committee state.
    fn read(&self, txn: &Transaction) -> Result<S, CodecError>;
}

const ROOT_KEY: &str = "state";
const MAX_SAFE_JSON_INT: u64 = 1 << 53;

/// Default [`StateCodec`] that mirrors structs into Yrs maps/arrays, enabling field-level diffs.
#[derive(Debug, Clone)]
pub struct StructCodec<S> {
    root_key: &'static str,
    _marker: PhantomData<S>,
}

impl<S> Default for StructCodec<S> {
    fn default() -> Self {
        Self {
            root_key: ROOT_KEY,
            _marker: PhantomData,
        }
    }
}

impl<S> StructCodec<S> {
    pub fn new() -> Self {
        Self::default()
    }

    #[allow(dead_code)]
    pub fn with_root_key(root_key: &'static str) -> Self {
        Self {
            root_key,
            _marker: PhantomData,
        }
    }

    fn root_map<'txn>(&self, txn: &'txn mut TransactionMut) -> MapRef {
        txn.get_or_insert_map(self.root_key)
    }

    fn root_map_ro<'txn>(&self, txn: &'txn Transaction) -> Option<MapRef> {
        txn.get_map(self.root_key)
    }

    pub(crate) fn prepare_empty(&self, txn: &mut TransactionMut) {
        self.root_map(txn);
    }
}

impl<S> StateCodec<S> for StructCodec<S>
where
    S: Serialize + DeserializeOwned,
{
    fn initialise(&self, txn: &mut TransactionMut, state: &S) -> Result<(), CodecError> {
        let map = self.root_map(txn);
        map.clear(txn);
        let value = serde_json::to_value(state)?;
        let obj = value.as_object().ok_or(CodecError::RootNotObject)?;
        sync_map(txn, &map, obj)?;
        Ok(())
    }

    fn write(&self, txn: &mut TransactionMut, state: &S) -> Result<(), CodecError> {
        let map = self.root_map(txn);
        let value = serde_json::to_value(state)?;
        let obj = value.as_object().ok_or(CodecError::RootNotObject)?;
        sync_map(txn, &map, obj)?;
        Ok(())
    }

    fn read(&self, txn: &Transaction) -> Result<S, CodecError> {
        let map = self.root_map_ro(txn).ok_or(CodecError::MissingStateRoot)?;
        let json_map = map_to_json(txn, &map)?;
        let value = JsonValue::Object(json_map);
        Ok(serde_json::from_value(value)?)
    }
}

fn sync_map(
    txn: &mut TransactionMut,
    map: &MapRef,
    new_entries: &JsonMap<String, JsonValue>,
) -> Result<(), CodecError> {
    let mut existing: HashSet<String> = map.keys(txn).map(|k| k.to_string()).collect();
    for (key, value) in new_entries {
        existing.remove(key);
        apply_map_entry(txn, map, key, value)?;
    }

    for key in existing {
        map.remove(txn, &key);
    }

    Ok(())
}

fn apply_map_entry(
    txn: &mut TransactionMut,
    parent: &MapRef,
    key: &str,
    new_value: &JsonValue,
) -> Result<(), CodecError> {
    match new_value {
        JsonValue::Null | JsonValue::Bool(_) | JsonValue::Number(_) | JsonValue::String(_) => {
            let updated = json_to_in(new_value)?;
            if let Some(existing) = parent.get(txn, key) {
                if out_to_json(txn, existing.clone())? == *new_value {
                    return Ok(());
                }
            }
            parent.insert(txn, key, updated);
        }
        JsonValue::Array(items) => {
            let array = ensure_array_entry(txn, parent, key, parent.get(txn, key));
            sync_array(txn, &array, items)?;
        }
        JsonValue::Object(obj) => {
            let map_ref = ensure_map_entry(txn, parent, key, parent.get(txn, key));
            sync_map(txn, &map_ref, obj)?;
        }
    }
    Ok(())
}

fn ensure_map_entry(
    txn: &mut TransactionMut,
    parent: &MapRef,
    key: &str,
    existing: Option<Out>,
) -> MapRef {
    match existing {
        Some(Out::YMap(map)) => map,
        _ => parent.insert(txn, key, MapPrelim::default()),
    }
}

fn ensure_array_entry(
    txn: &mut TransactionMut,
    parent: &MapRef,
    key: &str,
    existing: Option<Out>,
) -> ArrayRef {
    match existing {
        Some(Out::YArray(array)) => array,
        _ => parent.insert(txn, key, ArrayPrelim::default()),
    }
}

fn sync_array(
    txn: &mut TransactionMut,
    array: &ArrayRef,
    new_values: &[JsonValue],
) -> Result<(), CodecError> {
    let old_values = array_to_json(txn, array)?;
    let old_len = old_values.len();
    let new_len = new_values.len();

    let mut prefix = 0usize;
    while prefix < old_len && prefix < new_len && old_values[prefix] == new_values[prefix] {
        prefix += 1;
    }

    let mut suffix = 0usize;
    while suffix < (old_len - prefix) && suffix < (new_len - prefix) {
        if old_values[old_len - 1 - suffix] == new_values[new_len - 1 - suffix] {
            suffix += 1;
        } else {
            break;
        }
    }

    if old_len > prefix + suffix {
        array.remove_range(txn, prefix as u32, (old_len - prefix - suffix) as u32);
    }

    for (offset, value) in new_values[prefix..new_len - suffix].iter().enumerate() {
        let prelim = json_to_in(value)?;
        array.insert(txn, (prefix + offset) as u32, prelim);
    }

    Ok(())
}

fn json_to_in(value: &JsonValue) -> Result<In, CodecError> {
    let in_value = match value {
        JsonValue::Null => In::from(Any::Null),
        JsonValue::Bool(b) => In::from(*b),
        JsonValue::Number(num) => match (num.as_i64(), num.as_u64(), num.as_f64()) {
            (Some(i), _, _) => {
                if i < -(MAX_SAFE_JSON_INT as i64) || i > MAX_SAFE_JSON_INT as i64 {
                    return Err(CodecError::UnsupportedValue(format!(
                        "integer {i} exceeds maximum safe range ({MAX_SAFE_JSON_INT})"
                    )));
                }
                In::from(i)
            }
            (None, Some(u), _) => {
                if u > MAX_SAFE_JSON_INT {
                    return Err(CodecError::UnsupportedValue(format!(
                        "integer {u} exceeds maximum safe range ({MAX_SAFE_JSON_INT})"
                    )));
                }
                In::from(u as i64)
            }
            (_, _, Some(f)) => In::from(f),
            _ => {
                return Err(CodecError::UnsupportedValue(format!(
                    "unsupported number: {num}"
                )));
            }
        },
        JsonValue::String(s) => In::from(s.as_str()),
        JsonValue::Array(items) => {
            let prelim = items
                .iter()
                .map(json_to_in)
                .collect::<Result<ArrayPrelim, _>>()?;
            In::from(prelim)
        }
        JsonValue::Object(map) => {
            let prelim = map
                .iter()
                .map(|(k, v)| Ok((k.as_str(), json_to_in(v)?)))
                .collect::<Result<MapPrelim, CodecError>>()?;
            In::from(prelim)
        }
    };
    Ok(in_value)
}

fn any_to_json(any: &Any) -> Result<JsonValue, CodecError> {
    let value = match any {
        Any::Null | Any::Undefined => JsonValue::Null,
        Any::Bool(b) => JsonValue::Bool(*b),
        Any::Number(n) => {
            if n.fract() == 0.0 {
                if *n >= -(MAX_SAFE_JSON_INT as f64) && *n <= MAX_SAFE_JSON_INT as f64 {
                    if *n >= 0.0 {
                        return Ok(JsonValue::Number((*n as u64).into()));
                    } else {
                        return Ok(JsonValue::Number((*n as i64).into()));
                    }
                }
                return Err(CodecError::UnsupportedValue(format!(
                    "integer {n} exceeds maximum safe range ({MAX_SAFE_JSON_INT})"
                )));
            }
            JsonValue::Number(
                serde_json::Number::from_f64(*n)
                    .ok_or_else(|| CodecError::UnsupportedValue("NaN or infinite number".into()))?,
            )
        }
        Any::BigInt(i) => JsonValue::Number((*i).into()),
        Any::String(s) => JsonValue::String(s.as_ref().to_string()),
        Any::Buffer(buf) => JsonValue::String(BASE64.encode(buf)),
        Any::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items.iter() {
                out.push(any_to_json(item)?);
            }
            JsonValue::Array(out)
        }
        Any::Map(entries) => {
            let mut out = JsonMap::with_capacity(entries.len());
            for (key, value) in entries.as_ref() {
                out.insert(key.clone(), any_to_json(value)?);
            }
            JsonValue::Object(out)
        }
    };
    Ok(value)
}

fn out_to_json<T: ReadTxn>(txn: &T, out: Out) -> Result<JsonValue, CodecError> {
    let value = match out {
        Out::Any(any) => any_to_json(&any)?,
        Out::YText(text) => JsonValue::String(text.get_string(txn)),
        Out::YArray(array) => JsonValue::Array(array_to_json(txn, &array)?),
        Out::YMap(map) => JsonValue::Object(map_to_json(txn, &map)?),
        Out::YXmlElement(_) | Out::YXmlFragment(_) | Out::YXmlText(_) => {
            return Err(CodecError::UnsupportedValue(
                "XML values are not supported in committee state".into(),
            ));
        }
        Out::YDoc(_) => {
            return Err(CodecError::UnsupportedValue(
                "nested documents are not supported in committee state".into(),
            ));
        }
        #[cfg(feature = "weak")]
        Out::YWeakLink(_) => {
            return Err(CodecError::UnsupportedValue(
                "weak links are not supported in committee state".into(),
            ));
        }
        Out::UndefinedRef(_) => {
            return Err(CodecError::UnsupportedValue(
                "undefined shared references are not supported in committee state".into(),
            ));
        }
    };
    Ok(value)
}

fn array_to_json<T: ReadTxn>(txn: &T, array: &ArrayRef) -> Result<Vec<JsonValue>, CodecError> {
    let len = array.len(txn) as usize;
    let mut values = Vec::with_capacity(len);
    for idx in 0..len {
        let out = array
            .get(txn, idx as u32)
            .ok_or_else(|| CodecError::UnsupportedValue("missing array element".into()))?;
        values.push(out_to_json(txn, out)?);
    }
    Ok(values)
}

fn map_to_json<T: ReadTxn>(
    txn: &T,
    map: &MapRef,
) -> Result<JsonMap<String, JsonValue>, CodecError> {
    let mut out = JsonMap::new();
    for (key, value) in map.iter(txn) {
        out.insert(key.to_string(), out_to_json(txn, value)?);
    }
    Ok(out)
}
