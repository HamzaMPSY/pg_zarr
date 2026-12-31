//! A single authoritative v2 snapshot for the lifetime of one scan.

use std::{collections::HashMap, fmt};

use serde::Deserialize;
use serde::de::{Deserializer, Error as _, MapAccess, Visitor};
use serde_json::value::RawValue;

use super::store::MAX_METADATA_OBJECT_BYTES;
use super::{ZarrFdwError, ZarrFdwResult};

// Preserve original numbers and duplicate fields for the existing metadata
// parsers. An unrelated array may have a dtype this scan cannot execute.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ConsolidatedV2 {
    zarr_consolidated_format: u8,
    #[serde(deserialize_with = "read_documents")]
    metadata: HashMap<String, Box<RawValue>>,
}

impl ConsolidatedV2 {
    pub(super) fn parse(bytes: &[u8]) -> ZarrFdwResult<Self> {
        if bytes.len() > MAX_METADATA_OBJECT_BYTES {
            return Err(ZarrFdwError::InvalidMetadata(
                ".zmetadata exceeds the 1 MiB limit".into(),
            ));
        }
        // serde also accepts structs in positional array form.
        if !bytes.trim_ascii_start().starts_with(b"{") {
            return Err(ZarrFdwError::InvalidMetadata(
                ".zmetadata must be a JSON object".into(),
            ));
        }
        let manifest: Self = serde_json::from_slice(bytes)
            .map_err(|e| ZarrFdwError::InvalidMetadata(format!("invalid .zmetadata: {e}")))?;
        if manifest.zarr_consolidated_format != 1 {
            return Err(ZarrFdwError::InvalidMetadata(
                ".zmetadata requires zarr_consolidated_format 1".into(),
            ));
        }
        Ok(manifest)
    }

    pub(super) fn get(&self, key: &str) -> Option<Vec<u8>> {
        self.metadata
            .get(key)
            .map(|doc| doc.get().as_bytes().to_vec())
    }
}

fn read_documents<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<HashMap<String, Box<RawValue>>, D::Error> {
    struct Documents;
    impl<'de> Visitor<'de> for Documents {
        type Value = HashMap<String, Box<RawValue>>;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a map of v2 metadata paths to JSON objects")
        }

        fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
            #[derive(Deserialize)]
            struct Node {
                zarr_format: u8,
            }

            let mut docs = HashMap::new();
            while let Some((key, doc)) = map.next_entry::<String, Box<RawValue>>()? {
                let (prefix, name) = validate_key(&key).map_err(M::Error::custom)?;
                if !doc.get().starts_with('{') {
                    return Err(M::Error::custom("metadata entries must be JSON objects"));
                }
                if name != ".zattrs" {
                    let version =
                        serde_json::from_str::<Node>(doc.get()).map_err(M::Error::custom)?;
                    if version.zarr_format != 2 {
                        return Err(M::Error::custom("expected a Zarr v2 node"));
                    }
                    let other = if name == ".zarray" {
                        ".zgroup"
                    } else {
                        ".zarray"
                    };
                    if docs.contains_key(&format!("{prefix}{other}")) {
                        return Err(M::Error::custom("node contains both .zarray and .zgroup"));
                    }
                }
                if docs.insert(key, doc).is_some() {
                    return Err(M::Error::custom("duplicate metadata path"));
                }
            }
            Ok(docs)
        }
    }
    deserializer.deserialize_map(Documents)
}

fn validate_key(key: &str) -> Result<(&str, &str), &'static str> {
    let mut parts = key.split('/');
    let name = parts.next_back().unwrap_or_default();
    if !matches!(name, ".zattrs" | ".zarray" | ".zgroup") {
        return Err("expected .zarray, .zgroup or .zattrs metadata");
    }
    let lower = key.to_ascii_lowercase();
    if key.len() > 8192
        || key
            .chars()
            .any(|c| matches!(c, '\\' | '?' | '#') || c.is_control())
        || ["%2f", "%5c", "%2e"]
            .iter()
            .any(|escape| lower.contains(escape))
        || parts.any(|p| {
            matches!(
                p,
                "" | "." | ".." | ".zarray" | ".zattrs" | ".zgroup" | ".zmetadata" | "zarr.json"
            )
        })
    {
        return Err("unsafe or reserved metadata path");
    }
    Ok((&key[..key.len() - name.len()], name))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn preserves_raw_documents_and_allows_unselected_array_types() {
        let bytes = br#"{
          "zarr_consolidated_format": 1,
          "metadata": {
            ".zgroup": {"zarr_format":2},
            "grid/label/.zarray": {"zarr_format":2,"dtype":"<U5"},
            "grid/.zattrs": {"scale_factor":1.000000000000000001}
          }
        }"#;
        let manifest = ConsolidatedV2::parse(bytes).unwrap();
        assert_eq!(
            manifest.get("grid/.zattrs").unwrap(),
            br#"{"scale_factor":1.000000000000000001}"#
        );
        assert!(manifest.get(".zgroup").is_some());
        assert!(manifest.get(".zattrs").is_none());
        assert!(manifest.get("grid/zarr.json").is_none());
    }

    #[test]
    fn requires_one_bounded_format_one_manifest() {
        for text in [
            "garbage",
            "[1,{}]",
            r#"{"metadata":{}}"#,
            r#"{"zarr_consolidated_format":1}"#,
            r#"{"zarr_consolidated_format":2,"metadata":{}}"#,
            r#"{"zarr_consolidated_format":1,"metadata":[]}"#,
            r#"{"zarr_consolidated_format":1,"metadata":{},"metadata":{}}"#,
            r#"{"zarr_consolidated_format":1,"metadata":{}} {}"#,
        ] {
            assert!(ConsolidatedV2::parse(text.as_bytes()).is_err(), "{text}");
        }
        let mut bytes =
            br#"{"zarr_consolidated_format":1,"metadata":{".zgroup":{"zarr_format":2}}}"#.to_vec();
        bytes.resize(MAX_METADATA_OBJECT_BYTES, b' ');
        assert!(ConsolidatedV2::parse(&bytes).is_ok());
        bytes.push(b' ');
        assert!(ConsolidatedV2::parse(&bytes).is_err());
    }

    #[test]
    fn rejects_ambiguous_or_mixed_metadata() {
        for entries in [
            r#"".zattrs":null"#,
            r#"".zattrs":[]"#,
            r#"".zarray":{}"#,
            r#"".zarray":{"zarr_format":3}"#,
            r#"".zgroup":{"zarr_format":2,"zarr_format":3}"#,
            r#"".zattrs":{},".z\u0061ttrs":{}"#,
            r#"".zarray":{"zarr_format":2},".zgroup":{"zarr_format":2}"#,
            r#""g/.zgroup":{"zarr_format":2},"g/.zarray":{"zarr_format":2}"#,
            r#"".zgroup":{"zarr_format":2},"v/zarr.json":{"zarr_format":3}"#,
        ] {
            let text = format!(r#"{{"zarr_consolidated_format":1,"metadata":{{{entries}}}}}"#);
            assert!(ConsolidatedV2::parse(text.as_bytes()).is_err(), "{entries}");
        }
    }

    #[test]
    fn rejects_unsafe_or_non_metadata_keys() {
        for key in [
            "/.zattrs",
            "a//.zattrs",
            "./.zattrs",
            "../.zattrs",
            "a\\b/.zattrs",
            "a/.zgroup/.zattrs",
            "a/zarr.json/.zattrs",
            "a/\0/.zattrs",
            "a/?/.zattrs",
            "a#/.zattrs",
            "%2E%2e/.zattrs",
            "a%2fb/.zattrs",
            "a/0.1",
            ".zmetadata",
        ] {
            let doc = json!({"zarr_consolidated_format":1,"metadata":{(key):{}}});
            assert!(
                ConsolidatedV2::parse(&serde_json::to_vec(&doc).unwrap()).is_err(),
                "{key}"
            );
        }
    }
}
