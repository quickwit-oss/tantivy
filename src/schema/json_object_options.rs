use std::ops::BitOr;

use columnar::StrColumnCodec;
use serde::{Deserialize, Serialize};

use super::text_options::{merge_fast_field_options, FastFieldTextOptions};
use crate::schema::flags::{FastFlag, SchemaFlagList, StoredFlag};
use crate::schema::{TextFieldIndexing, TextOptions};
use crate::TantivyError;

/// The `JsonObjectOptions` make it possible to
/// configure how a json object field should be indexed and stored.
///
/// Invariant: the fast field codec, if any, is never `StrColumnCodec::Plain`.
/// It is checked on deserialization (error) and in `From<TextOptions>` (panic).
/// The other constructors and setters only produce the dictionary codec.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "UnvalidatedJsonObjectOptions")]
pub struct JsonObjectOptions {
    stored: bool,
    // If set to some, int, date, f64 and text will be indexed.
    // Text will use the TextFieldIndexing setting for indexing.
    indexing: Option<TextFieldIndexing>,
    // Store all field as fast fields with an optional tokenizer for text.
    #[serde(default)]
    #[serde(with = "super::text_options::fast_field_text_options_serde")]
    fast: Option<FastFieldTextOptions>,
    /// tantivy will generate paths to the different nodes of the json object
    /// both in:
    /// - the inverted index (for the terms)
    /// - fast fields (for the column names).
    ///
    /// These json path are encoded by concatenating the list of object keys that
    /// are visited from the root to the leaf.
    ///
    /// By default, if an object key contains a `.`, we keep it as a `.` it as is.
    /// On the search side, users will then have to escape this `.` in the query parser
    /// or when referring to a column name.
    ///
    /// For instance:
    /// `{"root": {"child.with.dot": "hello"}}`
    ///
    /// Can be searched using the following query
    /// `root.child\.with\.dot:hello`
    ///
    /// If `expand_dots_enabled` is set to true, we will treat this `.` in object keys
    /// as json separators. In other words, if set to true, our object will be
    /// processed as if it was
    /// `{"root": {"child": {"with": {"dot": "hello"}}}}`
    /// and it can be search using the following query:
    /// `root.child.with.dot:hello`
    #[serde(default)]
    expand_dots_enabled: bool,
}

/// Wire format of `JsonObjectOptions`, before validation.
///
/// It must have the same fields and serde attributes as `JsonObjectOptions`.
#[derive(Deserialize)]
struct UnvalidatedJsonObjectOptions {
    stored: bool,
    indexing: Option<TextFieldIndexing>,
    #[serde(default)]
    #[serde(with = "super::text_options::fast_field_text_options_serde")]
    fast: Option<FastFieldTextOptions>,
    #[serde(default)]
    expand_dots_enabled: bool,
}

/// Returns an error if the fast field options are not supported for JSON fields.
fn validate_json_fast_field_options(
    fast_field_options: Option<&FastFieldTextOptions>,
) -> crate::Result<()> {
    let Some(fast_field_options) = fast_field_options else {
        return Ok(());
    };
    if fast_field_options.codec == StrColumnCodec::Plain {
        return Err(TantivyError::InvalidArgument(
            "the plain fast field codec is not supported for JSON fields".to_string(),
        ));
    }
    Ok(())
}

impl TryFrom<UnvalidatedJsonObjectOptions> for JsonObjectOptions {
    type Error = TantivyError;

    fn try_from(unvalidated: UnvalidatedJsonObjectOptions) -> crate::Result<Self> {
        validate_json_fast_field_options(unvalidated.fast.as_ref())?;
        Ok(JsonObjectOptions {
            stored: unvalidated.stored,
            indexing: unvalidated.indexing,
            fast: unvalidated.fast,
            expand_dots_enabled: unvalidated.expand_dots_enabled,
        })
    }
}

impl JsonObjectOptions {
    /// Returns `true` if the json object should be stored.
    #[inline]
    pub fn is_stored(&self) -> bool {
        self.stored
    }

    /// Returns `true` iff the json object should be indexed.
    #[inline]
    pub fn is_indexed(&self) -> bool {
        self.indexing.is_some()
    }

    /// Returns true if and only if the json object fields are
    /// to be treated as fast fields.
    #[inline]
    pub fn is_fast(&self) -> bool {
        self.fast.is_some()
    }

    /// Returns the tokenizer used for the fast field, if the json object
    /// is a fast field and a tokenizer was configured for it.
    ///
    /// Returns `None` for a fast field set with the `FAST` flag: its text values are recorded as
    /// is.
    #[inline]
    pub fn get_fast_field_tokenizer_name(&self) -> Option<&str> {
        self.fast
            .as_ref()
            .and_then(|fast_field_options| fast_field_options.tokenizer.as_deref())
    }

    /// Returns `true` iff dots in json keys should be expanded.
    ///
    /// When expand_dots is enabled, json object like
    /// `{"k8s.node.id": 5}` is processed as if it was
    /// `{"k8s": {"node": {"id": 5}}}`.
    /// This option has the merit of allowing users to
    /// write queries  like `k8s.node.id:5`.
    /// On the other, enabling that feature can lead to
    /// ambiguity.
    ///
    /// If disabled, the "." needs to be escaped:
    /// `k8s\.node\.id:5`.
    #[inline]
    pub fn is_expand_dots_enabled(&self) -> bool {
        self.expand_dots_enabled
    }

    /// Sets `expands_dots` to true.
    /// See `is_expand_dots_enabled` for more information.
    pub fn set_expand_dots_enabled(mut self) -> Self {
        self.expand_dots_enabled = true;
        self
    }

    /// Returns the text indexing options.
    ///
    /// If set to `Some` then both int and str values will be indexed.
    /// The inner `TextFieldIndexing` will however, only apply to the str values
    /// in the json object.
    #[inline]
    pub fn get_text_indexing_options(&self) -> Option<&TextFieldIndexing> {
        self.indexing.as_ref()
    }

    /// Sets the field as stored
    #[must_use]
    pub fn set_stored(mut self) -> Self {
        self.stored = true;
        self
    }

    /// Set the field as a fast field.
    ///
    /// Fast fields are designed for random access.
    /// Access time are similar to a random lookup in an array.
    /// Text fast fields will have the term ids stored in the fast field.
    ///
    /// The effective cardinality depends on the tokenizer. The tokenizer can be used to apply
    /// normalization like lower case.
    /// The passed tokenizer_name must be available on the fast field tokenizer manager.
    /// `Index::fast_field_tokenizer`.
    ///
    /// The tokenizer is always looked up, including the raw tokenizer: the analyzer registered
    /// under the raw name may have extra filters. To record text values as is, without any
    /// lookup, use [`JsonObjectOptions::set_fast_no_tokenizer`] or the `FAST` flag instead.
    ///
    /// The original text can be retrieved via
    /// [`TermDictionary::ord_to_term()`](crate::termdict::TermDictionary::ord_to_term)
    /// from the dictionary.
    #[must_use]
    pub fn set_fast(mut self, tokenizer_name: impl ToString) -> Self {
        let fast_options = self.fast.get_or_insert_with(FastFieldTextOptions::default);
        fast_options.tokenizer = Some(tokenizer_name.to_string());
        self
    }

    /// Set the field as a fast field, without any tokenizer.
    ///
    /// Text values are recorded as is. This is the same as the `FAST` flag.
    #[must_use]
    pub fn set_fast_no_tokenizer(mut self) -> Self {
        let fast_options = self.fast.get_or_insert_with(FastFieldTextOptions::default);
        fast_options.tokenizer = None;
        self
    }

    /// Sets the field as indexed, with the specific indexing options.
    #[must_use]
    pub fn set_indexing_options(mut self, indexing: TextFieldIndexing) -> Self {
        self.indexing = Some(indexing);
        self
    }
}

impl From<StoredFlag> for JsonObjectOptions {
    fn from(_stored_flag: StoredFlag) -> Self {
        JsonObjectOptions {
            stored: true,
            indexing: None,
            fast: None,
            expand_dots_enabled: false,
        }
    }
}

impl From<FastFlag> for JsonObjectOptions {
    fn from(_fast_flag: FastFlag) -> Self {
        JsonObjectOptions {
            stored: false,
            indexing: None,
            fast: Some(FastFieldTextOptions::default()),
            expand_dots_enabled: false,
        }
    }
}

impl From<()> for JsonObjectOptions {
    fn from(_: ()) -> Self {
        Self::default()
    }
}

impl<T: Into<JsonObjectOptions>> BitOr<T> for JsonObjectOptions {
    type Output = JsonObjectOptions;

    fn bitor(self, other: T) -> Self {
        let other: JsonObjectOptions = other.into();
        JsonObjectOptions {
            indexing: self.indexing.or(other.indexing),
            stored: self.stored | other.stored,
            fast: merge_fast_field_options(self.fast, other.fast),
            expand_dots_enabled: self.expand_dots_enabled | other.expand_dots_enabled,
        }
    }
}

impl<Head, Tail> From<SchemaFlagList<Head, Tail>> for JsonObjectOptions
where
    Head: Clone,
    Tail: Clone,
    Self: BitOr<Output = Self> + From<Head> + From<Tail>,
{
    fn from(head_tail: SchemaFlagList<Head, Tail>) -> Self {
        Self::from(head_tail.head) | Self::from(head_tail.tail)
    }
}

/// # Panics
///
/// Panics if the text options use the plain fast field codec, as it is not supported for JSON
/// fields.
impl From<TextOptions> for JsonObjectOptions {
    fn from(text_options: TextOptions) -> Self {
        if let Err(error) = validate_json_fast_field_options(text_options.fast.as_ref()) {
            panic!("{error}");
        }
        JsonObjectOptions {
            stored: text_options.is_stored(),
            indexing: text_options.get_indexing_options().cloned(),
            fast: text_options.fast,
            expand_dots_enabled: false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::{FAST, STORED, TEXT};

    #[test]
    fn test_json_options() {
        {
            let json_options: JsonObjectOptions = (STORED | TEXT).into();
            assert!(json_options.is_stored());
            assert!(json_options.is_indexed());
            assert!(!json_options.is_fast());
        }
        {
            let json_options: JsonObjectOptions = TEXT.into();
            assert!(!json_options.is_stored());
            assert!(json_options.is_indexed());
            assert!(!json_options.is_fast());
        }
        {
            let json_options: JsonObjectOptions = STORED.into();
            assert!(json_options.is_stored());
            assert!(!json_options.is_indexed());
            assert!(!json_options.is_fast());
        }
        {
            let json_options: JsonObjectOptions = FAST.into();
            assert!(!json_options.is_stored());
            assert!(!json_options.is_indexed());
            assert!(json_options.is_fast());
        }
        {
            let json_options: JsonObjectOptions = (FAST | STORED).into();
            assert!(json_options.is_stored());
            assert!(!json_options.is_indexed());
            assert!(json_options.is_fast());
        }
    }

    #[test]
    fn test_fast_serde() {
        let disabled: JsonObjectOptions =
            serde_json::from_str(r#"{ "stored": false, "indexing": null, "fast": false }"#)
                .unwrap();
        assert!(!disabled.is_fast());

        let enabled: JsonObjectOptions =
            serde_json::from_str(r#"{ "stored": false, "indexing": null, "fast": true }"#).unwrap();
        assert!(enabled.is_fast());
        assert_eq!(enabled.fast.as_ref().unwrap().tokenizer, None);
        assert_eq!(
            serde_json::to_value(enabled).unwrap()["fast"],
            serde_json::json!(true)
        );
    }

    #[test]
    fn test_set_fast_no_tokenizer() {
        let options = JsonObjectOptions::default().set_fast_no_tokenizer();
        assert!(options.is_fast());
        assert_eq!(options.get_fast_field_tokenizer_name(), None);
        let fast_flag_options: JsonObjectOptions = FAST.into();
        assert_eq!(options.fast, fast_flag_options.fast);
        assert_eq!(
            serde_json::to_value(options).unwrap()["fast"],
            serde_json::json!(true)
        );
    }

    #[test]
    fn test_plain_codec_rejected_on_deserialization() {
        let result: Result<JsonObjectOptions, _> = serde_json::from_value(serde_json::json!({
            "stored": false,
            "indexing": null,
            "fast": { "codec": "plain" }
        }));
        let error = result.expect_err("the plain codec should be rejected for JSON fields");
        assert!(
            error.to_string().contains("not supported for JSON fields"),
            "unexpected error: {error}"
        );
    }

    #[test]
    #[should_panic(expected = "not supported for JSON fields")]
    fn test_plain_codec_text_options_panics() {
        let plain_text_options = TextOptions::default().set_fast_codec(StrColumnCodec::Plain);
        let _json_options: JsonObjectOptions = plain_text_options.into();
    }
}
