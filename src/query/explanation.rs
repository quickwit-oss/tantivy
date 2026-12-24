use std::borrow::Cow;
use std::fmt;

use serde::Serialize;

use crate::{DocId, Score, TantivyError};

/// Returns the error reported by `Weight::explain` when a document does not match.
///
/// `TantivyError::InvalidArgument` is kept for backward compatibility, and this exact
/// message format is what composite weights rely on to recognize a non-matching clause.
pub(crate) fn does_not_match(doc: DocId) -> TantivyError {
    TantivyError::InvalidArgument(format!("Document #({doc}) does not match"))
}

/// Returns `true` if `err` is the `document does not match` error produced by
/// [`does_not_match`].
///
/// Composite weights use this to skip non-matching clauses when building an explanation,
/// while still propagating any real error returned by their children.
pub(crate) fn is_does_not_match(err: &TantivyError) -> bool {
    let TantivyError::InvalidArgument(message) = err else {
        return false;
    };
    let Some(rest) = message.strip_prefix("Document #(") else {
        return false;
    };
    let Some(doc) = rest.strip_suffix(") does not match") else {
        return false;
    };
    !doc.is_empty() && doc.bytes().all(|b| b.is_ascii_digit())
}

/// Object describing the score of a given document.
/// It is organized in trees.
///
/// `.to_pretty_json()` can be useful to print out a human readable
/// representation of this tree when debugging a given score.
#[derive(Clone, Serialize)]
pub struct Explanation {
    value: Score,
    description: Cow<'static, str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    details: Option<Vec<Explanation>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    context: Option<Vec<String>>,
}
impl fmt::Debug for Explanation {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "Explanation({})", self.to_pretty_json())
    }
}

impl Explanation {
    /// Creates a new explanation object.
    pub fn new_with_string(description: String, value: Score) -> Explanation {
        Explanation {
            value,
            description: Cow::Owned(description),
            details: None,
            context: None,
        }
    }
    /// Creates a new explanation object.
    pub fn new(description: &'static str, value: Score) -> Explanation {
        Explanation {
            value,
            description: Cow::Borrowed(description),
            details: None,
            context: None,
        }
    }

    /// Returns the value associated with the current node.
    pub fn value(&self) -> Score {
        self.value
    }

    /// Add some detail, explaining some part of the current node formula.
    ///
    /// Details are treated as child of the current node.
    pub fn add_detail(&mut self, child_explanation: Explanation) {
        self.details
            .get_or_insert_with(Vec::new)
            .push(child_explanation);
    }

    /// Adds some extra context to the explanation.
    pub fn add_context(&mut self, context: String) {
        self.context.get_or_insert_with(Vec::new).push(context);
    }

    /// Shortcut for `self.details.push(Explanation::new(name, value));`
    pub fn add_const(&mut self, name: &'static str, value: Score) {
        self.details
            .get_or_insert_with(Vec::new)
            .push(Explanation::new(name, value));
    }

    /// Returns an indented json representation of the explanation tree for debug usage.
    pub fn to_pretty_json(&self) -> String {
        serde_json::to_string_pretty(self).unwrap()
    }
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::sync::Arc;

    use super::is_does_not_match;
    use crate::query::explanation::does_not_match;
    use crate::TantivyError;

    #[test]
    fn test_is_does_not_match() {
        assert!(is_does_not_match(&does_not_match(0)));
        assert!(is_does_not_match(&does_not_match(42)));
        assert!(!is_does_not_match(&TantivyError::InvalidArgument(
            "Document does not exist".to_string()
        )));
        assert!(!is_does_not_match(&TantivyError::InvalidArgument(
            "Document #(abc) does not match".to_string()
        )));
        assert!(!is_does_not_match(&TantivyError::InvalidArgument(
            "Document #() does not match".to_string()
        )));
        assert!(!is_does_not_match(&TantivyError::InvalidArgument(
            "some other invalid argument".to_string()
        )));
        assert!(!is_does_not_match(&TantivyError::IoError(Arc::new(
            io::Error::other("boom")
        ))));
    }
}
