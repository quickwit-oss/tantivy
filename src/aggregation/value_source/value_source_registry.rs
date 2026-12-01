//! Registration of named, computed value sources.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use columnar::ColumnType;

use super::ValueSource;
use crate::SegmentReader;

/// Creates a value source for each segment.
pub trait ValueSourceProvider: Send + Sync + 'static {
    /// Binds this definition to a single segment.
    ///
    /// `allowed_column_types` is the set of column types the aggregation can consume, if it is
    /// restricted. Providers can use it to steer type resolution.
    ///
    /// - A definition that can never produce one of these types (independently of the segment)
    ///   should return an error.
    /// - If the ValueSource cannot produce a ValueSource within the allowed type, None is returned.
    fn for_segment(
        &self,
        reader: &SegmentReader,
        allowed_column_types: Option<&[ColumnType]>,
    ) -> crate::Result<Option<Box<dyn ValueSource>>>;

    /// Fast fields read by this value source, if any.
    fn fast_field_names(&self) -> &[String] {
        &[]
    }
}

/// Named computed sources available to an aggregation request.
#[derive(Clone, Default)]
pub struct ValueSourceRegistry {
    providers: HashMap<String, Arc<dyn ValueSourceProvider>>,
}

impl ValueSourceRegistry {
    /// Registers `provider` under `name`, which aggregation requests then use as a field name.
    ///
    /// Inserting the same name several times results in an override.
    pub fn register(&mut self, name: &str, provider: Arc<dyn ValueSourceProvider>) {
        let name = name.to_string();
        self.providers.insert(name, provider);
    }

    /// Returns `true` if no value sources are registered.
    pub fn is_empty(&self) -> bool {
        self.providers.is_empty()
    }

    /// Returns `true` if a value source is registered under `name`.
    pub fn contains(&self, name: &str) -> bool {
        self.providers.contains_key(name)
    }

    /// Replaces registered value source names in `field_names` with the fast fields their
    /// providers read.
    pub fn resolve_fast_field_names(&self, field_names: HashSet<String>) -> HashSet<String> {
        if self.providers.is_empty() {
            return field_names;
        }
        let mut fast_field_names: HashSet<String> = HashSet::with_capacity(field_names.len());
        for field_name in field_names {
            let Some(provider) = self.providers.get(&field_name) else {
                fast_field_names.insert(field_name);
                continue;
            };
            fast_field_names.extend(provider.fast_field_names().iter().cloned());
        }
        fast_field_names
    }

    #[inline]
    pub(crate) fn get(&self, name: &str) -> Option<&Arc<dyn ValueSourceProvider>> {
        self.providers.get(name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::aggregation::value_source::tests::ConstantProvider;
    use crate::schema::Schema;

    #[test]
    fn test_register_then_get() {
        let mut registry = ValueSourceRegistry::default();
        assert!(registry.is_empty());
        registry.register("computed", Arc::new(ConstantProvider(1)));
        assert!(!registry.is_empty());
        assert!(registry.contains("computed"));
        assert!(!registry.contains("absent"));
        assert!(registry.get("computed").is_some());
        assert!(registry.get("absent").is_none());
    }

    #[test]
    fn test_resolve_fast_field_names() {
        struct FieldsProvider(Vec<String>);

        impl ValueSourceProvider for FieldsProvider {
            fn for_segment(
                &self,
                _reader: &SegmentReader,
                _allowed_column_types: Option<&[ColumnType]>,
            ) -> crate::Result<Option<Box<dyn ValueSource>>> {
                Ok(None)
            }

            fn fast_field_names(&self) -> &[String] {
                &self.0
            }
        }

        let mut registry = ValueSourceRegistry::default();
        registry.register(
            "ratio",
            Arc::new(FieldsProvider(vec![
                "latency".to_string(),
                "duration".to_string(),
            ])),
        );
        registry.register("const_num", Arc::new(ConstantProvider(1)));

        let field_names: HashSet<String> = [
            "ratio".to_string(),
            "const_num".to_string(),
            "service".to_string(),
        ]
        .into();
        let resolved = registry.resolve_fast_field_names(field_names);
        let expected: HashSet<String> = [
            "latency".to_string(),
            "duration".to_string(),
            "service".to_string(),
        ]
        .into();
        assert_eq!(resolved, expected);
    }

    #[cfg(feature = "jitexpr")]
    #[test]
    fn test_resolve_fast_field_names_jitexpr() {
        use crate::aggregation::JitExprValueSourceProvider;

        let mut registry = ValueSourceRegistry::default();
        let ratio_expr = jitexpr::ast::deserialize("(DIVIDE latency duration)").unwrap();
        let const_expr = jitexpr::ast::deserialize("(ADD 1i64 2i64)").unwrap();
        registry.register(
            "ratio",
            Arc::new(JitExprValueSourceProvider::new(ratio_expr).unwrap()),
        );
        registry.register(
            "const_num",
            Arc::new(JitExprValueSourceProvider::new(const_expr).unwrap()),
        );

        let field_names: HashSet<String> = [
            "ratio".to_string(),
            "const_num".to_string(),
            "service".to_string(),
        ]
        .into();
        let resolved = registry.resolve_fast_field_names(field_names);
        let expected: HashSet<String> = [
            "latency".to_string(),
            "duration".to_string(),
            "service".to_string(),
        ]
        .into();
        assert_eq!(resolved, expected);
    }

    #[test]
    fn test_register_overrides() {
        let mut registry = ValueSourceRegistry::default();
        registry.register("computed", Arc::new(ConstantProvider(1)));
        registry.register("computed", Arc::new(ConstantProvider(2)));
        let index = crate::Index::create_in_ram(Schema::builder().build());
        let mut writer = index.writer_for_tests().unwrap();
        writer.add_document(crate::doc!()).unwrap();
        writer.commit().unwrap();
        let searcher = index.reader().unwrap().searcher();
        let value_source_provider = registry.get("computed").unwrap();
        let mut value_source = value_source_provider
            .for_segment(searcher.segment_reader(0u32), None)
            .unwrap()
            .unwrap();
        let mut values = Vec::new();
        let mut doc_ids = Vec::new();
        let mut row_ids = Vec::new();
        let docs = &[1u32];
        value_source.load_block(docs, &mut values, &mut doc_ids, &mut row_ids);
        assert!(doc_ids.is_empty());
        assert_eq!(&values, &[2u64]);
    }
}
