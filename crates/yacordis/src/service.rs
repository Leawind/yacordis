//! Strongly-typed service descriptors for native Rust components.
//!
//! A [`ServiceSpec`] binds a service name to its concrete Rust type at compile
//! time so lookups and provisions cannot mismatch names and types. Services
//! that also support layered per-context overrides (upstream `Service<T>`
//! intercept metadata) implement [`InterceptableService`].

/// Compile-time descriptor pairing a service name with its concrete value type.
pub trait ServiceSpec: 'static {
    /// Service name in the runtime store.
    const NAME: &'static str;
    /// Concrete service value type stored behind `Arc<Self::Value>`.
    type Value: Send + Sync + 'static;
}

/// A [`ServiceSpec`] that supports layered, fiber-scoped intercept metadata.
///
/// Layers are merged from farthest ancestor (lowest precedence) to nearest
/// fiber (highest precedence).
pub trait InterceptableService: ServiceSpec {
    /// Intercept metadata type.
    type Intercept: Clone + Send + Sync + 'static;

    /// Merge intercept layers ordered from lowest to highest precedence.
    fn merge_intercept(layers: &[&Self::Intercept]) -> Self::Intercept;
}
