//! The component contract, mirroring the native `yacordis::Component` API.

use serde_json::Value;

use crate::context::Context;

/// Declared service dependencies (reactive coeffects).
///
/// The component body does not run until every `required` name is provided
/// by an active fiber; `optional` names never block activation.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Inject {
    required: Vec<String>,
    optional: Vec<String>,
}

impl Inject {
    /// No dependencies.
    #[must_use]
    pub fn none() -> Self {
        Self::default()
    }

    /// All of `names` are required (they gate activation).
    #[must_use]
    pub fn required(names: &[&str]) -> Self {
        Self {
            required: names.iter().map(ToString::to_string).collect(),
            optional: Vec::new(),
        }
    }

    /// All of `names` are optional (they never gate activation).
    #[must_use]
    pub fn optional(names: &[&str]) -> Self {
        Self {
            required: Vec::new(),
            optional: names.iter().map(ToString::to_string).collect(),
        }
    }

    /// Mixed declaration: `Inject::new().req("database").opt("assets")`.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Add a required dependency.
    #[must_use]
    pub fn req(mut self, name: impl Into<String>) -> Self {
        self.required.push(name.into());
        self
    }

    /// Add an optional dependency.
    #[must_use]
    pub fn opt(mut self, name: impl Into<String>) -> Self {
        self.optional.push(name.into());
        self
    }

    /// Whether nothing is declared.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.required.is_empty() && self.optional.is_empty()
    }

    pub(crate) fn required_names(&self) -> impl Iterator<Item = &str> {
        self.required.iter().map(String::as_str)
    }

    pub(crate) fn optional_names(&self) -> impl Iterator<Item = &str> {
        self.optional.iter().map(String::as_str)
    }
}

/// Errors thrown out of component code. Deliberately does **not**
/// implement `std::error::Error` so the blanket `From<E: Error>` keeps
/// `?` working in component bodies.
#[derive(Debug)]
pub struct ComponentError(pub Box<dyn std::error::Error + Send + Sync>);

impl ComponentError {
    /// Wrap any error.
    pub fn new(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Self(error.into())
    }
}

impl std::fmt::Display for ComponentError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl<E: std::error::Error + Send + Sync + 'static> From<E> for ComponentError {
    fn from(error: E) -> Self {
        Self(Box::new(error))
    }
}

/// The result type of a component body.
pub type ComponentResult = Result<(), ComponentError>;

/// The component contract. The same shape as the native `yacordis::Component`;
/// the loader adapts instances into the host's erased form.
pub trait Component: Send + Sync + 'static {
    /// Human-readable name used in logs and error messages.
    fn name(&self) -> Option<&str> {
        None
    }

    /// Declared service dependencies. Required dependencies gate
    /// activation: the body stays unexecuted until all of them are
    /// provided by active fibers.
    fn inject(&self) -> Inject {
        Inject::none()
    }

    /// Service names reserved together by the host before the body runs.
    /// Conflicts leave this fiber pending. Names remain reserved across
    /// restarts and failures, but each execution must publish its own values.
    /// Publish values with [`Context::set`]. A component cannot inject a
    /// name that it declares here or set a name it did not declare.
    fn provides(&self) -> Vec<String> {
        Vec::new()
    }

    /// The component body. Registrations made on the context during the
    /// call are tracked automatically and reverted on dispose.
    fn apply(&self, ctx: &Context, config: &Value) -> ComponentResult;
}

impl<F> Component for F
where
    F: Fn(&Context, &Value) -> ComponentResult + Send + Sync + 'static,
{
    fn apply(&self, ctx: &Context, config: &Value) -> ComponentResult {
        self(ctx, config)
    }
}

/// Asynchronous component contract for `cdylib` components.
///
/// Export with [`crate::register_async_component!`]: the body runs standard
/// Rust `async/await` polled by the host's `WorkExecutor`, with zero runtime
/// dependencies linked into the component binary.
pub trait AsyncComponent: Send + Sync + 'static {
    /// Human-readable name used in logs and error messages.
    fn name(&self) -> Option<&str> {
        None
    }

    /// Declared service dependencies.
    fn inject(&self) -> Inject {
        Inject::none()
    }

    /// Names reserved for this fiber as in [`Component::provides`].
    fn provides(&self) -> Vec<String> {
        Vec::new()
    }

    /// Asynchronous component body.
    fn apply(
        &self,
        ctx: Context,
        config: Value,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ComponentResult> + Send>>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inject_builders_and_component_error_behave_as_documented() {
        assert!(Inject::none().is_empty());
        let mixed = Inject::new().req("db").opt("cache");
        assert!(!mixed.is_empty());
        assert_eq!(mixed.required_names().collect::<Vec<_>>(), vec!["db"]);
        assert_eq!(mixed.optional_names().collect::<Vec<_>>(), vec!["cache"]);
        assert_eq!(
            Inject::required(&["a", "b"])
                .required_names()
                .collect::<Vec<_>>(),
            vec!["a", "b"]
        );
        assert_eq!(
            Inject::optional(&["c"])
                .optional_names()
                .collect::<Vec<_>>(),
            vec!["c"]
        );

        let err = ComponentError::new("boom");
        assert_eq!(err.to_string(), "boom");
        let io_err = ComponentError::from(std::io::Error::other("io fail"));
        assert!(io_err.to_string().contains("io fail"));
    }
}
