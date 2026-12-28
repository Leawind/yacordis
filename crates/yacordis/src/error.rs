//! Core error types.

use std::fmt;

/// The error type produced by cordis core operations.
#[derive(Debug)]
#[allow(missing_docs)]
pub enum CordisError {
    /// The operation requires a running (active or currently loading) fiber,
    /// but the current context's fiber is pending, failed, disposed or being
    /// unloaded.
    InactiveContext {
        /// What the caller was trying to do, for the error message.
        action: &'static str,
        /// The affected fiber's name, when known.
        fiber: Option<String>,
    },
    /// A service with this name has already been provided by another fiber.
    ServiceConflict { name: String, owner: String },
    /// Setting a service value requires a prior `provide` on the same fiber.
    NotProvided { name: String },
    /// Setting a service value is only allowed from the fiber that provided it.
    ForeignService { name: String, owner: String },
    /// The value passed to `component()` is not a usable component.
    InvalidComponent(&'static str),
    /// A component's `apply` failed; the error is stored on the fiber until
    /// `update()` clears it.
    ComponentError(ComponentError),
}

impl fmt::Display for CordisError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CordisError::InactiveContext { action, fiber } => {
                write!(f, "cannot {action} on inactive context")?;
                if let Some(name) = fiber {
                    write!(f, " (fiber `{name}` is not running)")?;
                }
                Ok(())
            }
            CordisError::ServiceConflict { name, owner } => {
                write!(f, "service `{name}` has been registered at <{owner}>")
            }
            CordisError::NotProvided { name } => {
                write!(f, "cannot set property `{name}` without provide")
            }
            CordisError::ForeignService { name, owner } => {
                write!(
                    f,
                    "cannot set property `{name}` provided by <{owner}> from another fiber"
                )
            }
            CordisError::InvalidComponent(why) => write!(f, "invalid component: {why}"),
            CordisError::ComponentError(e) => write!(f, "component error: {}", e.0),
        }
    }
}

impl std::error::Error for CordisError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            CordisError::ComponentError(e) => Some(&*e.0),
            _ => None,
        }
    }
}

/// One frame in a component's installation stack, captured via
/// `#[track_caller]` when each fiber was installed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ComponentFrame {
    /// Fiber id.
    pub fiber_id: u64,
    /// Component name.
    pub name: String,
    /// Source location where this fiber was installed (`file:line:col` or
    /// external FFI/IPC location metadata).
    pub location: String,
}

impl fmt::Display for ComponentFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "<{}#{}> ({})", self.name, self.fiber_id, self.location)
    }
}

/// Errors thrown out of component code (`apply`, effect setup, …).
///
/// Cordis never lets a component panic take down the host: panics crossing
/// public boundaries are caught and converted into this type, which puts
/// the fiber into [`FiberState::Failed`](crate::FiberState::Failed).
#[derive(Debug)]
pub struct ComponentError(pub Box<dyn std::error::Error + Send + Sync>);

impl ComponentError {
    /// Wrap any error into a [`ComponentError`].
    pub fn new(e: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Self(e.into())
    }

    /// Underlying boxed error source.
    #[must_use]
    pub fn source(&self) -> &(dyn std::error::Error + Send + Sync + 'static) {
        &*self.0
    }

    /// Unwrap into the underlying boxed error.
    #[must_use]
    pub fn into_boxed_error(self) -> Box<dyn std::error::Error + Send + Sync> {
        self.0
    }

    /// Attach a formatted component installation stack to this error message.
    #[must_use]
    pub fn with_stack(self, stack: &[ComponentFrame]) -> Self {
        if stack.is_empty() {
            return self;
        }
        let formatted = format_component_stack(stack);
        Self(format!("{} (at {formatted})", self.0).into())
    }
}

/// Format a component installation stack from innermost fiber to outermost.
#[must_use]
pub(crate) fn format_component_stack(stack: &[ComponentFrame]) -> String {
    stack
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(" <- ")
}

impl fmt::Display for ComponentError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// Note: deliberately does **not** implement `std::error::Error`, so that
/// the blanket `From<E: Error>` keeps `?` working inside component bodies
/// alongside the reflexive `From<T> for T`.
impl<E: std::error::Error + Send + Sync + 'static> From<E> for ComponentError {
    fn from(e: E) -> Self {
        ComponentError(Box::new(e))
    }
}

impl From<ComponentError> for Box<dyn std::error::Error + Send + Sync> {
    fn from(err: ComponentError) -> Self {
        err.0
    }
}

impl From<ComponentError> for Box<dyn std::error::Error> {
    fn from(err: ComponentError) -> Self {
        err.0
    }
}

impl From<ComponentError> for CordisError {
    fn from(err: ComponentError) -> Self {
        CordisError::ComponentError(err)
    }
}

/// The result type of a component body.
pub type ComponentResult = Result<(), ComponentError>;
