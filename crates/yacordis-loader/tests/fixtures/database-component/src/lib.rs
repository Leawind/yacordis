//! The other half of the cross-cdylib dependency-cycle test: requires the
//! service `demo-component` declares it provides and declares the service
//! `demo-component` requires.

use yacordis_component_api::prelude::*;

struct DatabaseComponent;

impl Component for DatabaseComponent {
    fn name(&self) -> Option<&str> {
        Some("database-provider")
    }

    fn inject(&self) -> Inject {
        Inject::required(&["greeter"])
    }

    fn provides(&self) -> Vec<String> {
        vec!["database".to_owned()]
    }

    fn apply(&self, ctx: &Context, _config: &Value) -> ComponentResult {
        ctx.provide("database", json!({ "uri": "pg://component/cycle" }))
            .map_err(ComponentError::new)
    }
}

register_component!(DatabaseComponent);
