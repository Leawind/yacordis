//! Attribute macros for declaring cordis components from plain functions.
//!
//! ```
//! # use yacordis_macros::component;
//! # use yacordis::Schema;
//! #[component(
//!     name = "database",
//!     inject(required = ["config"], optional = ["logger"]),
//!     provides = ["db"],
//!     schema = Schema::object().req("uri", Schema::string()).build()
//! )]
//! fn database(ctx: &yacordis::Context, config: &serde_json::Value) -> yacordis::ComponentResult {
//!     ctx.provide("db", std::sync::Arc::new(config.clone()))?;
//!     Ok(())
//! }
//! // `Database` is a struct implementing `yacordis::Component`.
//! # let _ = Database;
//! ```
//!
//! The generated adapter delegates `apply` to the annotated function;
//! `inject`/`provides` come from the attribute, so dependency-cycle
//! diagnostics (and reactive gating) see the declarations up front,
//! before the body runs. `schema` is an arbitrary expression evaluating to
//! `yacordis::Schema`. Install and update then validate and resolve
//! the config before the body runs (see `yacordis::schema`). The
//! component struct inherits the function's visibility and its
//! `Component::name` defaults to the function name.

use proc_macro::TokenStream;
use quote::{format_ident, quote};
use syn::punctuated::Punctuated;
use syn::spanned::Spanned;
use syn::{ItemFn, LitStr, Token, parse_macro_input};

/// Attribute arguments: `name = "…"`, `required = […]`, `optional = […]`,
/// `provides = […]`, `schema = <expr>`.
struct ComponentArgs {
    name: Option<LitStr>,
    required: Option<Vec<LitStr>>,
    optional: Option<Vec<LitStr>>,
    provides: Option<Vec<LitStr>>,
    schema: Option<syn::Expr>,
}

fn set_unique<T>(
    slot: &mut Option<T>,
    value: T,
    span: proc_macro2::Span,
    key: &str,
) -> syn::Result<()> {
    if slot.is_some() {
        return Err(syn::Error::new(
            span,
            format!("duplicate #[component] key `{key}`"),
        ));
    }
    *slot = Some(value);
    Ok(())
}

impl syn::parse::Parse for ComponentArgs {
    fn parse(input: syn::parse::ParseStream) -> syn::Result<Self> {
        let mut args = Self {
            name: None,
            required: None,
            optional: None,
            provides: None,
            schema: None,
        };
        while !input.is_empty() {
            let key: syn::Ident = input.parse()?;
            let key_str = key.to_string();
            match key_str.as_str() {
                "name" => {
                    input.parse::<Token![=]>()?;
                    let value = input.parse()?;
                    set_unique(&mut args.name, value, key.span(), "name")?;
                }
                "required" => {
                    input.parse::<Token![=]>()?;
                    let value = parse_string_list(input)?;
                    set_unique(&mut args.required, value, key.span(), "required")?;
                }
                "optional" => {
                    input.parse::<Token![=]>()?;
                    let value = parse_string_list(input)?;
                    set_unique(&mut args.optional, value, key.span(), "optional")?;
                }
                "provides" => {
                    input.parse::<Token![=]>()?;
                    let value = parse_string_list(input)?;
                    set_unique(&mut args.provides, value, key.span(), "provides")?;
                }
                "schema" => {
                    input.parse::<Token![=]>()?;
                    let value = input.parse()?;
                    set_unique(&mut args.schema, value, key.span(), "schema")?;
                }
                "inject" => {
                    // Grouped form: inject(required = […], optional = […]).
                    let content;
                    syn::parenthesized!(content in input);
                    while !content.is_empty() {
                        let nested: syn::Ident = content.parse()?;
                        content.parse::<Token![=]>()?;
                        match nested.to_string().as_str() {
                            "required" => {
                                let value = parse_string_list(&content)?;
                                set_unique(&mut args.required, value, nested.span(), "required")?;
                            }
                            "optional" => {
                                let value = parse_string_list(&content)?;
                                set_unique(&mut args.optional, value, nested.span(), "optional")?;
                            }
                            other => {
                                return Err(syn::Error::new(
                                    nested.span(),
                                    format!(
                                        "unknown inject key `{other}`; expected required, optional"
                                    ),
                                ));
                            }
                        }
                        if !content.is_empty() {
                            content.parse::<Token![,]>()?;
                        }
                    }
                }
                other => {
                    return Err(syn::Error::new(
                        key.span(),
                        format!(
                            "unknown #[component] key `{other}`; expected name, inject, required, optional, provides, schema"
                        ),
                    ));
                }
            }
            if !input.is_empty() {
                input.parse::<Token![,]>()?;
            }
        }
        Ok(args)
    }
}

fn parse_string_list(input: syn::parse::ParseStream) -> syn::Result<Vec<LitStr>> {
    let content;
    syn::bracketed!(content in input);
    let list = Punctuated::<LitStr, Token![,]>::parse_terminated(&content)?;
    Ok(list.into_iter().collect())
}

fn pascal_case(snake: &str) -> String {
    snake
        .split('_')
        .filter(|part| !part.is_empty())
        .map(|part| {
            let mut chars = part.chars();
            match chars.next() {
                Some(first) => first.to_uppercase().collect::<String>() + chars.as_str(),
                None => String::new(),
            }
        })
        .collect()
}

fn is_json_value_path(ty: &syn::Type) -> bool {
    let syn::Type::Path(type_path) = ty else {
        return false;
    };
    if type_path.qself.is_some() {
        return false;
    }
    let segments: Vec<String> = type_path
        .path
        .segments
        .iter()
        .map(|s| s.ident.to_string())
        .collect();
    matches!(
        segments
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>()
            .as_slice(),
        ["Value"] | ["serde_json", "Value"] | ["yacordis", "serde_json", "Value"]
    )
}

fn typed_config_type(func: &ItemFn) -> Option<syn::Type> {
    let syn::FnArg::Typed(pat_type) = func.sig.inputs.iter().nth(1)? else {
        return None;
    };
    match pat_type.ty.as_ref() {
        syn::Type::Reference(reference) => {
            if reference.mutability.is_some() || is_json_value_path(&reference.elem) {
                return None;
            }
            Some((*reference.elem).clone())
        }
        other => {
            if is_json_value_path(other) {
                return None;
            }
            Some(other.clone())
        }
    }
}

fn unwrap_arc_inner(ty: &syn::Type) -> Option<syn::Type> {
    let syn::Type::Path(type_path) = ty else {
        return None;
    };
    let last = type_path.path.segments.last()?;
    if last.ident != "Arc" {
        return None;
    }
    let syn::PathArguments::AngleBracketed(args) = &last.arguments else {
        return None;
    };
    match args.args.first()? {
        syn::GenericArgument::Type(inner) => Some(inner.clone()),
        _ => None,
    }
}

/// Declare a cordis component from a plain or `async` function. See the crate docs.
#[proc_macro_attribute]
pub fn component(args: TokenStream, item: TokenStream) -> TokenStream {
    let attr_args = parse_macro_input!(args as ComponentArgs);
    let func = parse_macro_input!(item as ItemFn);

    if func.sig.inputs.len() != 2 {
        return syn::Error::new(
            func.sig.inputs.span(),
            "#[component] functions take exactly (ctx, config)",
        )
        .to_compile_error()
        .into();
    }

    let is_async = func.sig.asyncness.is_some();
    let vis = &func.vis;
    let fn_name = &func.sig.ident;
    let struct_name = format_ident!("{}", pascal_case(&fn_name.to_string()));
    let component_name = attr_args
        .name
        .clone()
        .unwrap_or_else(|| LitStr::new(&fn_name.to_string(), fn_name.span()));
    let required: Vec<String> = attr_args
        .required
        .unwrap_or_default()
        .iter()
        .map(|lit| lit.value())
        .collect();
    let optional: Vec<String> = attr_args
        .optional
        .unwrap_or_default()
        .iter()
        .map(|lit| lit.value())
        .collect();
    let provides: Vec<String> = attr_args
        .provides
        .unwrap_or_default()
        .iter()
        .map(|lit| lit.value())
        .collect();

    let schema_impl = attr_args.schema.as_ref().map(|expr| {
        quote! {
            fn schema(&self) -> Option<::yacordis::Schema> {
                Some(#expr)
            }
        }
    });

    let expanded = if is_async {
        if let Some(raw_config_ty) = typed_config_type(&func) {
            if let Some(inner_ty) = unwrap_arc_inner(&raw_config_ty) {
                quote! {
                    #func

                    #[doc = concat!("Async component adapter generated by `#[component]` for `", stringify!(#fn_name), "`.")]
                    #vis struct #struct_name;

                    impl ::yacordis::TypedAsyncComponent for #struct_name {
                        type Config = #inner_ty;

                        fn name(&self) -> Option<&str> {
                            Some(#component_name)
                        }

                        fn identity(&self) -> ::yacordis::ComponentIdentity {
                            ::yacordis::ComponentIdentity::Type(::std::any::TypeId::of::<Self>())
                        }

                        fn inject(&self) -> ::yacordis::Inject {
                            let inject = ::yacordis::Inject::none();
                            #( let inject = inject.req(#required); )*
                            #( let inject = inject.opt(#optional); )*
                            inject
                        }

                        fn provides(&self) -> Vec<String> {
                            vec![ #( #provides.to_string() ),* ]
                        }

                        #schema_impl

                        fn apply(
                            &self,
                            ctx: ::yacordis::Context,
                            config: ::std::sync::Arc<Self::Config>,
                        ) -> ::yacordis::BoxFuture<'static, ::yacordis::ComponentResult> {
                            ::std::boxed::Box::pin(#fn_name(ctx, config))
                        }
                    }

                    impl ::yacordis::Component for #struct_name {
                        fn name(&self) -> Option<&str> {
                            <Self as ::yacordis::TypedAsyncComponent>::name(self)
                        }

                        fn identity(&self) -> ::yacordis::ComponentIdentity {
                            <Self as ::yacordis::TypedAsyncComponent>::identity(self)
                        }

                        fn inject(&self) -> ::yacordis::Inject {
                            <Self as ::yacordis::TypedAsyncComponent>::inject(self)
                        }

                        fn provides(&self) -> Vec<String> {
                            <Self as ::yacordis::TypedAsyncComponent>::provides(self)
                        }

                        fn schema(&self) -> Option<::yacordis::Schema> {
                            <Self as ::yacordis::TypedAsyncComponent>::schema(self)
                        }

                        fn resolve_config(
                            &self,
                            raw: &::yacordis::serde_json::Value,
                        ) -> ::std::result::Result<(
                            ::yacordis::serde_json::Value,
                            ::std::option::Option<::std::sync::Arc<dyn ::std::any::Any + Send + Sync>>,
                        ), ::std::string::String> {
                            ::yacordis::Component::resolve_config(
                                &::yacordis::TypedAsyncAdapter::new(#struct_name),
                                raw,
                            )
                        }

                        fn apply_async(
                            &self,
                            ctx: ::yacordis::Context,
                            config: ::yacordis::serde_json::Value,
                            parsed: ::std::option::Option<::std::sync::Arc<dyn ::std::any::Any + Send + Sync>>,
                        ) -> ::yacordis::MaybeAsync<'static, ::yacordis::ComponentResult> {
                            ::yacordis::Component::apply_async(
                                &::yacordis::TypedAsyncAdapter::new(#struct_name),
                                ctx,
                                config,
                                parsed,
                            )
                        }
                    }
                }
            } else {
                quote! {
                    #func

                    #[doc = concat!("Async component adapter generated by `#[component]` for `", stringify!(#fn_name), "`.")]
                    #vis struct #struct_name;

                    impl ::yacordis::Component for #struct_name {
                        fn name(&self) -> Option<&str> {
                            Some(#component_name)
                        }

                        fn identity(&self) -> ::yacordis::ComponentIdentity {
                            ::yacordis::ComponentIdentity::Type(::std::any::TypeId::of::<Self>())
                        }

                        fn inject(&self) -> ::yacordis::Inject {
                            let inject = ::yacordis::Inject::none();
                            #( let inject = inject.req(#required); )*
                            #( let inject = inject.opt(#optional); )*
                            inject
                        }

                        fn provides(&self) -> Vec<String> {
                            vec![ #( #provides.to_string() ),* ]
                        }

                        #schema_impl

                        fn resolve_config(
                            &self,
                            raw: &::yacordis::serde_json::Value,
                        ) -> ::std::result::Result<(
                            ::yacordis::serde_json::Value,
                            ::std::option::Option<::std::sync::Arc<dyn ::std::any::Any + Send + Sync>>,
                        ), ::std::string::String> {
                            let resolved = match self.schema() {
                                Some(schema) => schema.resolve(raw).map_err(|diagnostics| {
                                    diagnostics
                                        .iter()
                                        .map(|d| d.to_string())
                                        .collect::<Vec<_>>()
                                        .join("; ")
                                })?,
                                None => raw.clone(),
                            };
                            let _parsed: #raw_config_ty = ::yacordis::serde_json::from_value(resolved.clone())
                                .map_err(|err| format!("failed to parse config: {err}"))?;
                            Ok((resolved, None))
                        }

                        fn apply_async(
                            &self,
                            ctx: ::yacordis::Context,
                            config: ::yacordis::serde_json::Value,
                            _parsed: ::std::option::Option<::std::sync::Arc<dyn ::std::any::Any + Send + Sync>>,
                        ) -> ::yacordis::MaybeAsync<'static, ::yacordis::ComponentResult> {
                            match ::yacordis::serde_json::from_value::<#raw_config_ty>(config) {
                                Ok(typed) => ::yacordis::MaybeAsync::Pending(::std::boxed::Box::pin(#fn_name(ctx, typed))),
                                Err(err) => ::yacordis::MaybeAsync::Ready(Err(
                                    ::yacordis::ComponentError::new(format!("invalid config: {err}")),
                                )),
                            }
                        }
                    }
                }
            }
        } else {
            quote! {
                #func

                #[doc = concat!("Async component adapter generated by `#[component]` for `", stringify!(#fn_name), "`.")]
                #vis struct #struct_name;

                impl ::yacordis::Component for #struct_name {
                    fn name(&self) -> Option<&str> {
                        Some(#component_name)
                    }

                    fn identity(&self) -> ::yacordis::ComponentIdentity {
                        ::yacordis::ComponentIdentity::Type(::std::any::TypeId::of::<Self>())
                    }

                    fn inject(&self) -> ::yacordis::Inject {
                        let inject = ::yacordis::Inject::none();
                        #( let inject = inject.req(#required); )*
                        #( let inject = inject.opt(#optional); )*
                        inject
                    }

                    fn provides(&self) -> Vec<String> {
                        vec![ #( #provides.to_string() ),* ]
                    }

                    #schema_impl

                    fn apply_async(
                        &self,
                        ctx: ::yacordis::Context,
                        config: ::yacordis::serde_json::Value,
                        _parsed: ::std::option::Option<::std::sync::Arc<dyn ::std::any::Any + Send + Sync>>,
                    ) -> ::yacordis::MaybeAsync<'static, ::yacordis::ComponentResult> {
                        ::yacordis::MaybeAsync::Pending(::std::boxed::Box::pin(#fn_name(ctx, config)))
                    }
                }
            }
        }
    } else if let Some(config_ty) = typed_config_type(&func) {
        quote! {
            #func

            #[doc = concat!("Component adapter generated by `#[component]` for `", stringify!(#fn_name), "`.")]
            #vis struct #struct_name;

            impl ::yacordis::TypedComponent for #struct_name {
                type Config = #config_ty;

                fn name(&self) -> Option<&str> {
                    Some(#component_name)
                }

                fn inject(&self) -> ::yacordis::Inject {
                    let inject = ::yacordis::Inject::none();
                    #( let inject = inject.req(#required); )*
                    #( let inject = inject.opt(#optional); )*
                    inject
                }

                fn provides(&self) -> Vec<String> {
                    vec![ #( #provides.to_string() ),* ]
                }

                #schema_impl

                fn apply(&self, ctx: &::yacordis::Context, config: &Self::Config) -> ::yacordis::ComponentResult {
                    #fn_name(ctx, config)
                }
            }

            impl ::yacordis::Component for #struct_name {
                fn name(&self) -> Option<&str> {
                    <Self as ::yacordis::TypedComponent>::name(self)
                }

                fn identity(&self) -> ::yacordis::ComponentIdentity {
                    ::yacordis::ComponentIdentity::Type(::std::any::TypeId::of::<Self>())
                }

                fn inject(&self) -> ::yacordis::Inject {
                    <Self as ::yacordis::TypedComponent>::inject(self)
                }

                fn provides(&self) -> Vec<String> {
                    <Self as ::yacordis::TypedComponent>::provides(self)
                }

                fn schema(&self) -> Option<::yacordis::Schema> {
                    <Self as ::yacordis::TypedComponent>::schema(self)
                }

                fn resolve_config(
                    &self,
                    raw: &::yacordis::serde_json::Value,
                ) -> ::std::result::Result<(
                    ::yacordis::serde_json::Value,
                    ::std::option::Option<::std::sync::Arc<dyn ::std::any::Any + Send + Sync>>,
                ), ::std::string::String> {
                    ::yacordis::Component::resolve_config(&::yacordis::TypedAdapter::new(#struct_name), raw)
                }

                fn apply(
                    &self,
                    ctx: &::yacordis::Context,
                    config: &::yacordis::serde_json::Value,
                ) -> ::yacordis::ComponentResult {
                    ::yacordis::Component::apply(&::yacordis::TypedAdapter::new(#struct_name), ctx, config)
                }

                fn apply_resolved(
                    &self,
                    ctx: &::yacordis::Context,
                    config: &::yacordis::serde_json::Value,
                    parsed: ::std::option::Option<&(dyn ::std::any::Any + Send + Sync)>,
                ) -> ::yacordis::ComponentResult {
                    ::yacordis::Component::apply_resolved(
                        &::yacordis::TypedAdapter::new(#struct_name),
                        ctx,
                        config,
                        parsed,
                    )
                }
            }
        }
    } else {
        quote! {
            #func

            #[doc = concat!("Component adapter generated by `#[component]` for `", stringify!(#fn_name), "`.")]
            #vis struct #struct_name;

            impl ::yacordis::Component for #struct_name {
                fn name(&self) -> Option<&str> {
                    Some(#component_name)
                }

                fn identity(&self) -> ::yacordis::ComponentIdentity {
                    ::yacordis::ComponentIdentity::Type(::std::any::TypeId::of::<Self>())
                }

                fn inject(&self) -> ::yacordis::Inject {
                    let inject = ::yacordis::Inject::none();
                    #( let inject = inject.req(#required); )*
                    #( let inject = inject.opt(#optional); )*
                    inject
                }

                fn provides(&self) -> Vec<String> {
                    vec![ #( #provides.to_string() ),* ]
                }

                #schema_impl

                fn apply(&self, ctx: &::yacordis::Context, config: &::yacordis::serde_json::Value) -> ::yacordis::ComponentResult {
                    #fn_name(ctx, config)
                }
            }
        }
    };
    expanded.into()
}

struct ServiceArgs {
    name: LitStr,
}

impl syn::parse::Parse for ServiceArgs {
    fn parse(input: syn::parse::ParseStream) -> syn::Result<Self> {
        let key: syn::Ident = input.parse()?;
        if key != "name" {
            return Err(syn::Error::new(
                key.span(),
                "#[service] expects `name = \"...\"`",
            ));
        }
        input.parse::<Token![=]>()?;
        let name: LitStr = input.parse()?;
        if !input.is_empty() {
            input.parse::<Token![,]>()?;
        }
        Ok(Self { name })
    }
}

/// Declare a `yacordis::ServiceSpec` on a struct with `#[service(name = "...")]`.
#[proc_macro_attribute]
pub fn service(args: TokenStream, item: TokenStream) -> TokenStream {
    let args = parse_macro_input!(args as ServiceArgs);
    let item_struct = parse_macro_input!(item as syn::ItemStruct);
    let ident = &item_struct.ident;
    let (impl_generics, ty_generics, where_clause) = item_struct.generics.split_for_impl();
    let name = args.name;
    let expanded = quote! {
        #item_struct

        impl #impl_generics ::yacordis::ServiceSpec for #ident #ty_generics #where_clause {
            const NAME: &'static str = #name;
            type Value = Self;
        }
    };
    expanded.into()
}

#[cfg(test)]
mod tests {
    use super::ComponentArgs;

    #[test]
    fn rejects_duplicate_or_conflicting_component_keys() {
        for input in [
            r#"inject(required = ["a"]), required = ["b"]"#,
            r#"name = "a", name = "b""#,
            r#"provides = ["a"], provides = ["b"]"#,
            r#"schema = s1, schema = s2"#,
            r#"inject(required = ["a"]), inject(required = ["b"])"#,
            r#"inject(optional = ["a"]), optional = ["b"]"#,
        ] {
            let err = syn::parse_str::<ComponentArgs>(input)
                .err()
                .unwrap_or_else(|| panic!("expected duplicate-key error for `{input}`"));
            assert!(
                err.to_string().contains("duplicate"),
                "unexpected error for `{input}`: {err}"
            );
        }
    }
}
