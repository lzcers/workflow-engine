//! `#[derive(JoinInput)]` implementation generating typed per-field JOIN slots.

use proc_macro2::TokenStream;
use quote::{format_ident, quote, quote_spanned};
use serde_derive_internals::{Ctxt, Derive, ast};
use syn::{
    Attribute, DeriveInput, GenericArgument, Path, PathArguments, Result, Type, parse_quote,
    spanned::Spanned,
};

struct FieldAttr {
    collect: bool,
    optional: bool,
}

fn parse_crate_path(attrs: &[Attribute]) -> Result<Path> {
    let mut crate_path: Option<Path> = None;
    for attr in attrs {
        if !attr.path().is_ident("join") {
            continue;
        }
        attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("crate") {
                if crate_path.is_some() {
                    return Err(meta.error("duplicate `crate` attribute"));
                }
                let value = meta.value()?;
                let path: Path = value.parse()?;
                crate_path = Some(path);
                Ok(())
            } else {
                Err(meta.error("expected `crate = path` on struct"))
            }
        })?;
    }
    Ok(crate_path.unwrap_or_else(|| parse_quote!(::workflow_engine)))
}

fn parse_join_attr(attrs: &[Attribute]) -> Result<FieldAttr> {
    let mut result = FieldAttr {
        collect: false,
        optional: false,
    };
    for attr in attrs {
        if !attr.path().is_ident("join") {
            continue;
        }
        attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("collect") {
                if result.collect {
                    return Err(meta.error("duplicate `collect` attribute"));
                }
                result.collect = true;
                Ok(())
            } else if meta.path.is_ident("optional") {
                if result.optional {
                    return Err(meta.error("duplicate `optional` attribute"));
                }
                result.optional = true;
                Ok(())
            } else {
                Err(meta.error("expected `collect` or `optional`"))
            }
        })?;
    }
    Ok(result)
}

fn unwrap_generic<'a>(ty: &'a Type, wrapper: &str) -> Option<&'a Type> {
    let Type::Path(type_path) = ty else {
        return None;
    };
    if type_path.qself.is_some() {
        return None;
    }
    let segment = type_path.path.segments.last()?;
    if segment.ident != wrapper {
        return None;
    }
    let PathArguments::AngleBracketed(args) = &segment.arguments else {
        return None;
    };
    if args.args.len() != 1 {
        return None;
    }
    match args.args.first()? {
        GenericArgument::Type(inner) => Some(inner),
        _ => None,
    }
}

pub fn expand_join_input(input: DeriveInput) -> Result<TokenStream> {
    let cx = Ctxt::new();
    let container = ast::Container::from_ast(&cx, &input, Derive::Deserialize);
    cx.check()?;
    let container = container.expect("Serde reported no errors parsing the input");
    let ast::Data::Struct(ast::Style::Struct, fields) = container.data else {
        return Err(syn::Error::new_spanned(
            &input,
            "JoinInput can only be derived for structs with named fields",
        ));
    };
    if container.attrs.transparent() {
        return Err(syn::Error::new_spanned(
            &input.ident,
            "a transparent input has no named JOIN slot",
        ));
    }
    if let Some(source) = container
        .attrs
        .type_from()
        .or(container.attrs.type_try_from())
    {
        return Err(syn::Error::new_spanned(
            source,
            "JoinInput requires field-based deserialization and cannot use #[serde(from)] or #[serde(try_from)]",
        ));
    }

    let engine = parse_crate_path(&input.attrs)?;
    let ident = &input.ident;
    let vis = &input.vis;
    let generics = &input.generics;
    let (impl_generics, ty_generics, where_clause) = generics.split_for_impl();
    let slots_ident = format_ident!("__JoinSlots_{}", ident);

    let mut methods = Vec::with_capacity(fields.len());
    let mut specs = Vec::with_capacity(fields.len());
    for serde_field in fields {
        let field = serde_field.original;
        if serde_field.attrs.skip_deserializing() {
            if let Some(attr) = field.attrs.iter().find(|attr| attr.path().is_ident("join")) {
                return Err(syn::Error::new_spanned(
                    attr,
                    "Serde skips this JOIN input field",
                ));
            }
            continue;
        }
        if serde_field.attrs.flatten() {
            return Err(syn::Error::new_spanned(
                field,
                "a flattened field has no single JOIN slot key",
            ));
        }
        let field_ident = field
            .ident
            .as_ref()
            .expect("named struct field must have an ident");
        let field_name = serde_field.attrs.name().deserialize_name();
        let attr = parse_join_attr(&field.attrs)?;

        let field_ty = &field.ty;
        let option_item = unwrap_generic(field_ty, "Option");
        let optional_set = !attr.collect && (attr.optional || option_item.is_some());
        let has_default =
            !serde_field.attrs.default().is_none() || !container.attrs.default().is_none();
        let required = !attr.optional && !optional_set;
        // A defaulted field can be a scalar or an alias for Option. In this case
        // the typed edge target lets rustc resolve the field when wiring the edge.
        let resolve_at_edge = optional_set && option_item.is_none() && has_default;
        let (port_ty, slot_ctor, merge_expr) = if attr.collect {
            let inner = unwrap_generic(field_ty, "Vec").ok_or_else(|| {
                syn::Error::new_spanned(field_ty, "#[join(collect)] field must have type Vec<T>")
            })?;
            (
                quote!(#inner),
                quote!(append),
                quote!(#engine::graph::MergeMode::Append),
            )
        } else {
            let (item, ctor) = if let Some(inner) = option_item {
                (quote!(#inner), quote!(set))
            } else if resolve_at_edge {
                (quote!(#field_ty), quote!(optional))
            } else if optional_set {
                // The missing-field check below proves this alias is Option<T>.
                (
                    quote!(<#field_ty as ::core::iter::IntoIterator>::Item),
                    quote!(set),
                )
            } else {
                (quote!(#field_ty), quote!(set))
            };
            (item, ctor, quote!(#engine::graph::MergeMode::Set))
        };

        // An absent Set slot leaves the JSON key missing. Without a Serde default,
        // only Option (including type aliases) provides the implicit None here.
        let check_missing = if optional_set && !has_default {
            if serde_field.attrs.deserialize_with().is_some() {
                return Err(syn::Error::new_spanned(
                    field,
                    "an optional JOIN field with a custom deserializer needs a Serde default for missing input",
                ));
            }
            Some(
                quote_spanned!(field_ty.span()=> let _: &#field_ty = &::core::option::Option::None;),
            )
        } else {
            None
        };

        methods.push(quote! {
            #[allow(dead_code, non_snake_case)]
            #vis const fn #field_ident(
                &self,
            ) -> #engine::graph::JoinSlot<#ident #ty_generics, #port_ty, #resolve_at_edge> {
                #engine::graph::JoinSlot::#slot_ctor(#field_name)
            }
        });
        specs.push(quote! {{
            #check_missing
            #engine::graph::SlotSpec::new::<#port_ty>(
                #field_name,
                #merge_expr,
                #required,
            )
        }});
    }

    let mut join_where = where_clause.cloned().unwrap_or_else(|| parse_quote!(where));
    for param in generics.type_params() {
        let param_ident = &param.ident;
        join_where
            .predicates
            .push(parse_quote!(#param_ident: ::serde::Serialize + ::serde::de::DeserializeOwned + 'static));
    }

    Ok(quote! {
        #[doc(hidden)]
        #[allow(non_camel_case_types, dead_code)]
        #vis struct #slots_ident #generics(
            ::core::marker::PhantomData<fn() -> #ident #ty_generics>,
        );

        impl #impl_generics ::core::marker::Copy for #slots_ident #ty_generics #where_clause {}
        impl #impl_generics ::core::clone::Clone for #slots_ident #ty_generics #where_clause {
            fn clone(&self) -> Self {
                *self
            }
        }

        impl #impl_generics #slots_ident #ty_generics #where_clause {
            #(#methods)*
        }

        impl #impl_generics #engine::graph::JoinInput for #ident #ty_generics #join_where {
            type Slots = #slots_ident #ty_generics;

            fn slots() -> Self::Slots {
                #slots_ident(::core::marker::PhantomData)
            }

            fn slot_specs() -> ::std::vec::Vec<#engine::graph::SlotSpec> {
                ::std::vec![#(#specs),*]
            }
        }
    })
}
