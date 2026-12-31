//! What one crate's sources say about its calls, policies and sweeps.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use syn::{
    Attribute, Fields, FnArg, GenericArgument, Generics, ImplItem, Item, Meta, PathArguments,
    ReturnType, Signature, TraitItem, Type, TypeParamBound, Visibility, punctuated::Punctuated,
};

use super::resolve::Source;
use crate::context::{Context, Crate, ProductionFile};

/// A call that needs a guarded future and does not return one.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Hit {
    pub file: String,
    pub function: String,
    pub line: usize,
    /// Why it needs one, after its name in a finding.
    pub why: &'static str,
}

#[derive(Default)]
pub(super) struct Scanned {
    pub hits: Vec<Hit>,
    /// Each policy a call or a type is guarded with, at one place it is named.
    pub policies: BTreeMap<String, (String, usize)>,
    /// The policies with a `drop_sweep!`.
    pub sweeps: BTreeSet<String>,
    pub unparsed: Vec<(String, syn::Error)>,
}

/// The types of a crate that a return type can name.
#[derive(Default)]
struct Types {
    /// Those that are futures.
    futures: BTreeSet<String>,
    /// Each struct's and enum's field types.
    fields: BTreeMap<String, Vec<Type>>,
}

/// `parsed` is each of `sources` by its path.
pub(super) fn scan(
    ctx: &Context,
    krate: &Crate,
    free_calls: bool,
    sources: &[Source],
    parsed: &HashMap<&str, &Source>,
) -> Scanned {
    let below = |part: &str| {
        if krate.member.is_empty() {
            format!("{part}/")
        } else {
            format!("{}/{part}/", krate.member)
        }
    };
    let src = below("src");
    let files: Vec<&ProductionFile> = ctx
        .files
        .iter()
        .filter(|file| file.path.starts_with(&src))
        .collect();
    let mut scanned = scan_sources(&files, free_calls, parsed);
    if !scanned.policies.is_empty() {
        // Sweeps also count in test files. A file that cannot be read or
        // parsed has none, so its policy is reported.
        let dirs = [src, below("tests")];
        for source in sources {
            if dirs.iter().any(|dir| source.path.starts_with(dir)) {
                collect_sweeps(&source.ast.items, &mut scanned.sweeps);
            }
        }
    }
    scanned
}

fn scan_sources(
    files: &[&ProductionFile],
    free_calls: bool,
    sources: &HashMap<&str, &Source>,
) -> Scanned {
    let mut scanned = Scanned::default();
    // The files whose text is not one already parsed.
    let mut others = Vec::new();
    let mut known = Vec::new();
    for file in files {
        match sources.get(file.path.as_str()) {
            Some(source) if source.text == file.text => {
                known.push((file.path.as_str(), &source.ast));
            }
            _ => match syn::parse_file(&file.text) {
                Ok(syntax) => others.push((file.path.as_str(), syntax)),
                Err(error) => scanned.unparsed.push((file.path.clone(), error)),
            },
        }
    }
    let mut parsed = known;
    parsed.extend(others.iter().map(|(path, syntax)| (*path, syntax)));
    // In path order, as `files` is: the first place a policy is named is kept.
    parsed.sort_by_key(|(path, _)| *path);
    let mut types = Types::default();
    for (_, file) in &parsed {
        collect_types(&file.items, &mut types);
    }
    for (path, file) in &parsed {
        let mut walk = Walk {
            file: path,
            types: &types,
            free_calls,
            scanned: &mut scanned,
        };
        walk.items(&file.items, &mut Vec::new());
        collect_sweeps(&file.items, &mut scanned.sweeps);
    }
    scanned
}

/// Code built only for tests. `any(test, feature = "..")` is not: other
/// crates build it.
fn is_test_only(attrs: &[Attribute]) -> bool {
    attrs.iter().any(|attr| {
        attr.path().is_ident("cfg")
            && attr
                .parse_args::<Meta>()
                .is_ok_and(|predicate| requires_test(&predicate))
    })
}

/// Whether a `cfg` predicate holds in no build but a test.
fn requires_test(predicate: &Meta) -> bool {
    let list = match predicate {
        Meta::Path(path) => return path.is_ident("test"),
        Meta::NameValue(_) => return false,
        Meta::List(list) => list,
    };
    let Ok(inner) = list.parse_args_with(Punctuated::<Meta, syn::Token![,]>::parse_terminated)
    else {
        return false;
    };
    if list.path.is_ident("all") {
        inner.iter().any(requires_test)
    } else {
        list.path.is_ident("any") && !inner.is_empty() && inner.iter().all(requires_test)
    }
}

fn collect_types(items: &[Item], types: &mut Types) {
    for item in items {
        match item {
            Item::Struct(item) if !is_test_only(&item.attrs) => {
                let fields = types.fields.entry(item.ident.to_string()).or_default();
                fields.extend(item.fields.iter().map(|field| field.ty.clone()));
            }
            Item::Enum(item) if !is_test_only(&item.attrs) => {
                let fields = types.fields.entry(item.ident.to_string()).or_default();
                for variant in &item.variants {
                    fields.extend(variant.fields.iter().map(|field| field.ty.clone()));
                }
            }
            Item::Impl(item) if !is_test_only(&item.attrs) => {
                let is_future = item.trait_.as_ref().is_some_and(|(_, path, _)| {
                    path.segments
                        .last()
                        .is_some_and(|last| last.ident == "Future" || last.ident == "IntoFuture")
                });
                if is_future && let Some(name) = type_name(&item.self_ty) {
                    types.futures.insert(name);
                }
            }
            Item::Mod(item) if !is_test_only(&item.attrs) => {
                if let Some((_, items)) = &item.content {
                    collect_types(items, types);
                }
            }
            _ => {}
        }
    }
}

struct Walk<'a> {
    file: &'a str,
    types: &'a Types,
    /// Whether the crate is in `free_calls_in`: `pub` free functions, and
    /// calls that only return `Self`, are judged.
    free_calls: bool,
    scanned: &'a mut Scanned,
}

impl Walk<'_> {
    fn items(&mut self, items: &[Item], modules: &mut Vec<String>) {
        for item in items {
            match item {
                Item::Mod(item) if !is_test_only(&item.attrs) => {
                    if let Some((_, items)) = &item.content {
                        modules.push(item.ident.to_string());
                        self.items(items, modules);
                        modules.pop();
                    }
                }
                Item::Impl(item) if !is_test_only(&item.attrs) => {
                    let name = type_name(&item.self_ty).unwrap_or_else(|| "_".to_owned());
                    for member in &item.items {
                        let ImplItem::Fn(method) = member else {
                            continue;
                        };
                        if is_test_only(&method.attrs) {
                            continue;
                        }
                        let generics = [&item.generics, &method.sig.generics];
                        self.signature_policies(&method.sig, &generics);
                        // A trait's calls are judged where it declares them.
                        if item.trait_.is_none() && matches!(method.vis, Visibility::Public(_)) {
                            self.call(&method.sig, modules, &name);
                        }
                    }
                }
                Item::Trait(item)
                    if !is_test_only(&item.attrs) && matches!(item.vis, Visibility::Public(_)) =>
                {
                    for member in &item.items {
                        let TraitItem::Fn(method) = member else {
                            continue;
                        };
                        if is_test_only(&method.attrs) {
                            continue;
                        }
                        let generics = [&item.generics, &method.sig.generics];
                        self.signature_policies(&method.sig, &generics);
                        self.call(&method.sig, modules, &item.ident.to_string());
                    }
                }
                Item::Fn(item) if !is_test_only(&item.attrs) => {
                    self.signature_policies(&item.sig, &[&item.sig.generics]);
                    if self.free_calls && matches!(item.vis, Visibility::Public(_)) {
                        self.free_call(&item.sig, modules);
                    }
                }
                Item::Struct(item) if !is_test_only(&item.attrs) => {
                    self.field_policies(&item.fields, &item.generics);
                }
                Item::Enum(item) if !is_test_only(&item.attrs) => {
                    for variant in &item.variants {
                        self.field_policies(&variant.fields, &item.generics);
                    }
                }
                Item::Type(item) if !is_test_only(&item.attrs) => {
                    self.policies(&item.ty, &[&item.generics]);
                }
                _ => {}
            }
        }
    }

    fn call(&mut self, sig: &Signature, modules: &[String], owner: &str) {
        let by_value = sig.inputs.first().is_some_and(|input| {
            matches!(input, FnArg::Receiver(receiver)
                if receiver.reference.is_none() && !is_borrow(&receiver.ty))
        });
        let output = match &sig.output {
            ReturnType::Default => None,
            ReturnType::Type(_, ty) => Some(&**ty),
        };
        // Returning `Self` alone does not show that a drop loses anything, and
        // judging it everywhere fails ordinary constructors, which the list
        // cannot take. Outside `free_calls_in`, such a call is not judged here
        // or, unless listed or `Guarded`, at its callers.
        let makes =
            self.free_calls && output.is_some_and(|ty| mentions(ty, "Self") || mentions(ty, owner));
        if !by_value && !makes {
            return;
        }
        let why = if by_value {
            "takes self"
        } else {
            "returns Self"
        };
        if self.is_unguarded(sig, owner) {
            self.hit(sig, modules, Some(owner), why);
        }
    }

    /// A free function has no `self` to own, so its future is enough.
    fn free_call(&mut self, sig: &Signature, modules: &[String]) {
        if self.is_unguarded(sig, "") {
            self.hit(sig, modules, None, "is a free function");
        }
    }

    fn is_unguarded(&self, sig: &Signature, owner: &str) -> bool {
        sig.asyncness.is_some()
            || matches!(&sig.output, ReturnType::Type(_, ty) if self.unguarded_future(ty, owner))
    }

    fn hit(&mut self, sig: &Signature, modules: &[String], owner: Option<&str>, why: &'static str) {
        let mut function: Vec<&str> = modules.iter().map(String::as_str).collect();
        function.extend(owner);
        let name = sig.ident.to_string();
        function.push(&name);
        self.scanned.hits.push(Hit {
            file: self.file.to_owned(),
            function: function.join("::"),
            line: sig.ident.span().start().line,
            why,
        });
    }

    /// Whether `ty` holds a future that nothing guards.
    fn unguarded_future(&self, ty: &Type, owner: &str) -> bool {
        match ty {
            Type::ImplTrait(ty) => ty.bounds.iter().any(is_future_bound),
            Type::TraitObject(ty) => ty.bounds.iter().any(is_future_bound),
            Type::Tuple(ty) => ty.elems.iter().any(|ty| self.unguarded_future(ty, owner)),
            Type::Paren(ty) => self.unguarded_future(&ty.elem, owner),
            Type::Group(ty) => self.unguarded_future(&ty.elem, owner),
            Type::Path(path) => {
                let Some(last) = path.path.segments.last() else {
                    return false;
                };
                let mut name = last.ident.to_string();
                if name == "Self" {
                    name = owner.to_owned();
                }
                match name.as_str() {
                    "Guarded" => false,
                    "BoxFuture" | "LocalBoxFuture" => true,
                    _ => {
                        (self.types.futures.contains(&name)
                            && !self.holds_guard(&name, &mut BTreeSet::new()))
                            || arguments(&last.arguments).any(|ty| self.unguarded_future(ty, owner))
                    }
                }
            }
            _ => false,
        }
    }

    fn holds_guard(&self, name: &str, seen: &mut BTreeSet<String>) -> bool {
        if !seen.insert(name.to_owned()) {
            return false;
        }
        self.types.fields.get(name).is_some_and(|fields| {
            fields.iter().any(|ty| {
                mentions(ty, "MustFinish")
                    || mentions(ty, "Guarded")
                    || type_name(ty).is_some_and(|field| self.holds_guard(&field, seen))
            })
        })
    }

    fn signature_policies(&mut self, sig: &Signature, generics: &[&Generics]) {
        for input in &sig.inputs {
            if let FnArg::Typed(input) = input {
                self.policies(&input.ty, generics);
            }
        }
        if let ReturnType::Type(_, ty) = &sig.output {
            self.policies(ty, generics);
        }
    }

    fn field_policies(&mut self, fields: &Fields, generics: &Generics) {
        for field in fields {
            self.policies(&field.ty, &[generics]);
        }
    }

    /// Notes each policy `ty` names in `Guarded<_, P>` or `MustFinish<P>`.
    fn policies(&mut self, ty: &Type, generics: &[&Generics]) {
        each_path(ty, &mut |ident, arguments| {
            let position = match ident.to_string().as_str() {
                "Guarded" => 1,
                "MustFinish" => 0,
                _ => return,
            };
            let Some(policy) = self::arguments(arguments).nth(position).and_then(type_name) else {
                return;
            };
            let generic = generics
                .iter()
                .any(|generics| generics.type_params().any(|param| param.ident == policy));
            if !generic {
                self.scanned
                    .policies
                    .entry(policy)
                    .or_insert_with(|| (self.file.to_owned(), ident.span().start().line));
            }
        });
    }
}

/// The type arguments of a path segment.
fn arguments(arguments: &PathArguments) -> impl Iterator<Item = &Type> {
    let arguments = match arguments {
        PathArguments::AngleBracketed(arguments) => Some(&arguments.args),
        _ => None,
    };
    arguments
        .into_iter()
        .flatten()
        .filter_map(|argument| match argument {
            GenericArgument::Type(ty) => Some(ty),
            GenericArgument::AssocType(assoc) => Some(&assoc.ty),
            _ => None,
        })
}

/// Calls `visit` with each path segment in `ty`, also those inside its
/// arguments and trait bounds.
fn each_path(ty: &Type, visit: &mut dyn FnMut(&syn::Ident, &PathArguments)) {
    match ty {
        Type::Path(path) => {
            // `Self::Output` names an associated type, not `Self`.
            let segments = &path.path.segments;
            if segments.len() > 1 && segments.first().is_some_and(|s| s.ident == "Self") {
                return;
            }
            if let Some(last) = segments.last() {
                visit(&last.ident, &last.arguments);
                for ty in arguments(&last.arguments) {
                    each_path(ty, visit);
                }
            }
        }
        Type::ImplTrait(ty) => each_bound(&mut ty.bounds.iter(), visit),
        Type::TraitObject(ty) => each_bound(&mut ty.bounds.iter(), visit),
        Type::Tuple(ty) => ty.elems.iter().for_each(|ty| each_path(ty, visit)),
        Type::Paren(ty) => each_path(&ty.elem, visit),
        Type::Group(ty) => each_path(&ty.elem, visit),
        Type::Array(ty) => each_path(&ty.elem, visit),
        _ => {}
    }
}

fn each_bound(
    bounds: &mut dyn Iterator<Item = &TypeParamBound>,
    visit: &mut dyn FnMut(&syn::Ident, &PathArguments),
) {
    for bound in bounds {
        if let TypeParamBound::Trait(bound) = bound {
            for segment in &bound.path.segments {
                visit(&segment.ident, &segment.arguments);
                for ty in arguments(&segment.arguments) {
                    each_path(ty, visit);
                }
            }
        }
    }
}

fn mentions(ty: &Type, name: &str) -> bool {
    let mut found = false;
    each_path(ty, &mut |ident, _| found |= ident == name);
    found
}

fn is_future_bound(bound: &TypeParamBound) -> bool {
    matches!(bound, TypeParamBound::Trait(bound)
    if bound.path.segments.last().is_some_and(|last| {
        last.ident == "Future" || last.ident == "IntoFuture"
    }))
}

/// `&T` or `Pin<&mut T>`, as the type of `self`.
fn is_borrow(ty: &Type) -> bool {
    match ty {
        Type::Reference(_) => true,
        Type::Path(path) => path.path.segments.last().is_some_and(|last| {
            last.ident == "Pin"
                && arguments(&last.arguments).any(|ty| matches!(ty, Type::Reference(_)))
        }),
        _ => false,
    }
}

fn type_name(ty: &Type) -> Option<String> {
    match ty {
        Type::Path(path) => Some(path.path.segments.last()?.ident.to_string()),
        _ => None,
    }
}

/// The policy of each `drop_sweep!`, also in test code.
fn collect_sweeps(items: &[Item], sweeps: &mut BTreeSet<String>) {
    for item in items {
        match item {
            Item::Macro(item)
                if item
                    .mac
                    .path
                    .segments
                    .last()
                    .is_some_and(|last| last.ident == "drop_sweep") =>
            {
                // `policy: path::Name<..>,`
                let policy = item
                    .mac
                    .tokens
                    .clone()
                    .into_iter()
                    .map(|token| token.to_string())
                    .skip(2)
                    .take_while(|token| token != "," && token != "<")
                    .filter(|token| token != ":")
                    .last();
                sweeps.extend(policy);
            }
            Item::Mod(item) => {
                if let Some((_, items)) = &item.content {
                    collect_sweeps(items, sweeps);
                }
            }
            _ => {}
        }
    }
}
