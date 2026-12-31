//! What a path or a type written in a file names, from the sources alone:
//! there is no type checking, so an answer can be missing.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
};

use syn::{
    GenericArgument, ImplItem, Item, PathArguments, ReturnType, Type, TypeParamBound, UseTree,
};

use crate::context::Context;

/// The crate and name of a type or trait. The name is empty for a free
/// function's owner.
pub(super) type Ty = (String, String);

/// The bounds of the type parameters in scope.
pub(super) type Bounds = BTreeMap<String, Ty>;

pub(super) struct Source {
    pub path: String,
    pub krate: String,
    pub text: String,
    pub ast: syn::File,
    /// Each imported name to the path it was imported by.
    uses: BTreeMap<String, Vec<String>>,
}

#[derive(Default)]
pub(super) struct Index {
    /// Crate names as paths write them.
    crates: BTreeMap<String, String>,
    defines: BTreeSet<Ty>,
    reexports: BTreeMap<Ty, Ty>,
    pub fields: BTreeMap<(Ty, String), Ty>,
    /// The return type of a function, by owner and name.
    pub returns: BTreeMap<(Ty, String), Ty>,
    /// The traits each type implements.
    pub traits: BTreeMap<Ty, Vec<Ty>>,
    /// The calls whose signature says `Guarded`, and the file of each.
    pub guarded: BTreeSet<(Ty, String, String)>,
}

/// Every `.rs` file under the `src/` and `tests/` of each member. A file that
/// does not parse is left out: `guarded_calls` reports those of `src/`.
///
/// The rule parses the workspace here, and only here when the text a check
/// reads is the one on disk: parsing it again for each check costs more than
/// the rest of archcheck.
pub(super) fn sources(ctx: &Context) -> Vec<Source> {
    let mut sources = Vec::new();
    for krate in &ctx.crates {
        let mut paths = Vec::new();
        for part in ["src", "tests"] {
            rust_files(&ctx.root.join(&krate.member).join(part), &mut paths);
        }
        paths.sort();
        for path in paths {
            let Ok(text) = fs::read_to_string(&path) else {
                continue;
            };
            let Ok(ast) = syn::parse_file(&text) else {
                continue;
            };
            let Ok(relative) = path.strip_prefix(&ctx.root) else {
                continue;
            };
            let mut uses = BTreeMap::new();
            collect_uses(&ast.items, &mut uses);
            sources.push(Source {
                path: relative.to_string_lossy().replace('\\', "/"),
                krate: krate.name.clone(),
                text,
                ast,
                uses,
            });
        }
    }
    sources
}

fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        // A symlink is not followed, as for the production files: what it
        // names would be checked twice.
        let Ok(kind) = entry.file_type() else {
            continue;
        };
        let path = entry.path();
        if kind.is_dir() {
            rust_files(&path, out);
        } else if kind.is_file() && path.extension().is_some_and(|extension| extension == "rs") {
            out.push(path);
        }
    }
}

fn collect_uses(items: &[Item], uses: &mut BTreeMap<String, Vec<String>>) {
    for item in items {
        if let Item::Use(item) = item {
            use_names(&item.tree, &mut Vec::new(), uses);
        }
    }
    // A nested module's import never replaces one of the module around it.
    for item in items {
        if let Item::Mod(item) = item
            && let Some((_, items)) = &item.content
        {
            let mut nested = BTreeMap::new();
            collect_uses(items, &mut nested);
            for (name, full) in nested {
                uses.entry(name).or_insert(full);
            }
        }
    }
}

fn use_names(tree: &UseTree, prefix: &mut Vec<String>, uses: &mut BTreeMap<String, Vec<String>>) {
    match tree {
        UseTree::Path(path) => {
            prefix.push(path.ident.to_string());
            use_names(&path.tree, prefix, uses);
            prefix.pop();
        }
        UseTree::Name(name) => {
            let mut full = prefix.clone();
            let mut bound = name.ident.to_string();
            if bound == "self" {
                bound = prefix.last().cloned().unwrap_or_default();
            } else {
                full.push(bound.clone());
            }
            uses.insert(bound, full);
        }
        UseTree::Rename(rename) => {
            let mut full = prefix.clone();
            full.push(rename.ident.to_string());
            uses.insert(rename.rename.to_string(), full);
        }
        UseTree::Group(group) => {
            for tree in &group.items {
                use_names(tree, prefix, uses);
            }
        }
        UseTree::Glob(_) => {}
    }
}

pub(super) fn segments(path: &syn::Path) -> Vec<String> {
    path.segments
        .iter()
        .map(|segment| segment.ident.to_string())
        .collect()
}

/// Every item, also those of inline modules.
fn all_items<'a>(items: &'a [Item], out: &mut Vec<&'a Item>) {
    for item in items {
        out.push(item);
        if let Item::Mod(item) = item
            && let Some((_, items)) = &item.content
        {
            all_items(items, out);
        }
    }
}

impl Index {
    pub fn new(ctx: &Context, sources: &[Source]) -> Self {
        let mut index = Self::default();
        for krate in &ctx.crates {
            let written = krate
                .lib
                .clone()
                .unwrap_or_else(|| krate.name.replace('-', "_"));
            index.crates.insert(written, krate.name.clone());
        }
        for source in sources {
            let mut items = Vec::new();
            all_items(&source.ast.items, &mut items);
            for item in items {
                let name = match item {
                    Item::Struct(item) => &item.ident,
                    Item::Enum(item) => &item.ident,
                    Item::Trait(item) => &item.ident,
                    Item::Type(item) => &item.ident,
                    Item::Fn(item) => &item.sig.ident,
                    _ => continue,
                };
                index
                    .defines
                    .insert((source.krate.clone(), name.to_string()));
            }
            for (name, full) in &source.uses {
                if let (Some(first), Some(last)) = (full.first(), full.last())
                    && let Some(from) = index.crates.get(first)
                    && *from != source.krate
                {
                    let to = (from.clone(), last.clone());
                    index
                        .reexports
                        .insert((source.krate.clone(), name.clone()), to);
                }
            }
        }
        // Twice: a return type of one file can need the types of another.
        for _ in 0..2 {
            for source in sources {
                index.declarations(source);
            }
        }
        index
    }

    fn declarations(&mut self, source: &Source) {
        let mut items = Vec::new();
        all_items(&source.ast.items, &mut items);
        let none = Bounds::new();
        for item in items {
            match item {
                Item::Struct(item) => {
                    let owner = (source.krate.clone(), item.ident.to_string());
                    for field in &item.fields {
                        if let Some(name) = &field.ident
                            && let Some(ty) = self.ty(source, &field.ty, None, &none)
                        {
                            self.fields.insert((owner.clone(), name.to_string()), ty);
                        }
                    }
                }
                Item::Fn(item) => {
                    let owner = (source.krate.clone(), String::new());
                    self.signature(source, owner, None, &item.sig);
                }
                Item::Trait(item) => {
                    let owner = (source.krate.clone(), item.ident.to_string());
                    for member in &item.items {
                        if let syn::TraitItem::Fn(method) = member {
                            self.signature(source, owner.clone(), Some(&owner), &method.sig);
                        }
                    }
                }
                Item::Impl(item) => {
                    let Some(me) = self.ty(source, &item.self_ty, None, &none) else {
                        continue;
                    };
                    if let Some((_, path, _)) = &item.trait_
                        && let Some(named) = self.path(source, &segments(path))
                    {
                        let traits = self.traits.entry(me.clone()).or_default();
                        if !traits.contains(&named) {
                            traits.push(named);
                        }
                    }
                    for member in &item.items {
                        if let ImplItem::Fn(method) = member {
                            self.signature(source, me.clone(), Some(&me), &method.sig);
                        }
                    }
                }
                _ => {}
            }
        }
    }

    fn signature(&mut self, source: &Source, owner: Ty, me: Option<&Ty>, sig: &syn::Signature) {
        let ReturnType::Type(_, ty) = &sig.output else {
            return;
        };
        let name = sig.ident.to_string();
        if says_guarded(ty) {
            self.guarded
                .insert((owner.clone(), name.clone(), source.path.clone()));
        }
        if let Some(ty) = self.ty(source, ty, me, &Bounds::new()) {
            self.returns.insert((owner, name), ty);
        }
    }

    /// Follows re-exports to the crate that defines the name.
    fn defined(&self, mut ty: Ty) -> Ty {
        for _ in 0..5 {
            if self.defines.contains(&ty) {
                break;
            }
            match self.reexports.get(&ty) {
                Some(next) => ty = next.clone(),
                None => break,
            }
        }
        ty
    }

    /// The crate a path as written is in, when it says.
    pub fn crate_of(&self, source: &Source, path: &[String]) -> Option<String> {
        let first = self.written(source, path).into_iter().next()?;
        if matches!(first.as_str(), "crate" | "self" | "super") {
            return Some(source.krate.clone());
        }
        self.crates.get(&first).cloned()
    }

    /// The path with its first segment as it was imported.
    pub fn written(&self, source: &Source, path: &[String]) -> Vec<String> {
        match path.split_first() {
            Some((first, rest)) => match source.uses.get(first) {
                Some(full) => full.iter().chain(rest).cloned().collect(),
                None => path.to_vec(),
            },
            None => Vec::new(),
        }
    }

    /// The type or trait a path names.
    pub fn path(&self, source: &Source, path: &[String]) -> Option<Ty> {
        // An import may rename the type.
        let last = self.written(source, path).pop()?;
        let krate = self.crate_of(source, path).or_else(|| {
            let here = (source.krate.clone(), last.clone());
            self.defines.contains(&here).then_some(here.0)
        })?;
        Some(self.defined((krate, last)))
    }

    /// The type a written type stands for, past references and the wrappers
    /// that a call goes through.
    pub fn ty(&self, source: &Source, ty: &Type, me: Option<&Ty>, bounds: &Bounds) -> Option<Ty> {
        match ty {
            Type::Reference(ty) => self.ty(source, &ty.elem, me, bounds),
            Type::Paren(ty) => self.ty(source, &ty.elem, me, bounds),
            Type::ImplTrait(ty) => ty.bounds.iter().find_map(|b| self.bound(source, b)),
            Type::TraitObject(ty) => ty.bounds.iter().find_map(|b| self.bound(source, b)),
            Type::Path(path) => {
                let last = path.path.segments.last()?;
                let name = last.ident.to_string();
                if name == "Self" {
                    return me.cloned();
                }
                if let Some(bound) = bounds.get(&name) {
                    return Some(bound.clone());
                }
                if matches!(
                    name.as_str(),
                    "Arc" | "Box" | "Rc" | "Pin" | "Result" | "Option"
                ) {
                    let PathArguments::AngleBracketed(arguments) = &last.arguments else {
                        return None;
                    };
                    return arguments.args.iter().find_map(|argument| match argument {
                        GenericArgument::Type(ty) => self.ty(source, ty, me, bounds),
                        _ => None,
                    });
                }
                self.path(source, &segments(&path.path))
            }
            _ => None,
        }
    }

    pub fn bound(&self, source: &Source, bound: &TypeParamBound) -> Option<Ty> {
        let TypeParamBound::Trait(bound) = bound else {
            return None;
        };
        let path = segments(&bound.path);
        if matches!(
            path.last()?.as_str(),
            "Send" | "Sync" | "Unpin" | "Clone" | "Sized"
        ) {
            return None;
        }
        self.path(source, &path)
    }
}

/// Whether a return type names the guard's `Guarded`.
fn says_guarded(ty: &Type) -> bool {
    match ty {
        Type::Path(path) => path.path.segments.last().is_some_and(|last| {
            last.ident == "Guarded"
                || matches!(&last.arguments, PathArguments::AngleBracketed(arguments)
                    if arguments.args.iter().any(|argument| matches!(argument,
                        GenericArgument::Type(ty) if says_guarded(ty))))
        }),
        Type::Tuple(ty) => ty.elems.iter().any(says_guarded),
        _ => false,
    }
}
