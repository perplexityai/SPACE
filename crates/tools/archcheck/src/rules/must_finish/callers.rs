//! Where a call of a future that must finish is made so that it can be
//! dropped.
//!
//! The calls are those the allowlist names and those whose signature says
//! `Guarded`. A future they return is followed through one function body: a
//! timeout, a `select!`, a struct, an `async` block, a binding that is never
//! awaited. A method call counts only when the receiver's type is known from
//! a declaration or a signature; a name alone never counts.

use std::collections::{BTreeMap, BTreeSet};

use proc_macro2::Ident;
use syn::{
    Attribute, Block, Expr, FnArg, ImplItem, Item, Macro, Member, Meta, Pat, Signature, Stmt,
    TraitItem,
    parse::{Parse, ParseStream, Parser},
    punctuated::Punctuated,
};

use super::{
    Entry,
    allowlist::CallerKey,
    resolve::{Bounds, Index, Source, Ty, segments},
};

/// One call whose future can be dropped.
#[derive(Debug)]
pub(super) struct Dropped {
    pub file: String,
    pub line: usize,
    /// The function the call is in.
    pub function: String,
    pub callee: String,
    pub why: &'static str,
    pub test_code: bool,
}

/// How many production method calls of a future that must finish have a
/// receiver the walk cannot type, by file, function and method name.
pub(super) type Unseen = BTreeMap<CallerKey, usize>;

/// A function that returns a future that must finish.
struct Target {
    owner: Ty,
    name: String,
    /// The file of a listed free function.
    file: Option<String>,
}

pub(super) fn drops(index: &Index, sources: &[Source], listed: &[Entry]) -> (Vec<Dropped>, Unseen) {
    let mut targets: Vec<Target> = listed
        .iter()
        .filter_map(|entry| {
            let mut parts = entry.function.rsplit("::");
            let name = parts.next()?.to_owned();
            let owner = parts
                .next()
                .filter(|owner| owner.starts_with(char::is_uppercase));
            Some(Target {
                owner: (entry.krate.clone(), owner.unwrap_or_default().to_owned()),
                name,
                file: owner.is_none().then(|| entry.file.clone()),
            })
        })
        .collect();
    targets.extend(index.guarded.iter().map(|(owner, name, file)| Target {
        owner: owner.clone(),
        name: name.clone(),
        file: owner.1.is_empty().then(|| file.clone()),
    }));
    let names: BTreeSet<&str> = targets.iter().map(|target| target.name.as_str()).collect();

    // First what the free functions do with a future they are given, so that
    // an `async` block handed to one that only awaits it is not a finding.
    let mut wrappers = Wrappers::new();
    let mut drops = Vec::new();
    let mut unseen = Unseen::new();
    for (collecting, source) in [true, false]
        .into_iter()
        .flat_map(|pass| sources.iter().map(move |source| (pass, source)))
    {
        let test_file = source.path.contains("/tests/")
            || source.path.ends_with("/tests.rs")
            || source.path.ends_with("_tests.rs");
        let mut walk = Walk {
            index,
            source,
            targets: &targets,
            names: &names,
            me: None,
            bounds: Bounds::new(),
            function: Vec::new(),
            test_code: test_file,
            sites: Vec::new(),
            futures: Vec::new(),
            scopes: Vec::new(),
            drops: &mut drops,
            unseen: &mut unseen,
            collecting,
            wrappers: &mut wrappers,
        };
        walk.items(&source.ast.items);
        if collecting {
            drops.clear();
            unseen.clear();
        }
    }
    (drops, unseen)
}

struct Site {
    callee: String,
    line: usize,
}

/// A future value: the calls inside it, and what became of it.
#[derive(Default)]
struct Value {
    sites: Vec<usize>,
    why: Option<&'static str>,
    used: bool,
    /// What held it by `&mut`, which drops it only if it is never awaited.
    borrowed: Option<&'static str>,
    finished: bool,
}

/// The positions of the parameters each free function awaits and does nothing
/// else to, by crate and name.
type Wrappers = BTreeMap<(String, String), BTreeSet<usize>>;

#[derive(Default)]
struct Scope {
    types: BTreeMap<String, Option<Ty>>,
    futures: BTreeMap<String, Vec<usize>>,
    /// What a name stood for before this scope gave it something else.
    replaced: Vec<usize>,
    /// The names that hold a future by `&mut` only.
    lent: BTreeSet<String>,
}

/// The futures the value of an expression holds.
type Held = Vec<usize>;

const IN_TIMEOUT: &str = "given to a timeout";
const IN_SELECT: &str = "polled in a select!";
const IN_TRY_JOIN: &str = "polled in a try_join!";
const IN_STRUCT: &str = "stored in a struct";
const IN_ASYNC: &str = "wrapped in an async block that is handed on";
const DROPPED: &str = "dropped without being awaited";

struct Walk<'a> {
    index: &'a Index,
    source: &'a Source,
    targets: &'a [Target],
    names: &'a BTreeSet<&'a str>,
    me: Option<Ty>,
    bounds: Bounds,
    function: Vec<String>,
    test_code: bool,
    sites: Vec<Site>,
    futures: Vec<Value>,
    scopes: Vec<Scope>,
    drops: &'a mut Vec<Dropped>,
    unseen: &'a mut Unseen,
    collecting: bool,
    wrappers: &'a mut Wrappers,
}

fn is_test(attrs: &[Attribute]) -> bool {
    attrs.iter().any(|attr| {
        attr.path()
            .segments
            .last()
            .is_some_and(|last| last.ident == "test" || last.ident == "rstest")
            || matches!(&attr.meta, Meta::List(list) if list.path.is_ident("cfg")
                && list.tokens.to_string().split([' ', '(', ')', ',']).any(|w| w == "test")
                && !list.tokens.to_string().contains("feature"))
    })
}

impl Walk<'_> {
    fn items(&mut self, items: &[Item]) {
        for item in items {
            match item {
                Item::Mod(item) => {
                    if let Some((_, items)) = &item.content {
                        let was = self.test_code;
                        self.test_code |= is_test(&item.attrs);
                        self.function.push(item.ident.to_string());
                        self.items(items);
                        self.function.pop();
                        self.test_code = was;
                    }
                }
                Item::Fn(item) => self.body(&item.attrs, &item.sig, &item.block),
                Item::Impl(item) => {
                    let me = self
                        .index
                        .ty(self.source, &item.self_ty, None, &Bounds::new());
                    let was = std::mem::replace(&mut self.me, me);
                    let test = self.test_code;
                    self.test_code |= is_test(&item.attrs);
                    let name = self.me.as_ref().map(|me| me.1.clone()).unwrap_or_default();
                    self.function.push(name);
                    for member in &item.items {
                        if let ImplItem::Fn(method) = member {
                            self.body(&method.attrs, &method.sig, &method.block);
                        }
                    }
                    self.function.pop();
                    self.test_code = test;
                    self.me = was;
                }
                Item::Trait(item) => {
                    self.function.push(item.ident.to_string());
                    for member in &item.items {
                        if let TraitItem::Fn(method) = member
                            && let Some(block) = &method.default
                        {
                            self.body(&method.attrs, &method.sig, block);
                        }
                    }
                    self.function.pop();
                }
                _ => {}
            }
        }
    }

    fn body(&mut self, attrs: &[Attribute], sig: &Signature, block: &Block) {
        let test = self.test_code;
        self.test_code |= is_test(attrs);
        self.function.push(sig.ident.to_string());
        self.bounds.clear();
        for param in sig.generics.type_params() {
            let bound = param
                .bounds
                .iter()
                .find_map(|b| self.index.bound(self.source, b));
            if let Some(bound) = bound {
                self.bounds.insert(param.ident.to_string(), bound);
            }
        }
        self.scopes.push(Scope::default());
        for input in &sig.inputs {
            if let FnArg::Typed(input) = input {
                let ty = self.written(&input.ty);
                self.declare(&input.pat, ty);
            }
        }
        let given = if self.collecting {
            self.given(sig)
        } else {
            Vec::new()
        };
        // What a body returns is its caller's.
        let held = self.block(block);
        self.keep(&held);
        if self.collecting && self.me.is_none() {
            let awaited: BTreeSet<usize> = given
                .iter()
                .filter(|(_, value)| {
                    self.futures
                        .get(*value)
                        .is_some_and(|value| value.finished && value.why.is_none())
                })
                .map(|(position, _)| *position)
                .collect();
            let key = (self.source.krate.clone(), sig.ident.to_string());
            self.wrappers
                .entry(key)
                .and_modify(|all| all.retain(|position| awaited.contains(position)))
                .or_insert(awaited);
        }
        self.leave(&[]);
        self.report();
        self.function.pop();
        self.test_code = test;
    }

    /// Follows the parameters that take a future, as if each were a call.
    fn given(&mut self, sig: &Signature) -> Vec<(usize, usize)> {
        let mut given = Vec::new();
        for (position, input) in sig.inputs.iter().enumerate() {
            if let FnArg::Typed(input) = input
                && let Pat::Ident(name) = &*input.pat
                && takes_future(&input.ty, &sig.generics)
            {
                for value in self.value(Vec::new()) {
                    self.bind(name.ident.to_string(), vec![value], false);
                    given.push((position, value));
                }
            }
        }
        given
    }

    fn report(&mut self) {
        let mut seen = BTreeSet::new();
        for value in &self.futures {
            let borrowed = value.borrowed.filter(|_| !value.finished);
            let Some(why) = value.why.or(borrowed) else {
                continue;
            };
            for &site in &value.sites {
                if seen.insert(site)
                    && let Some(at) = self.sites.get(site)
                {
                    self.drops.push(Dropped {
                        file: self.source.path.clone(),
                        line: at.line,
                        function: self.function.join("::"),
                        callee: at.callee.clone(),
                        why,
                        test_code: self.test_code,
                    });
                }
            }
        }
        self.sites.clear();
        self.futures.clear();
    }

    fn written(&self, ty: &syn::Type) -> Option<Ty> {
        self.index
            .ty(self.source, ty, self.me.as_ref(), &self.bounds)
    }

    /// Gives the names a pattern binds their type.
    fn declare(&mut self, pat: &Pat, ty: Option<Ty>) {
        match pat {
            Pat::Ident(pat) => {
                if let Some(scope) = self.scopes.last_mut() {
                    scope.types.insert(pat.ident.to_string(), ty);
                }
            }
            Pat::Type(pat) => {
                let ty = self.written(&pat.ty).or(ty);
                self.declare(&pat.pat, ty);
            }
            Pat::TupleStruct(pat) if pat.elems.len() == 1 => {
                if let Some(first) = pat.elems.first() {
                    self.declare(first, ty);
                }
            }
            Pat::Tuple(pat) => {
                for element in &pat.elems {
                    self.declare(element, None);
                }
            }
            _ => {}
        }
    }

    fn hazard(&mut self, held: &[usize], why: &'static str) {
        for &value in held {
            if let Some(value) = self.futures.get_mut(value) {
                value.why.get_or_insert(why);
                value.used = true;
            }
        }
    }

    /// A hazard to the value of `expr`. Through `&mut` the future lives on, and
    /// is dropped only if nothing awaits it afterwards.
    fn hazard_by(&mut self, expr: &Expr, held: &[usize], why: &'static str) {
        if !self.borrows(expr) {
            return self.hazard(held, why);
        }
        for &value in held {
            if let Some(value) = self.futures.get_mut(value) {
                value.borrowed.get_or_insert(why);
                value.used = true;
            }
        }
    }

    /// Whether the value of `expr` is a `&mut` to a future, not the future.
    fn borrows(&self, expr: &Expr) -> bool {
        match expr {
            Expr::Reference(reference) => reference.mutability.is_some(),
            Expr::MethodCall(call) => call.method == "as_mut",
            Expr::Path(path) => path.path.get_ident().is_some_and(|name| {
                let name = name.to_string();
                self.scopes
                    .iter()
                    .rev()
                    .find(|scope| scope.futures.contains_key(&name))
                    .is_some_and(|scope| scope.lent.contains(&name))
            }),
            _ => false,
        }
    }

    /// Awaited, spawned, returned or handed on: not dropped here.
    fn keep(&mut self, held: &[usize]) {
        for &value in held {
            if let Some(value) = self.futures.get_mut(value) {
                value.used = true;
            }
        }
    }

    /// Run to its end: what becomes of the output drops no future.
    fn finish(&mut self, held: &[usize]) {
        for &value in held {
            if let Some(value) = self.futures.get_mut(value) {
                value.used = true;
                value.finished = true;
                if value.why.is_none() {
                    value.sites.clear();
                }
            }
        }
    }

    fn drop_unused(&mut self, held: &[usize]) {
        let unused: Held = held
            .iter()
            .copied()
            .filter(|&value| self.futures.get(value).is_some_and(|value| !value.used))
            .collect();
        self.hazard(&unused, DROPPED);
    }

    /// Ends the innermost scope. What is in `value`, its value, goes on.
    fn leave(&mut self, value: &[usize]) {
        if let Some(scope) = self.scopes.pop() {
            for held in scope.futures.values().chain([&scope.replaced]) {
                let mut left = held.clone();
                left.retain(|held| !value.contains(held));
                self.drop_unused(&left);
            }
        }
    }

    fn block(&mut self, block: &Block) -> Held {
        self.scopes.push(Scope::default());
        let mut tail = Held::new();
        for (at, stmt) in block.stmts.iter().enumerate() {
            match stmt {
                Stmt::Local(local) => {
                    let (held, ty) = match &local.init {
                        Some(init) => {
                            let held = self.expr(&init.expr);
                            if let Some((_, other)) = &init.diverge {
                                let other = self.expr(other);
                                self.keep(&other);
                            }
                            (held, self.infer(&init.expr))
                        }
                        None => (Held::new(), None),
                    };
                    self.declare(&local.pat, ty);
                    let names = bound_names(&local.pat);
                    if names.is_empty() {
                        self.drop_unused(&held);
                    }
                    let lent = local
                        .init
                        .as_ref()
                        .is_some_and(|init| self.borrows(&init.expr));
                    for name in names {
                        self.bind(name, held.clone(), lent);
                    }
                }
                Stmt::Expr(expr, semi) => {
                    let held = self.expr(expr);
                    if semi.is_none() && at + 1 == block.stmts.len() {
                        tail = held;
                    } else {
                        self.drop_unused(&held);
                    }
                }
                Stmt::Macro(stmt) => {
                    self.macro_call(&stmt.mac);
                }
                Stmt::Item(item) => {
                    if let Item::Fn(item) = item {
                        // A nested function is judged like its parent's code.
                        let held = self.block(&item.block);
                        self.keep(&held);
                    }
                }
            }
        }
        self.leave(&tail);
        tail
    }

    fn bind(&mut self, name: String, held: Held, lent: bool) {
        let Some(scope) = self.scopes.last_mut() else {
            return;
        };
        if held.is_empty() && !scope.futures.contains_key(&name) {
            return;
        }
        if lent {
            scope.lent.insert(name.clone());
        } else {
            scope.lent.remove(&name);
        }
        if let Some(before) = scope.futures.insert(name, held) {
            scope.replaced.extend(before);
        }
    }

    fn held_by(&self, name: &str) -> Held {
        self.scopes
            .iter()
            .rev()
            .find_map(|scope| scope.futures.get(name))
            .cloned()
            .unwrap_or_default()
    }

    /// Walks an expression whose value goes where the walk does not follow.
    fn pass(&mut self, expr: &Expr) {
        let held = self.expr(expr);
        self.keep(&held);
    }

    /// `name` is the target's own, which `written` may import as another.
    fn call_site(&mut self, written: &Ident, name: String, owner: &str) -> Held {
        let callee_name = if owner.is_empty() {
            name
        } else {
            format!("{owner}::{name}")
        };
        self.sites.push(Site {
            callee: callee_name,
            line: written.span().start().line,
        });
        self.value(vec![self.sites.len() - 1])
    }

    fn value(&mut self, sites: Vec<usize>) -> Held {
        self.futures.push(Value {
            sites,
            ..Value::default()
        });
        vec![self.futures.len() - 1]
    }

    /// The owner of the target a method call reaches.
    fn method_target(&self, receiver: &Ty, name: &str) -> Option<&str> {
        self.targets
            .iter()
            .find(|target| {
                target.name == name
                    && (target.owner == *receiver
                        || self
                            .index
                            .traits
                            .get(receiver)
                            .is_some_and(|traits| traits.contains(&target.owner)))
            })
            .map(|target| target.owner.1.as_str())
    }

    /// The owner of the target a path call reaches.
    fn path_target(&self, path: &[String]) -> Option<String> {
        let (name, before) = path.split_last()?;
        let of_type = before
            .last()
            .is_some_and(|owner| owner.starts_with(char::is_uppercase));
        if of_type {
            let owner = if before == ["Self"] {
                self.me.clone()?
            } else {
                self.index.path(self.source, before)?
            };
            return self.method_target(&owner, name).map(str::to_owned);
        }
        let krate = self.index.crate_of(self.source, path);
        let module = before
            .iter()
            .rfind(|part| !matches!(part.as_str(), "crate" | "self" | "super"));
        self.targets
            .iter()
            .filter(|target| target.name == *name && target.owner.1.is_empty())
            .find(|target| {
                let here = target.file.as_deref() == Some(self.source.path.as_str());
                match &krate {
                    Some(krate) => *krate == target.owner.0,
                    None => {
                        target.owner.0 == self.source.krate
                            && (here
                                || module.is_some_and(|module| {
                                    target.file.as_deref().is_none_or(|file| {
                                        file.ends_with(&format!("/{module}.rs"))
                                            || file.contains(&format!("/{module}/"))
                                    })
                                }))
                    }
                }
            })
            .map(|_| String::new())
    }

    fn expr(&mut self, expr: &Expr) -> Held {
        match expr {
            Expr::Path(path) => path
                .path
                .get_ident()
                .map(|name| self.held_by(&name.to_string()))
                .unwrap_or_default(),
            Expr::Call(call) => self.call(call),
            Expr::MethodCall(call) => self.method_call(call),
            Expr::Await(await_) => {
                let held = self.expr(&await_.base);
                self.finish(&held);
                Held::new()
            }
            Expr::Try(expr) => self.expr(&expr.expr),
            Expr::Paren(expr) => self.expr(&expr.expr),
            Expr::Group(expr) => self.expr(&expr.expr),
            Expr::Reference(expr) => self.expr(&expr.expr),
            Expr::Block(expr) => self.block(&expr.block),
            Expr::Unsafe(expr) => self.block(&expr.block),
            Expr::Async(expr) => {
                let from = self.sites.len();
                let held = self.block(&expr.block);
                self.keep(&held);
                let inside: Vec<usize> = (from..self.sites.len()).collect();
                if inside.is_empty() {
                    Held::new()
                } else {
                    self.value(inside)
                }
            }
            Expr::Tuple(expr) => expr.elems.iter().flat_map(|e| self.expr(e)).collect(),
            Expr::Array(expr) => expr.elems.iter().flat_map(|e| self.expr(e)).collect(),
            Expr::Repeat(expr) => {
                self.pass(&expr.len);
                self.expr(&expr.expr)
            }
            Expr::Struct(expr) => {
                for field in &expr.fields {
                    let held = self.expr(&field.expr);
                    self.hazard(&held, IN_STRUCT);
                }
                if let Some(rest) = &expr.rest {
                    self.pass(rest);
                }
                Held::new()
            }
            Expr::Assign(expr) => {
                let held = self.expr(&expr.right);
                match &*expr.left {
                    Expr::Field(_) => self.hazard(&held, IN_STRUCT),
                    Expr::Path(path) => {
                        if let Some(name) = path.path.get_ident() {
                            let lent = self.borrows(&expr.right);
                            self.bind(name.to_string(), held, lent);
                        }
                    }
                    Expr::Infer(_) => self.drop_unused(&held),
                    _ => self.keep(&held),
                }
                Held::new()
            }
            Expr::Macro(expr) => self.macro_call(&expr.mac),
            Expr::If(expr) => {
                self.scopes.push(Scope::default());
                self.pass(&expr.cond);
                let mut held = self.block(&expr.then_branch);
                self.leave(&[]);
                if let Some((_, other)) = &expr.else_branch {
                    held.extend(self.expr(other));
                }
                held
            }
            Expr::Let(expr) => {
                self.pass(&expr.expr);
                let ty = self.infer(&expr.expr);
                self.declare(&expr.pat, ty);
                Held::new()
            }
            Expr::Match(expr) => {
                self.pass(&expr.expr);
                let scrutinee = self.infer(&expr.expr);
                let mut held = Held::new();
                for arm in &expr.arms {
                    self.scopes.push(Scope::default());
                    self.declare(&arm.pat, scrutinee.clone());
                    if let Some((_, guard)) = &arm.guard {
                        self.pass(guard);
                    }
                    held.extend(self.expr(&arm.body));
                    self.leave(&held);
                }
                held
            }
            Expr::Closure(expr) => {
                self.scopes.push(Scope::default());
                for input in &expr.inputs {
                    self.declare(input, None);
                }
                self.pass(&expr.body);
                self.leave(&[]);
                Held::new()
            }
            Expr::While(expr) => {
                self.scopes.push(Scope::default());
                self.pass(&expr.cond);
                let held = self.block(&expr.body);
                self.drop_unused(&held);
                self.leave(&[]);
                Held::new()
            }
            Expr::ForLoop(expr) => {
                self.pass(&expr.expr);
                self.scopes.push(Scope::default());
                self.declare(&expr.pat, None);
                let held = self.block(&expr.body);
                self.drop_unused(&held);
                self.leave(&[]);
                Held::new()
            }
            Expr::Loop(expr) => {
                let held = self.block(&expr.body);
                self.drop_unused(&held);
                Held::new()
            }
            _ => {
                for child in others(expr) {
                    self.pass(child);
                }
                Held::new()
            }
        }
    }

    fn call(&mut self, call: &syn::ExprCall) -> Held {
        let Expr::Path(function) = &*call.func else {
            self.pass(&call.func);
            for argument in &call.args {
                self.pass(argument);
            }
            return Held::new();
        };
        let path = self.index.written(self.source, &segments(&function.path));
        let last = path.last().map(String::as_str).unwrap_or_default();
        let arguments: Vec<Held> = call.args.iter().map(|a| self.expr(a)).collect();
        let all: Held = arguments.concat();
        match last {
            "timeout" | "timeout_at" => {
                for (argument, held) in call.args.iter().zip(&arguments) {
                    self.hazard_by(argument, held, IN_TIMEOUT);
                }
            }
            "drop" => self.hazard(&all, DROPPED),
            // The value is the future, or holds it.
            "Some" | "Ok" | "pin" => return all,
            _ => {
                // An `async` block handed to a function that is not known to
                // run it to its end.
                if !matches!(
                    last,
                    "spawn" | "spawn_blocking" | "spawn_local" | "block_on"
                ) {
                    for (position, (argument, held)) in call.args.iter().zip(&arguments).enumerate()
                    {
                        if matches!(argument, Expr::Async(_)) && !self.awaits(&path, position) {
                            self.hazard(held, IN_ASYNC);
                        }
                    }
                }
                // `block_on` runs it to its end, like an `.await`.
                if last == "block_on" {
                    self.finish(&all);
                }
                self.keep(&all);
            }
        }
        if self.names.contains(last)
            && let Some(owner) = self.path_target(&path)
            && let Some(segment) = function.path.segments.last()
        {
            return self.call_site(&segment.ident, last.to_owned(), &owner);
        }
        Held::new()
    }

    /// Whether the free function `path` only awaits its parameter `position`.
    fn awaits(&self, path: &[String], position: usize) -> bool {
        let Some((name, before)) = path.split_last() else {
            return false;
        };
        if before
            .last()
            .is_some_and(|owner| owner.starts_with(char::is_uppercase))
        {
            return false;
        }
        let krate = self
            .index
            .crate_of(self.source, path)
            .unwrap_or_else(|| self.source.krate.clone());
        self.wrappers
            .get(&(krate, name.clone()))
            .is_some_and(|awaited| awaited.contains(&position))
    }

    fn method_call(&mut self, call: &syn::ExprMethodCall) -> Held {
        let receiver = self.expr(&call.receiver);
        let name = call.method.to_string();
        let arguments: Vec<Held> = call.args.iter().map(|a| self.expr(a)).collect();
        let all: Held = arguments.concat();
        match name.as_str() {
            "timeout" | "timeout_at" => {
                self.hazard(&receiver, IN_TIMEOUT);
                self.hazard(&all, IN_TIMEOUT);
            }
            "run_until_cancelled" => self.hazard(&all, IN_TIMEOUT),
            // The same future behind an adapter.
            "unwrap" | "expect" | "instrument" | "in_current_span" | "boxed" | "map"
            | "map_err" | "as_mut" => {
                self.keep(&all);
                return receiver;
            }
            _ => {
                if !matches!(
                    name.as_str(),
                    "spawn" | "spawn_blocking" | "spawn_local" | "spawn_on" | "block_on"
                ) {
                    for (argument, held) in call.args.iter().zip(&arguments) {
                        if matches!(argument, Expr::Async(_)) {
                            self.hazard(held, IN_ASYNC);
                        }
                    }
                }
                if name == "block_on" {
                    self.finish(&all);
                }
                self.keep(&all);
                self.keep(&receiver);
            }
        }
        if !self.names.contains(name.as_str()) {
            return Held::new();
        }
        if let Some(ty) = self.infer(&call.receiver)
            && let Some(owner) = self.method_target(&ty, &name).map(str::to_owned)
        {
            return self.call_site(&call.method, name, &owner);
        }
        if !self.test_code {
            let key = (self.source.path.clone(), self.function.join("::"), name);
            *self.unseen.entry(key).or_default() += 1;
        }
        Held::new()
    }

    /// The expressions of a macro, when its tokens read as some.
    fn macro_call(&mut self, mac: &Macro) -> Held {
        let name = mac
            .path
            .segments
            .last()
            .map(|segment| segment.ident.to_string())
            .unwrap_or_default();
        if name == "select" {
            if let Ok(select) = syn::parse2::<Select>(mac.tokens.clone()) {
                for branch in select.branches {
                    let held = self.expr(&branch.future);
                    self.hazard_by(&branch.future, &held, IN_SELECT);
                    self.scopes.push(Scope::default());
                    if let Some(condition) = &branch.condition {
                        self.pass(condition);
                    }
                    self.pass(&branch.handler);
                    self.leave(&[]);
                }
                if let Some(fallback) = &select.fallback {
                    self.scopes.push(Scope::default());
                    self.pass(fallback);
                    self.leave(&[]);
                }
            }
            return Held::new();
        }
        let parser = Punctuated::<Expr, syn::Token![,]>::parse_terminated;
        let Ok(expressions) = parser.parse2(mac.tokens.clone()) else {
            return Held::new();
        };
        let held: Held = expressions.iter().flat_map(|e| self.expr(e)).collect();
        match name.as_str() {
            "pin" => return held,
            "try_join" => self.hazard(&held, IN_TRY_JOIN),
            "join" => self.finish(&held),
            _ => self.keep(&held),
        }
        Held::new()
    }

    /// The type of an expression, from declarations and signatures.
    fn infer(&self, expr: &Expr) -> Option<Ty> {
        match expr {
            Expr::Path(path) if path.path.is_ident("self") => self.me.clone(),
            Expr::Path(path) => {
                let name = path.path.get_ident()?.to_string();
                self.scopes
                    .iter()
                    .rev()
                    .find_map(|scope| scope.types.get(&name))
                    .cloned()
                    .flatten()
            }
            Expr::Reference(expr) => self.infer(&expr.expr),
            Expr::Paren(expr) => self.infer(&expr.expr),
            Expr::Try(expr) => self.infer(&expr.expr),
            Expr::Await(expr) => self.infer(&expr.base),
            Expr::Struct(expr) if expr.path.is_ident("Self") => self.me.clone(),
            Expr::Struct(expr) => self.index.path(self.source, &segments(&expr.path)),
            Expr::Field(expr) => {
                let base = self.infer(&expr.base)?;
                let Member::Named(name) = &expr.member else {
                    return None;
                };
                self.index.fields.get(&(base, name.to_string())).cloned()
            }
            Expr::MethodCall(call) => {
                let name = call.method.to_string();
                if matches!(
                    name.as_str(),
                    "unwrap" | "expect" | "clone" | "map_err" | "context" | "with_context"
                ) {
                    return self.infer(&call.receiver);
                }
                let receiver = self.infer(&call.receiver)?;
                self.index.returns.get(&(receiver, name)).cloned()
            }
            Expr::Call(call) => self.infer_call(call),
            _ => None,
        }
    }

    fn infer_call(&self, call: &syn::ExprCall) -> Option<Ty> {
        let Expr::Path(function) = &*call.func else {
            return None;
        };
        let path = segments(&function.path);
        let (name, before) = path.split_last()?;
        let owner = before.last();
        if matches!(owner.map(String::as_str), Some("Arc" | "Box" | "Rc")) && name == "new" {
            return call.args.first().and_then(|argument| self.infer(argument));
        }
        if owner.is_some_and(|owner| owner.starts_with(char::is_uppercase)) {
            let ty = if before == ["Self"] {
                self.me.clone()?
            } else {
                self.index.path(self.source, before)?
            };
            if let Some(returned) = self.index.returns.get(&(ty.clone(), name.clone())) {
                return Some(returned.clone());
            }
            // A constructor a macro or another crate writes.
            let constructor = ["new", "from", "open", "with"]
                .iter()
                .any(|prefix| name.starts_with(prefix));
            return (constructor || name == "default").then_some(ty);
        }
        let krate = self
            .index
            .crate_of(self.source, &path)
            .unwrap_or_else(|| self.source.krate.clone());
        self.index
            .returns
            .get(&((krate, String::new()), name.clone()))
            .cloned()
    }
}

/// Whether a parameter of type `ty` is a future: `impl Future`, or a type
/// parameter bounded by it.
fn takes_future(ty: &syn::Type, generics: &syn::Generics) -> bool {
    let future = |bound: &syn::TypeParamBound| {
        matches!(bound, syn::TypeParamBound::Trait(bound)
            if bound.path.segments.last().is_some_and(|last| last.ident == "Future"))
    };
    match ty {
        syn::Type::ImplTrait(ty) => ty.bounds.iter().any(future),
        syn::Type::Path(path) => path.path.get_ident().is_some_and(|name| {
            generics
                .type_params()
                .any(|param| param.ident == *name && param.bounds.iter().any(future))
                || generics.where_clause.iter().any(|clause| {
                    clause.predicates.iter().any(|predicate| {
                        matches!(predicate, syn::WherePredicate::Type(predicate)
                            if matches!(&predicate.bounded_ty, syn::Type::Path(bounded)
                                if bounded.path.is_ident(name))
                                && predicate.bounds.iter().any(future))
                    })
                })
        }),
        _ => false,
    }
}

/// The names a pattern binds; none for one that drops its value. Which part
/// of the value each gets is not followed: each stands for all of it.
fn bound_names(pat: &Pat) -> Vec<String> {
    match pat {
        Pat::Ident(pat) => vec![pat.ident.to_string()],
        Pat::Type(pat) => bound_names(&pat.pat),
        Pat::TupleStruct(pat) => pat.elems.iter().flat_map(bound_names).collect(),
        Pat::Tuple(pat) => pat.elems.iter().flat_map(bound_names).collect(),
        Pat::Slice(pat) => pat.elems.iter().flat_map(bound_names).collect(),
        _ => Vec::new(),
    }
}

/// The sub-expressions of the kinds that only hand values on.
fn others(expr: &Expr) -> Vec<&Expr> {
    match expr {
        Expr::Binary(expr) => vec![&*expr.left, &*expr.right],
        Expr::Unary(expr) => vec![&*expr.expr],
        Expr::Cast(expr) => vec![&*expr.expr],
        Expr::Field(expr) => vec![&*expr.base],
        Expr::Index(expr) => vec![&*expr.expr, &*expr.index],
        Expr::Range(expr) => expr.start.iter().chain(&expr.end).map(|e| &**e).collect(),
        Expr::Return(expr) => expr.expr.iter().map(|e| &**e).collect(),
        Expr::Break(expr) => expr.expr.iter().map(|e| &**e).collect(),
        Expr::Yield(expr) => expr.expr.iter().map(|e| &**e).collect(),
        _ => Vec::new(),
    }
}

/// The branches of a `tokio::select!`.
struct Select {
    branches: Vec<Branch>,
    /// The `else` handler.
    fallback: Option<Expr>,
}

struct Branch {
    future: Expr,
    condition: Option<Expr>,
    handler: Expr,
}

impl Parse for Select {
    fn parse(input: ParseStream<'_>) -> syn::Result<Self> {
        let mut branches = Vec::new();
        let mut fallback = None;
        if input.peek(syn::Ident) && input.peek2(syn::Token![;]) {
            input.parse::<Ident>()?;
            input.parse::<syn::Token![;]>()?;
        }
        while !input.is_empty() {
            if input.peek(syn::Token![else]) {
                input.parse::<syn::Token![else]>()?;
                input.parse::<syn::Token![=>]>()?;
                fallback = Some(input.parse()?);
            } else {
                Pat::parse_multi_with_leading_vert(input)?;
                input.parse::<syn::Token![=]>()?;
                let future = input.parse()?;
                let mut condition = None;
                if input.peek(syn::Token![,]) {
                    input.parse::<syn::Token![,]>()?;
                    input.parse::<syn::Token![if]>()?;
                    condition = Some(input.parse()?);
                }
                input.parse::<syn::Token![=>]>()?;
                // A block handler needs no comma after it, and an expression
                // parser would read the next pattern as its arguments.
                let handler = if input.peek(syn::token::Brace) {
                    Expr::Block(syn::ExprBlock {
                        attrs: Vec::new(),
                        label: None,
                        block: input.parse()?,
                    })
                } else {
                    input.parse()?
                };
                branches.push(Branch {
                    future,
                    condition,
                    handler,
                });
            }
            if input.peek(syn::Token![,]) {
                input.parse::<syn::Token![,]>()?;
            }
        }
        Ok(Self { branches, fallback })
    }
}
