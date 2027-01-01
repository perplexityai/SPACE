#![feature(rustc_private)]

extern crate rustc_errors;
extern crate rustc_hir;
extern crate rustc_middle;
extern crate rustc_span;

use rustc_hir::{Expr, ExprKind, Node};
use rustc_lint::{LateContext, LateLintPass, LintContext};
use rustc_middle::ty::{self, Ty, TyCtxt};
use rustc_span::{ExpnKind, Span};

dylint_linting::declare_late_lint! {
    pub DROPPED_MUST_FINISH,
    Warn,
    "a future that must finish is put where it can be dropped unfinished"
}

/// Whether a value of `ty` owns a `MustFinish`: directly, in a field, in a
/// tuple, in a `Box` or behind an `impl Future` return.
fn holds<'tcx>(tcx: TyCtxt<'tcx>, ty: Ty<'tcx>, seen: &mut Vec<Ty<'tcx>>) -> bool {
    if seen.contains(&ty) {
        return false;
    }
    seen.push(ty);
    match ty.kind() {
        // A box holds its value behind a raw pointer, which no field walk
        // follows. `Box::pin` is how a future is usually put somewhere else.
        ty::Adt(adt, args) if adt.is_box() => holds(tcx, args.type_at(0), seen),
        ty::Adt(adt, args) => {
            (tcx.item_name(adt.did()).as_str() == "MustFinish"
                && tcx.crate_name(adt.did().krate).as_str() == "pplx_space_must_finish")
                || adt.all_fields().any(|f| {
                    let field = f.ty(tcx, args).skip_norm_wip();
                    holds(tcx, field, seen)
                })
        }
        ty::Tuple(tys) => tys.iter().any(|t| holds(tcx, t, seen)),
        // An `impl Future` return names no fields; its hidden type has them.
        ty::Alias(_, alias) if let ty::Opaque { def_id } = alias.kind => {
            let hidden = tcx.type_of(def_id).instantiate(tcx, alias.args);
            holds(tcx, hidden.skip_norm_wip(), seen)
        }
        _ => false,
    }
}

fn in_select(span: Span) -> bool {
    span.macro_backtrace()
        .any(|e| matches!(e.kind, ExpnKind::Macro(_, name) if name.as_str().ends_with("select")))
}

impl<'tcx> LateLintPass<'tcx> for DroppedMustFinish {
    fn check_expr(&mut self, cx: &LateContext<'tcx>, expr: &'tcx Expr<'tcx>) {
        let tcx = cx.tcx;
        let guarded = |e: &Expr<'tcx>| holds(tcx, cx.typeck_results().expr_ty(e), &mut Vec::new());
        let report = |span: Span, how: &'static str| {
            cx.opt_span_lint(
                DROPPED_MUST_FINISH,
                Some(span),
                rustc_errors::DiagDecorator(|diag| {
                    diag.primary_message(format!("a future that must finish is given to {how}"));
                }),
            );
        };
        if let ExprKind::Call(callee, args) = expr.kind
            && let ExprKind::Path(ref path) = callee.kind
            && let Some(did) = cx.qpath_res(path, callee.hir_id).opt_def_id()
        {
            let krate = tcx.crate_name(did.krate);
            let name = tcx.item_name(did);
            match (krate.as_str(), name.as_str()) {
                ("tokio", "timeout" | "timeout_at") if args.len() == 2 && guarded(&args[1]) => {
                    report(args[1].span, "a timeout")
                }
                ("core", "drop") if args.len() == 1 && guarded(&args[0]) => {
                    report(args[0].span, "drop")
                }
                _ => {}
            }
        }
        // A branch of `select!` is an expression the caller wrote, directly
        // inside the expansion of the macro.
        if !expr.span.from_expansion()
            && let Node::Expr(parent) = tcx.parent_hir_node(expr.hir_id)
            && in_select(parent.span)
            && guarded(expr)
        {
            report(expr.span, "select!");
        }
    }
}
