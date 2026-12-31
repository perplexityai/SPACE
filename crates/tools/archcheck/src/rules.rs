//! The rule interface and the registry every check runs from.

mod crate_names;
mod identity;
mod layers;
mod lex;
mod lint_suppressions;
mod pattern_ratchet;
mod ratchet;
mod test_early_return;
mod test_features;

pub(crate) use crate_names::CrateNames;
pub(crate) use layers::Layers;
pub(crate) use lint_suppressions::LintSuppressions;
pub(crate) use pattern_ratchet::PatternRatchet;
pub(crate) use ratchet::CountRule;
pub(crate) use test_early_return::TestEarlyReturn;
pub(crate) use test_features::TestFeatures;

use crate::{baseline::Baseline, config::RulesConfig, context::Context, finding::Finding};

/// A rule reads its `[rules.<name>]` table from `ctx.config` and names
/// itself, and the instance if it has several, in each [`Finding`] it returns.
/// A rule whose baseline tables cap a count per file implements
/// [`ratchet::CountRule`] instead.
pub trait Rule {
    fn check(&self, ctx: &Context) -> Vec<Finding>;

    /// Behaviours this context cannot check, as one line per reason, such as
    /// `pattern_ratchet.<instance>.no_new_entries and … skipped (…)`. For a
    /// base branch's copy that is not TOML at all, [`crate::skipped`] reports
    /// one line naming every rule's [`Rule::base_comparisons`] instead, and
    /// calls this only when no rule returns any.
    fn skipped(&self, _ctx: &Context) -> Vec<String> {
        Vec::new()
    }

    /// The behaviours that compare with the base branch's copy, one phrase
    /// per table, such as `pattern_ratchet.<instance>.no_new_entries and
    /// pattern_ratchet.<instance>.no_raised_caps`.
    fn base_comparisons(&self, _ctx: &Context) -> Vec<String> {
        Vec::new()
    }

    /// The baseline tables `config` gives this rule, by the name
    /// `--write-baseline=<table>` takes. A table no rule names is a
    /// configuration error.
    fn tables(&self, _config: &RulesConfig) -> Vec<String> {
        Vec::new()
    }

    /// The `<rule>` this rule's baseline tables are named for, if it has any:
    /// [`Baseline::load_base`] must read them from the base branch's copy.
    fn baseline_rule(&self) -> Option<&'static str> {
        None
    }

    /// Lines like [`Rule::skipped`]'s for inputs other than the base
    /// branch's baseline, such as `--base-architecture`, which
    /// [`crate::skipped`] reports however that baseline reads. `skipped`
    /// does not repeat them.
    fn other_skips(&self, _ctx: &Context) -> Vec<String> {
        Vec::new()
    }

    /// Fills this rule's tables for `--write-baseline` from the entries in
    /// `ctx.baseline`, and returns each violation it did not add. It never
    /// adds an entry, and a table of a rule with instances that `ctx.baseline`
    /// lacks is not created. Rules without a baseline keep the default.
    fn update_baseline(&self, _ctx: &Context, _baseline: &mut Baseline) -> Vec<NotAdded> {
        Vec::new()
    }
}

/// A violation [`Rule::update_baseline`] found without an entry and did not
/// add.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NotAdded {
    /// The table it is missing from, as `--write-baseline=<table>` names it.
    pub table: String,
    /// The entry it would need, its file's path and current count, to add by
    /// hand; `None` where the table takes no hand-added entry, as for
    /// `crate_names`, whose `no_new` would fail one.
    pub entry: Option<(String, usize)>,
    /// `not added: …`, with what to do instead.
    pub line: String,
}

/// Every rule's baseline tables, in reporting order.
pub fn tables(config: &RulesConfig) -> Vec<String> {
    registered()
        .iter()
        .flat_map(|rule| rule.tables(config))
        .collect()
}

/// Every rule, in reporting order. Register a new rule here.
pub fn registered() -> Vec<Box<dyn Rule>> {
    vec![
        Box::new(PatternRatchet),
        Box::new(CrateNames),
        Box::new(Layers),
        Box::new(TestFeatures),
        Box::new(LintSuppressions),
        Box::new(TestEarlyReturn),
    ]
}
