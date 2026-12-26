use uuid::Uuid;

use super::{Layer, MAX_LAYERS, PickError, Run, Settings, Start, pick_run};

mod mappings;

const MIB: u64 = 1 << 20;
const GIB: u64 = 1 << 30;

fn layer(position: usize, size: u64) -> Layer {
    Layer {
        id: Uuid::from_u128(position as u128 + 1),
        size,
        mappings: 0,
        holds_point: false,
        unproven: false,
    }
}

fn list(sizes: impl IntoIterator<Item = u64>) -> Vec<Layer> {
    sizes
        .into_iter()
        .enumerate()
        .map(|(position, size)| layer(position, size))
        .collect()
}

fn same_size(count: usize) -> Vec<Layer> {
    list(std::iter::repeat_n(10 * MIB, count))
}

fn with_points(mut layers: Vec<Layer>, positions: &[usize]) -> Vec<Layer> {
    for &position in positions {
        layers[position].holds_point = true;
    }
    layers
}

/// The first position and the length of the picked run.
fn span(layers: &[Layer], settings: &Settings) -> Option<(usize, usize)> {
    pick_run(layers, settings)
        .expect("valid input")
        .map(|run| (run.first, run.ids.len()))
}

fn default_span(layers: &[Layer]) -> Option<(usize, usize)> {
    span(layers, &Settings::default())
}

/// Settings that start at 3 layers, for short hand-made lists.
fn short_lists() -> Settings {
    Settings {
        start_above: 2,
        size_factor: 4,
        size_rule_off_from: 200,
        mappings: None,
    }
}

#[test]
fn defaults_are_valid() {
    assert_eq!(
        Settings::default(),
        Settings {
            start_above: 64,
            size_factor: 4,
            size_rule_off_from: 200,
            mappings: None,
        }
    );
    assert_eq!(Settings::default().check(), Ok(()));
}

#[test]
fn a_run_holds_the_ids_oldest_first() {
    let layers = list([MIB; 4]);
    assert_eq!(
        pick_run(&layers, &short_lists()),
        Ok(Some(Run {
            first: 0,
            ids: layers[..3].iter().map(|layer| layer.id).collect(),
            mappings: 0,
            by: Start::Layers,
        }))
    );
}

#[test]
fn lists_around_the_two_limits() {
    assert_eq!(default_span(&same_size(64)), None);
    assert_eq!(default_span(&same_size(65)), Some((0, 64)));
    assert_eq!(default_span(&same_size(199)), Some((0, 198)));
    assert_eq!(default_span(&same_size(200)), Some((0, 199)));
    assert_eq!(default_span(&same_size(255)), Some((0, 254)));
}

#[test]
fn a_large_bottom_layer_is_taken_only_without_the_size_rule() {
    let over = |small: usize| list(std::iter::once(512 * GIB).chain(vec![10 * MIB; small]));
    // 100 small layers: the newest stays out, the bottom is too large.
    assert_eq!(default_span(&over(100)), Some((1, 99)));
    assert_eq!(default_span(&over(198)), Some((1, 197)));
    assert_eq!(default_span(&over(199)), Some((0, 199)));
    // A point right above the bottom keeps it out from 200 layers on too.
    assert_eq!(default_span(&with_points(over(199), &[1])), Some((2, 197)));
}

#[test]
fn a_layer_of_exactly_the_factor_joins() {
    let settings = short_lists();
    assert_eq!(span(&list([8, 1, 1, 1]), &settings), Some((0, 3)));
    assert_eq!(span(&list([9, 1, 1, 1]), &settings), Some((1, 2)));
}

#[test]
fn the_longer_run_wins() {
    let layers = with_points(list([MIB; 8]), &[2]);
    assert_eq!(span(&layers, &short_lists()), Some((3, 4)));
}

#[test]
fn a_tie_goes_to_the_smaller_sum_then_to_the_newer_run() {
    let settings = short_lists();
    let smaller_is_older = with_points(list([1, 1, 0, 2, 2, 0]), &[2]);
    assert_eq!(span(&smaller_is_older, &settings), Some((0, 2)));
    let equal = with_points(list([1, 1, 0, 1, 1, 0]), &[2]);
    assert_eq!(span(&equal, &settings), Some((3, 2)));
}

#[test]
fn points_next_to_each_other() {
    let layers = with_points(same_size(100), &[40, 41, 42]);
    assert_eq!(default_span(&layers), Some((43, 56)));
}

#[test]
fn a_point_on_every_second_layer_leaves_nothing() {
    for count in [65, 199, 200, 255] {
        let points: Vec<usize> = (0..count).step_by(2).collect();
        assert_eq!(default_span(&with_points(same_size(count), &points)), None);
    }
}

#[test]
fn sizes_of_zero() {
    let settings = short_lists();
    assert_eq!(span(&list([0; 5]), &settings), Some((0, 4)));
    // Nothing above zero joins a run whose sum is zero.
    assert_eq!(span(&list([1, 0, 0, 0]), &settings), Some((1, 2)));
    assert_eq!(span(&list([1, 0, 0]), &settings), None);
}

#[test]
fn huge_sizes_and_factors_saturate() {
    let settings = Settings {
        size_factor: u64::MAX,
        ..short_lists()
    };
    assert_eq!(span(&list([u64::MAX; 5]), &settings), Some((0, 4)));
}

#[test]
fn the_smaller_sum_wins_a_tie_above_the_top_of_u64() {
    const H: u64 = 1 << 63;
    // The sums are 2^64 and 2^64 + 2, and the older run has the smaller one.
    let layers = with_points(list([H, H, 0, H + 1, H + 1, 0]), &[2]);
    assert_eq!(span(&layers, &short_lists()), Some((0, 2)));
}

#[test]
fn a_factor_times_a_sum_past_u128_does_not_wrap() {
    const H: u64 = 1 << 63;
    // The four layers of H sum to 2^65, and 2^63 times that is 2^128.
    let settings = Settings {
        size_factor: H,
        ..short_lists()
    };
    assert_eq!(span(&list([1, H, H, H, H, 0]), &settings), Some((0, 5)));
}

#[test]
fn the_newest_layer_and_short_lists() {
    let settings = Settings {
        start_above: 0,
        ..Settings::default()
    };
    assert_eq!(pick_run(&[], &settings), Ok(None));
    assert_eq!(pick_run(&list([1]), &settings), Ok(None));
    assert_eq!(pick_run(&list([1, 1]), &settings), Ok(None));
    assert_eq!(span(&list([1, 1, 1]), &settings), Some((0, 2)));
}

#[test]
fn errors() {
    let settings = Settings::default();
    assert_eq!(MAX_LAYERS, 255);
    assert_eq!(
        pick_run(&same_size(256), &settings),
        Err(PickError::TooManyLayers { count: 256 })
    );

    let mut twice = same_size(3);
    twice[2].id = twice[0].id;
    assert_eq!(
        pick_run(&twice, &settings),
        Err(PickError::DuplicateId { id: twice[0].id })
    );

    let no_factor = Settings {
        size_factor: 0,
        ..settings
    };
    assert_eq!(pick_run(&[], &no_factor), Err(PickError::SizeFactorZero));

    for start_above in [200, 201] {
        let crossed = Settings {
            start_above,
            ..settings
        };
        assert_eq!(
            pick_run(&[], &crossed),
            Err(PickError::StartNotBelowSizeRuleOff {
                start_above,
                size_rule_off_from: 200,
            })
        );
    }
}

#[test]
fn each_error_says_what_was_wrong() {
    let cases = [
        (
            PickError::TooManyLayers { count: 256 },
            "256 layers, and a list holds at most 255",
        ),
        (
            PickError::DuplicateId {
                id: Uuid::from_u128(7),
            },
            "layer 00000000-0000-0000-0000-000000000007 is in the list twice",
        ),
        (PickError::SizeFactorZero, "size_factor must be at least 1"),
        (
            PickError::StartNotBelowSizeRuleOff {
                start_above: 201,
                size_rule_off_from: 200,
            },
            "start_above 201 must be below size_rule_off_from 200",
        ),
    ];
    for (error, text) in cases {
        assert_eq!(error.to_string(), text);
    }
}

/// SplitMix64, so that a printed seed gives the same list again.
struct Seeded(u64);

impl Seeded {
    fn below(&mut self, bound: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (mixed ^ (mixed >> 31)) % bound
    }

    /// 0 to 512 GiB, most of them small.
    fn size(&mut self) -> u64 {
        let bits = self.below(40);
        self.below((1 << bits) + 1)
    }

    /// 0 to 255 layers, half of them above the default start.
    fn layers(&mut self) -> Vec<Layer> {
        let count = if self.below(2) == 0 {
            self.below(256)
        } else {
            65 + self.below(191)
        };
        let points_in_100 = [0, 2, 12, 50][self.below(4) as usize];
        let one_size = (self.below(8) == 0).then(|| self.size());
        (0..count as usize)
            .map(|position| Layer {
                holds_point: self.below(100) < points_in_100,
                ..layer(position, one_size.unwrap_or_else(|| self.size()))
            })
            .collect()
    }
}

/// Whether the layers from `first` to `last` are a run, checked from the rules.
fn is_run(layers: &[Layer], settings: &Settings, first: usize, last: usize) -> bool {
    let neighbors = first < last && last + 1 < layers.len();
    if !neighbors || layers[first..=last].iter().any(|layer| layer.holds_point) {
        return false;
    }
    if layers.len() >= settings.size_rule_off_from {
        return true;
    }
    // From the newest layer of the run downward, with the sum of those above.
    let mut above = u128::from(layers[last].size);
    layers[first..last].iter().rev().all(|older| {
        let fits = u128::from(older.size) <= u128::from(settings.size_factor) * above;
        above += u128::from(older.size);
        fits
    })
}

/// The slow answer: try every pair of ends and keep the best one.
fn reference(layers: &[Layer], settings: &Settings) -> Option<(usize, usize)> {
    if layers.len() <= settings.start_above {
        return None;
    }
    let mut runs = Vec::new();
    for first in 0..layers.len() {
        for last in first..layers.len() {
            if is_run(layers, settings, first, last) {
                let sum: u128 = layers[first..=last]
                    .iter()
                    .map(|layer| u128::from(layer.size))
                    .sum();
                runs.push((last - first + 1, sum, first));
            }
        }
    }
    // Most layers, then the smaller sum, then the newer run.
    runs.sort_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)).then(b.2.cmp(&a.2)));
    runs.first().map(|&(count, _, first)| (first, count))
}

#[test]
fn random_lists_agree_with_the_rules_and_the_slow_search() {
    // Runs picked with the size rule on, and with it off.
    let mut picked = [0_u32; 2];
    for seed in 0..2_000_u64 {
        let mut random = Seeded(seed);
        let layers = random.layers();
        let settings = if random.below(4) == 0 {
            let start_above = random.below(80) as usize;
            Settings {
                start_above,
                size_factor: 1 + random.below(8),
                size_rule_off_from: start_above + 1 + random.below(220) as usize,
                mappings: None,
            }
        } else {
            Settings::default()
        };
        let context = format!("seed {seed}, {} layers, {settings:?}", layers.len());

        let answer = pick_run(&layers, &settings).expect(&context);
        assert_eq!(
            pick_run(&layers, &settings).expect(&context),
            answer,
            "{context}"
        );
        if layers.len() <= settings.start_above {
            assert_eq!(answer, None, "{context}");
        }
        if let Some(run) = &answer {
            let end = run.first + run.ids.len();
            assert!(run.ids.len() >= 2, "{context}");
            assert!(end < layers.len(), "holds the newest layer: {context}");
            let taken = &layers[run.first..end];
            assert!(
                taken.iter().all(|layer| !layer.holds_point),
                "holds a point: {context}"
            );
            assert_eq!(
                run.ids,
                taken.iter().map(|layer| layer.id).collect::<Vec<_>>(),
                "{context}"
            );
            assert!(is_run(&layers, &settings, run.first, end - 1), "{context}");
            picked[usize::from(layers.len() >= settings.size_rule_off_from)] += 1;
        }
        assert_eq!(
            answer.map(|run| (run.first, run.ids.len())),
            reference(&layers, &settings),
            "{context}"
        );
    }
    assert!(picked.iter().all(|&count| count > 100), "{picked:?}");
}
