use uuid::Uuid;

use super::{Seeded, layer, list, short_lists, with_points};
use crate::pick::{Layer, MappingsStart, PickError, Run, Settings, Start, gains_enough, pick_run};

/// Layers of one size with these mappings, oldest first.
fn mapped(mappings: &[u64]) -> Vec<Layer> {
    mappings
        .iter()
        .enumerate()
        .map(|(position, &mappings)| Layer {
            mappings,
            ..layer(position, 1)
        })
        .collect()
}

fn by_mappings(start_above: u64) -> Settings {
    Settings {
        mappings: Some(MappingsStart {
            start_above,
            least_gain_per_cent: 30,
        }),
        ..Settings::default()
    }
}

/// The first position, the length, the mappings and the start of the run.
fn picked(layers: &[Layer], settings: &Settings) -> Option<(usize, usize, u64, Start)> {
    pick_run(layers, settings)
        .expect("valid input")
        .map(|run| (run.first, run.ids.len(), run.mappings, run.by))
}

#[test]
fn a_short_list_with_many_mappings_gives_the_run_with_the_most() {
    let layers = with_points(mapped(&[5, 5, 0, 50, 50, 0, 1, 1, 1, 900]), &[2, 5]);
    // The size rule is off: these sizes would not matter either.
    assert_eq!(
        picked(&layers, &by_mappings(100)),
        Some((3, 2, 100, Start::Mappings))
    );
    let mut large_bottom = mapped(&[1, 1, 1]);
    large_bottom[0].size = u64::MAX;
    assert_eq!(
        picked(&large_bottom, &by_mappings(2)),
        Some((0, 2, 2, Start::Mappings))
    );
}

#[test]
fn a_tie_of_mappings_goes_to_more_layers_then_to_the_newer_run() {
    let more_layers = with_points(mapped(&[2, 2, 2, 0, 3, 3, 0]), &[3]);
    assert_eq!(
        picked(&more_layers, &by_mappings(1)),
        Some((0, 3, 6, Start::Mappings))
    );
    let equal = with_points(mapped(&[3, 3, 0, 3, 3, 0]), &[2]);
    assert_eq!(
        picked(&equal, &by_mappings(1)),
        Some((3, 2, 6, Start::Mappings))
    );
}

#[test]
fn the_start_is_above_the_sum_and_off_by_default() {
    let layers = mapped(&[40, 40, 20]);
    assert_eq!(picked(&layers, &by_mappings(100)), None);
    assert_eq!(
        picked(&layers, &by_mappings(99)),
        Some((0, 2, 80, Start::Mappings))
    );
    assert_eq!(picked(&layers, &Settings::default()), None);
    assert_eq!(Settings::default().mappings, None);
}

#[test]
fn the_count_rule_comes_first() {
    let layers = mapped(&[1, 1, 9, 9, 0]);
    let settings = Settings {
        start_above: 2,
        mappings: by_mappings(1).mappings,
        ..short_lists()
    };
    let without = Settings {
        mappings: None,
        ..settings
    };
    assert_eq!(picked(&layers, &settings), picked(&layers, &without));
    assert_eq!(picked(&layers, &settings), Some((0, 4, 20, Start::Layers)));
}

#[test]
fn an_unproven_layer_ends_a_run_in_both_starts() {
    let mut layers = list([1; 6]);
    layers[2].unproven = true;
    assert_eq!(
        pick_run(&layers, &short_lists()),
        Ok(Some(Run {
            first: 3,
            ids: layers[3..5].iter().map(|layer| layer.id).collect(),
            mappings: 0,
            by: Start::Layers,
        }))
    );
    let mut layers = mapped(&[9, 9, 9, 1, 1, 1]);
    layers[1].unproven = true;
    assert_eq!(
        picked(&layers, &by_mappings(1)),
        Some((2, 3, 11, Start::Mappings))
    );
}

#[test]
fn a_gain_out_of_range_is_refused() {
    let with = |per_cent| Settings {
        mappings: Some(MappingsStart {
            start_above: 1,
            least_gain_per_cent: per_cent,
        }),
        ..Settings::default()
    };
    for per_cent in [0, 101, u8::MAX] {
        let error = PickError::GainOutOfRange { per_cent };
        assert_eq!(with(per_cent).check(), Err(error.clone()));
        assert_eq!(pick_run(&[], &with(per_cent)), Err(error));
    }
    for per_cent in [1, 100] {
        assert_eq!(with(per_cent).check(), Ok(()));
    }
    assert_eq!(
        PickError::GainOutOfRange { per_cent: 101 }.to_string(),
        "least_gain_per_cent 101 must be from 1 to 100"
    );
}

#[test]
fn mappings_past_u64_are_refused_always() {
    for settings in [Settings::default(), by_mappings(1), short_lists()] {
        let fits = mapped(&[u64::MAX - 2, 1, 1]);
        pick_run(&fits, &settings).expect("a sum that fits");
        for over in [
            &[u64::MAX - 2, 2, 1][..],
            &[0, 0, u64::MAX, 1],
            &[u64::MAX; 255],
        ] {
            assert_eq!(
                pick_run(&mapped(over), &settings),
                Err(PickError::MappingsOverflow)
            );
        }
    }
    let all = picked(&mapped(&[u64::MAX, 0, 0]), &by_mappings(u64::MAX - 1));
    assert_eq!(all, Some((0, 2, u64::MAX, Start::Mappings)));
    assert_eq!(
        PickError::MappingsOverflow.to_string(),
        "the mappings of the list sum to more than a u64 holds"
    );
}

#[test]
fn gains_enough_at_the_edges() {
    assert!(gains_enough(0, 0, 30));
    assert!(!gains_enough(0, 1, 30));
    // 30 per cent less than 100 is 70.
    assert!(gains_enough(100, 69, 30));
    assert!(gains_enough(100, 70, 30));
    assert!(!gains_enough(100, 71, 30));
    assert!(!gains_enough(100, 100, 30));
    assert!(gains_enough(100, 99, 1));
    assert!(!gains_enough(100, 100, 1));
    // No rounding: 1 per cent less than 101 is 99.99.
    assert!(gains_enough(101, 99, 1));
    assert!(!gains_enough(101, 100, 1));
    assert!(gains_enough(100, 0, 100));
    assert!(!gains_enough(100, 1, 100));
    assert!(gains_enough(u64::MAX, 0, 100));
    assert!(!gains_enough(u64::MAX, 1, 100));
    assert!(!gains_enough(u64::MAX, u64::MAX, 1));
    // u64::MAX is 3 mod 4 and 15 mod 100.
    let most = (u128::from(u64::MAX) * 99 / 100) as u64;
    assert!(gains_enough(u64::MAX, most, 1));
    assert!(!gains_enough(u64::MAX, most + 1, 1));
}

/// Every run of 2 or more neighbors that holds no barrier, as
/// (mappings, count, first).
fn allowed_runs(layers: &[Layer]) -> Vec<(u128, usize, usize)> {
    let mut runs = Vec::new();
    for first in 0..layers.len() {
        // The newest layer ends no run.
        for last in first + 1..layers.len() - 1 {
            let run = &layers[first..=last];
            if run.iter().all(|l| !l.holds_point && !l.unproven) {
                let mappings = run.iter().map(|l| u128::from(l.mappings)).sum();
                runs.push((mappings, run.len(), first));
            }
        }
    }
    runs
}

#[test]
fn random_short_lists_agree_with_the_plain_search_by_mappings() {
    let (mut picks, mut below, mut ties) = (0, 0, 0);
    for seed in 0..4_000_u64 {
        let mut random = Seeded(seed);
        let count = 2 + random.below(63) as usize;
        let barriers_in_100 = [0, 3, 15, 60][random.below(4) as usize];
        // Few different values make ties.
        let values = [2, 4, 1_000, 1 << 40][random.below(4) as usize];
        let layers: Vec<Layer> = (0..count)
            .map(|position| Layer {
                mappings: random.below(values),
                holds_point: random.below(100) < barriers_in_100,
                unproven: random.below(100) < barriers_in_100,
                ..layer(position, random.size())
            })
            .collect();
        let total: u64 = layers.iter().map(|l| l.mappings).sum();
        let start_above = match random.below(4) {
            0 => total,
            1 => total.saturating_sub(1),
            _ => random.below(total + 1),
        };
        let settings = by_mappings(start_above);
        let context = format!("seed {seed}, {count} layers, start above {start_above}");

        let answer = pick_run(&layers, &settings).expect(&context);
        if total <= start_above {
            below += 1;
            assert_eq!(answer, None, "{context}");
            continue;
        }
        let runs = allowed_runs(&layers);
        let best = runs.iter().max().copied();
        if let Some(best) = best {
            ties += usize::from(runs.iter().filter(|run| run.0 == best.0).count() > 1);
        }
        assert_eq!(
            answer
                .as_ref()
                .map(|run| (u128::from(run.mappings), run.ids.len(), run.first)),
            best,
            "{context}"
        );
        if let Some(run) = answer {
            picks += 1;
            assert_eq!(run.by, Start::Mappings, "{context}");
            let end = run.first + run.ids.len();
            assert!(end < count, "holds the newest layer: {context}");
            let taken = &layers[run.first..end];
            assert!(
                taken.iter().all(|l| !l.holds_point && !l.unproven),
                "holds a barrier: {context}"
            );
            let ids: Vec<Uuid> = taken.iter().map(|l| l.id).collect();
            assert_eq!(run.ids, ids, "{context}");
        }
    }
    assert!(
        picks > 1000 && below > 500 && ties > 200,
        "{picks} {below} {ties}"
    );
}

#[test]
fn a_list_above_the_count_gives_the_same_run_with_the_setting() {
    let mut picks = 0;
    for seed in 0..1_000_u64 {
        let mut random = Seeded(seed);
        let layers: Vec<Layer> = random
            .layers()
            .into_iter()
            .map(|l| Layer {
                mappings: random.below(1_000),
                ..l
            })
            .collect();
        if layers.len() <= Settings::default().start_above {
            continue;
        }
        let with = pick_run(&layers, &by_mappings(0)).expect("valid input");
        let without = pick_run(&layers, &Settings::default()).expect("valid input");
        assert_eq!(with, without, "seed {seed}");
        picks += usize::from(with.is_some_and(|run| run.by == Start::Layers));
    }
    assert!(picks > 100, "{picks}");
}
