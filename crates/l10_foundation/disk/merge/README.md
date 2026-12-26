# pplx-space-disk-merge

A sandbox disk is a list of layers. Each seal adds one, so the list grows. A merge writes several neighbor layers again as one layer and makes the list shorter.

This crate is for the logic of that merge. Today it holds one part: `pick_run`, which picks the layers to merge. It is a pure function. It reads no file and no record.

## Input and output

`pick_run` takes the list of layers, oldest first, and the settings. For each layer it needs the id, the size of the layer's file in bytes, and whether the layer holds a point. A layer holds a point when a checkpoint of the sandbox names it, so that a rollback can cut the list back to that layer; a merge leaves such a layer as it is. It returns the ids of the picked run, oldest first, with the position of the first one, or nothing.

| Setting | Default | Meaning |
|---|---|---|
| `start_above` | 64 | A list of this many layers or fewer is left as it is. |
| `size_factor` | 4 | The limit of the size rule. It is at least 1. |
| `size_rule_off_from` | 200 | A list of this many layers or more is picked without the size rule. It is above `start_above`. |

## Rules

- R1. A run is 2 or more neighbors in the list. It never holds the newest layer. It never holds a layer that holds a point.
- R2. A list of `start_above` layers or fewer gives no run.
- R3. Below `size_rule_off_from` layers, the size rule is on. A run starts at its newest layer and grows toward older layers. The next older layer joins only if R1 allows it and its size is at most `size_factor` times the sum of the sizes already in the run. The run with the most layers wins. On a tie, the smaller sum of sizes wins, then the newer run. So a large old layer is not written again for each small layer above it.
- R4. From `size_rule_off_from` layers on, the size rule is off. The longest run that R1 allows wins. Ties go as in R3.
- R5. If no run of 2 or more layers exists, there is no run.

A list of more than 255 layers, an id that is in the list twice, and bad settings are errors.

## Not done yet

- It does not merge: no layer is read or written.
- Nothing calls it.
- It does not decide when to run, and it keeps no state.
