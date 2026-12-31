//! Tests of a merge. `model` holds lists of layers in memory and checks each merge against a
//! plain array of sectors; it makes the file of each new layer with the copy step. `cases`
//! has the fixed cases of the plan and its refusals, and `copy_cases` those of the copy step.
//! `random` runs the model with steps from a seeded generator. `files` has the file in
//! memory that the copy step reads and writes in these tests. `run_cases` has the tests of the
//! load of a run from the files of its layers and of the merge of its data, and `write_cases`
//! those of the writer of the merged layer.

mod cases;
mod copy_cases;
mod files;
mod model;
mod random;
mod run_cases;
mod write_cases;
