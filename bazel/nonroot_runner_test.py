"""Regression tests for privileged test selection against libtest names."""

import unittest

from bazel.nonroot_runner import check_inventory, privileged_patterns
from bazel.verify_suite_parity import check_privileged_owners


class InventoryTest(unittest.TestCase):
    def test_each_clause_must_match_even_when_another_still_matches(self):
        expression = """(package(example) and test(=backend::tests::publish))
or (package(example) and test(/^backend::tests::/))
or (package(other) and test(=elsewhere))"""
        patterns = privileged_patterns(expression, "example", "example")
        with self.assertRaisesRegex(ValueError, "publish.*matches no compiled"):
            check_inventory("example", patterns, ["backend::tests::renamed"])
        check_inventory("example", patterns, ["backend::tests::publish"])

    def test_wrapper_must_select_exactly_the_privileged_cases(self):
        patterns = privileged_patterns(
            "(package(example) and test(=tests::root))", "example", "example"
        )
        tests = ["tests::root", "tests::not_root"]
        for filters in [["root"], ["stale"]]:
            with self.assertRaisesRegex(ValueError, "differ from nextest"):
                check_inventory("example", patterns, tests, filters)
        check_inventory("example", patterns, tests, ["tests::root"])

    def test_whole_binary_needs_its_own_target_not_just_its_package(self):
        binary = "example::probe"
        expression = f"binary_id({binary})"
        targets = {"//example:unit_test"}
        with self.assertRaisesRegex(AssertionError, "integration_probe"):
            check_privileged_owners(
                expression, {"example": "example"}, {binary}, targets
            )
        targets.add("//example:integration_probe")
        check_privileged_owners(expression, {"example": "example"}, {binary}, targets)


if __name__ == "__main__":
    unittest.main()
