"""Fail if a module's Terraform files declare a provider or backend block.

Arguments are the runfiles keys of the files to scan. A file that cannot be
resolved or read fails the test instead of passing as clean.
"""

import re
import sys

from python.runfiles import runfiles

_BLOCK = re.compile(r'^[ \t]*(provider|backend)[ \t]*"', re.MULTILINE)


def main(keys: list[str]) -> int:
    if not keys:
        print("no Terraform files to scan", file=sys.stderr)
        return 1
    files = runfiles.Create()
    found = []
    for key in keys:
        path = files.Rlocation(key)
        if path is None:
            print(f"cannot resolve runfile {key}", file=sys.stderr)
            return 1
        with open(path, encoding="utf-8") as f:
            text = f.read()
        for match in _BLOCK.finditer(text):
            line = text.count("\n", 0, match.start()) + 1
            found.append(f"{key}:{line}: {match.group(1)} block")
    if found:
        print("\n".join(found), file=sys.stderr)
        print(
            "the module must not declare a provider or backend block", file=sys.stderr
        )
        return 1
    print(f"scanned {len(keys)} file(s): no provider or backend block")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
