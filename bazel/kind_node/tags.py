"""Write content-addressed tags for the two Kind host tarballs."""

import json
import sys
from pathlib import Path


def tag(image: Path, output: Path, name: str) -> None:
    (manifest,) = json.loads((image / "index.json").read_bytes())["manifests"]
    digest = manifest["digest"].removeprefix("sha256:")
    output.write_text(f"{name}:{digest}\n")


if __name__ == "__main__":
    base, base_tag, node, node_tag = map(Path, sys.argv[1:])
    tag(base, base_tag, "space-kind-base")
    tag(node, node_tag, "space-kind-node")
