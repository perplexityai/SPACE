"""Deploy the verified artifacts of one Bazel Kind fixture."""

import os
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from deploy import (
    deploy,
    initialize,
    prepare_stack,
    shell,
    stage_seed,
    telemetry_settings,
    verify,
)


def main() -> None:
    # Never take a helper's local build fallback on the fixture path.
    for key in (
        "KUBECONFIG",
        "SPACE_KIND_PREBUILT_SEED_ROOTFS",
        "SPACE_KIND_PREBUILT_SEED_DEBUGFS",
        "SPACE_KIND_PREBUILT_SEED_E2FSCK",
        "SPACE_KIND_PREBUILT_TARBALLS_MANIFEST",
        "SPACE_SHIM_BIN",
    ):
        if not Path(os.environ[key]).is_file():
            raise ValueError(f"missing fixture input {key}")
    scratch = Path(os.environ["KUBECONFIG"]).parent
    os.environ.update(
        SPACE_SANDBOX_SSH_DIR=str(scratch / "ssh"),
        SPACE_SEED_OUTPUT_DIR=str(scratch / "seed"),
        KIND_CLUSTER=os.environ["SPACE_KIND_CLUSTER"],
        SPACE_KIND_API_URL="http://localhost:8080",
    )
    shell("check-disk-headroom.sh")
    telemetry = telemetry_settings()
    initialize()
    # The SSH key, seed staging, shim and internal certificates do not
    # depend on chart rendering or image import. Join them at their users.
    with ThreadPoolExecutor() as pool:
        tls = pool.submit(shell, "internal-rpc-tls.sh")
        shim = pool.submit(shell, "install-shim.sh")
        staged = pool.submit(stage_seed)
        groups = prepare_stack(scratch, telemetry)
        tls.result()
        shim.result()
        deploy(groups, staged)
    verify()


if __name__ == "__main__":
    main()
