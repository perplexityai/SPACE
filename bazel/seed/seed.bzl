"""Platform selects shared by the seed rootfs, image and test packages."""

LINUX_SEED_COMPATIBLE = select({
    Label("//bazel/core:linux_x86_64"): [],
    Label("//bazel/core:linux_aarch64"): [],
    "//conditions:default": [Label("@platforms//:incompatible")],
})

SEED_ARCH = select({
    Label("//bazel/core:linux_aarch64"): "arm64",
    Label("//bazel/core:linux_x86_64"): "amd64",
})

SEED_ARCH_FLAG = select({
    Label("//bazel/core:linux_aarch64"): ["arm64"],
    Label("//bazel/core:linux_x86_64"): ["amd64"],
})
