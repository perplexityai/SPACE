"""Package the Kind releases without following checkout-only subchart links."""

load("//bazel/helm:helm_chart.bzl", "space_helm_packaged_chart")

def kind_charts(name):
    """Declare one archive per chart and attach library archives as inputs.

    Args:
      name: Filegroup containing the application chart archives.
    """
    libraries = ["space-kind-telemetry", "space-node-service"]
    packages = []
    for chart_yaml in native.glob(["infra/space/kind/charts/space-*/Chart.yaml"]):
        directory = chart_yaml.rsplit("/", 1)[0]
        chart = directory.split("/")[-1]
        package = name + "_" + chart
        space_helm_packaged_chart(
            name = package,
            chart_yaml = chart_yaml,
            srcs = native.glob([directory + "/**"], exclude = [directory + "/charts/**"]),
            deps = [
                ":" + name + "_" + library
                for library in libraries
                if native.glob([directory + "/charts/" + library + "/Chart.yaml"], allow_empty = True)
            ],
            out = "kind-charts/" + chart + ".tgz",
        )
        if chart not in libraries:
            packages.append(":" + package)
    native.filegroup(
        name = name,
        srcs = packages,
        visibility = ["//bazel/systemtest:__subpackages__"],
    )
