"""Hermetic Bazel rules for SPACE OCI images and release artifacts."""

_PY_TOOLCHAIN = "@rules_python//python:toolchain_type"

def _py_interpreter(ctx):
    return ctx.toolchains[_PY_TOOLCHAIN].py3_runtime.interpreter

def _sha256_file_impl(ctx):
    out = ctx.outputs.out
    src = ctx.file.src
    py = _py_interpreter(ctx)
    script = (
        "import hashlib, pathlib, sys; " +
        "src, out, name = sys.argv[1], sys.argv[2], sys.argv[3]; " +
        "h = hashlib.sha256(); " +
        "f = open(src, 'rb'); " +
        "[h.update(chunk) for chunk in iter(lambda: f.read(65536), b'')]; " +
        "f.close(); " +
        "line = f'{h.hexdigest()}  {name}\\n' if name else f'{h.hexdigest()}\\n'; " +
        "pathlib.Path(out).write_text(line, encoding='utf-8')"
    )
    args = ctx.actions.args()
    args.add("-c", script)
    args.add(src)
    args.add(out)
    args.add(ctx.attr.filename)
    ctx.actions.run(
        executable = py,
        arguments = [args],
        inputs = [src],
        outputs = [out],
        mnemonic = "Sha256File",
        progress_message = "Computing SHA-256 for %{input}",
    )
    return [DefaultInfo(files = depset([out]))]

sha256_file = rule(
    implementation = _sha256_file_impl,
    attrs = {
        "filename": attr.string(
            default = "",
            doc = "Optional filename suffix formatted as '<hex>  <filename>'. When empty, emits '<hex>'.",
        ),
        "out": attr.output(mandatory = True),
        "src": attr.label(allow_single_file = True, mandatory = True),
    },
    toolchains = [_PY_TOOLCHAIN],
    doc = "Compute a hermetic SHA-256 digest file for a single input file.",
)

def _stamped_template_file_impl(ctx):
    out = ctx.outputs.out
    if not ctx.attr.stamped:
        content = ctx.attr.template
        for key, value in ctx.attr.default_substitutions.items():
            content = content.replace("{" + key + "}", value)
        ctx.actions.write(output = out, content = content)
        return [DefaultInfo(files = depset([out]))]

    py = _py_interpreter(ctx)
    script = (
        "import json, pathlib, sys; " +
        "info_path, out_path, template, defaults_json = sys.argv[1:5]; " +
        "vals = json.loads(defaults_json); " +
        "info = pathlib.Path(info_path); " +
        "lines = info.read_text(encoding='utf-8').splitlines() if info.exists() else []; " +
        "parsed = dict(line.split(' ', 1) for line in lines if ' ' in line); " +
        "vals.update({k: v for k, v in parsed.items() if k in vals and v}); " +
        "text = template; " +
        "[text := text.replace('{' + k + '}', v) for k, v in vals.items()]; " +
        "pathlib.Path(out_path).write_text(text, encoding='utf-8')"
    )
    args = ctx.actions.args()
    args.add("-c", script)
    args.add(ctx.info_file)
    args.add(out)
    args.add(ctx.attr.template)
    args.add(json.encode(ctx.attr.default_substitutions))
    ctx.actions.run(
        executable = py,
        arguments = [args],
        inputs = [ctx.info_file],
        outputs = [out],
        mnemonic = "StampedTemplateFile",
        progress_message = "Expanding stamped template %{output}",
    )
    return [DefaultInfo(files = depset([out]))]

stamped_template_file = rule(
    implementation = _stamped_template_file_impl,
    attrs = {
        "default_substitutions": attr.string_dict(
            mandatory = True,
            doc = "Map of workspace status key (without braces) to default value when unstamped.",
        ),
        "out": attr.output(mandatory = True),
        "stamped": attr.bool(
            default = False,
            doc = "Whether --stamp is active (pass via select on a stamp config_setting).",
        ),
        "template": attr.string(
            mandatory = True,
            doc = "Template text containing {KEY} placeholders.",
        ),
    },
    toolchains = [_PY_TOOLCHAIN],
    doc = "Write a text file substituting workspace status keys when stamped.",
)

def _guest_update_catalog_dir_impl(ctx):
    out_dir = ctx.actions.declare_directory(ctx.label.name)
    py = _py_interpreter(ctx)
    script = """
import pathlib, re, shutil, subprocess, sys, tempfile

(
    info_path,
    out_dir,
    spaced_bin,
    spaced_svc_bin,
    required_since_path,
    version,
    arch,
    agent_bundle_tool,
    install_agent_bundle_tool,
) = sys.argv[1:10]

out = pathlib.Path(out_dir)
out.mkdir(parents=True, exist_ok=True)

status = {}
info = pathlib.Path(info_path)
if info.exists():
    for line in info.read_text(encoding="utf-8").splitlines():
        if " " in line:
            k, v = line.split(" ", 1)
            status[k] = v.strip()

sha = status.get("STABLE_GIT_SHA", "unknown")
build_time = status.get("STABLE_BUILD_TIME", "")

if re.fullmatch(r"[0-9a-f]{40,64}", sha):
    if not build_time or build_time == "unknown":
        sys.exit("STABLE_BUILD_TIME must be set for stamped release builds")
    required_since = pathlib.Path(required_since_path).read_text(encoding="utf-8").strip()
    with tempfile.TemporaryDirectory() as stage_str:
        stage = pathlib.Path(stage_str)
        spaced_dir = stage / "opt/space/data/spaced"
        spaced_dir.mkdir(parents=True, exist_ok=True)
        shutil.copy2(spaced_bin, spaced_dir / "spaced")
        shutil.copy2(spaced_svc_bin, spaced_dir / "spaced-svc")
        (spaced_dir / "spaced").chmod(0o755)
        (spaced_dir / "spaced-svc").chmod(0o755)
        subprocess.run(
            [
                agent_bundle_tool,
                str(spaced_dir),
                "--revision",
                sha,
                "--built-at",
                build_time,
                "--version",
                version,
                "--guest-update-required-since",
                required_since,
                "--arch",
                arch,
            ],
            check=True,
            stdout=subprocess.DEVNULL,
        )
        subprocess.run(
            [
                install_agent_bundle_tool,
                str(spaced_dir),
                "--root",
                str(out.resolve()),
            ],
            check=True,
            stdout=subprocess.DEVNULL,
        )
        out_spaced = out / "opt/space/data/spaced"
        out_spaced.mkdir(parents=True, exist_ok=True)
        shutil.copy2(spaced_dir / "artifact.json", out_spaced / "artifact.json")
else:
    (out / "opt/space/guest-update").mkdir(parents=True, exist_ok=True)
    (out / "etc/space/guest-update").mkdir(parents=True, exist_ok=True)
"""
    args = ctx.actions.args()
    args.add("-c", script)
    args.add(ctx.info_file)
    args.add(out_dir.path)
    args.add(ctx.file.spaced)
    args.add(ctx.file.spaced_svc)
    args.add(ctx.file.required_since)
    args.add(ctx.attr.version)
    args.add(ctx.attr.arch)
    args.add(ctx.executable.agent_bundle_tool)
    args.add(ctx.executable.install_agent_bundle_tool)
    ctx.actions.run(
        executable = py,
        arguments = [args],
        inputs = [
            ctx.info_file,
            ctx.file.spaced,
            ctx.file.spaced_svc,
            ctx.file.required_since,
        ],
        tools = [
            ctx.attr.agent_bundle_tool[DefaultInfo].files_to_run,
            ctx.attr.install_agent_bundle_tool[DefaultInfo].files_to_run,
        ],
        outputs = [out_dir],
        mnemonic = "GuestUpdateCatalog",
        progress_message = "Building guest-update catalog for %{label}",
    )
    return [DefaultInfo(files = depset([out_dir]))]

guest_update_catalog_dir = rule(
    implementation = _guest_update_catalog_dir_impl,
    attrs = {
        "agent_bundle_tool": attr.label(
            cfg = "exec",
            executable = True,
            mandatory = True,
        ),
        "arch": attr.string(
            default = "x86_64",
            values = ["x86_64", "aarch64"],
        ),
        "install_agent_bundle_tool": attr.label(
            cfg = "exec",
            executable = True,
            mandatory = True,
        ),
        "required_since": attr.label(allow_single_file = True, mandatory = True),
        "spaced": attr.label(allow_single_file = True, mandatory = True),
        "spaced_svc": attr.label(allow_single_file = True, mandatory = True),
        "version": attr.string(mandatory = True),
    },
    toolchains = [_PY_TOOLCHAIN],
    doc = "Generate the stamped guest-update descriptor, payload, and catalog tree.",
)
