"""Write the expected file of this crate from the C header, with gcc.

usage: gen-expected.py ublk_cmd.h [control] > src/expected-v6.18.txt

The names come from the header: every `#define` that has a value, and every
struct with its fields, members of anonymous unions included. The values and
the layout come from a C program that gcc compiles against that same file.
With `control`, only the records of the control side are written.
"""
import collections
import hashlib
import os
import re
import subprocess
import sys
import tempfile

SHA256 = "b33e00cd199499fb8ba2ca8e4edb5ef0c737ef37ce9ff45d2c813cf5aae44b90"
PATH = "include/uapi/linux/ublk_cmd.h"
URLS = [
    f"https://git.kernel.org/pub/scm/linux/kernel/git/torvalds/linux.git/plain/{PATH}?h=v6.18",
    f"https://raw.githubusercontent.com/torvalds/linux/v6.18/{PATH}",
]
FLAGS = ["-std=c11", "-Wall", "-Wextra"]
CONTROL = r"const (UBLK_CMD_|UBLK_U_CMD_|UBLK_FEATURES_LEN |UBLK_F_|UBLK_S_DEV_)|\w+ ublksrv_ctrl_"
CONTROL_NAMES = "constants UBLK_CMD_*, UBLK_U_CMD_*, UBLK_FEATURES_LEN, UBLK_F_*, UBLK_S_DEV_* and structs ublksrv_ctrl_*"


def gcc(*args):
    done = subprocess.run(["gcc", *args], capture_output=True, text=True)
    if done.returncode or done.stderr:
        sys.exit(f"gcc {' '.join(args)}: exit {done.returncode}\n{done.stderr}")
    return done.stdout


header = os.path.abspath(sys.argv[1])
control = sys.argv[2:] == ["control"]
raw = open(header, "rb").read()
if hashlib.sha256(raw).hexdigest() != SHA256:
    sys.exit(f"{header}: sha256 is not {SHA256}")
text = raw.decode()

defines = re.findall(r"^[ \t]*#[ \t]*define[ \t]+(\w+)[ \t]+\S", re.sub(r"/\*.*?\*/", " ", text, flags=re.S), flags=re.M)
structs = collections.OrderedDict()  # struct name -> [(field name, inside an anonymous union)]
for name, body in re.findall(r"^struct (ublk\w*) \{(.*?)^\};", gcc("-E", "-P", *FLAGS, header), flags=re.M | re.S):
    depth, fields = 0, []
    for statement in body.split(";"):
        depth += statement.count("{") - statement.count("}")
        words = re.findall(r"\w+", statement.split("[")[0])
        if words:
            fields.append((words[-1], depth > 0))
    structs[name] = fields

program = ["#include <errno.h>", "#include <stddef.h>", "#include <stdio.h>", "#include <linux/ioctl.h>"]
program += [f'#include "{header}"', "int main(void) {"]
for d in defines:
    program.append(f'    printf("const {d} 0x%016llx\\n", (unsigned long long)(long long)({d}));')
for s, fields in structs.items():
    program.append(f'    printf("size {s} %zu\\nalign {s} %zu\\n", sizeof(struct {s}), _Alignof(struct {s}));')
    for f, _ in fields:
        sizes = f"offsetof(struct {s}, {f}), sizeof(((struct {s} *)0)->{f})"
        program.append(f'    printf("offset {s}.{f} %zu\\nfsize {s}.{f} %zu\\n", {sizes});')
program += ["    return 0;", "}"]
with tempfile.TemporaryDirectory() as tmp:
    open(f"{tmp}/dump.c", "w").write("\n".join(program) + "\n")
    gcc(*FLAGS, "-o", f"{tmp}/dump", f"{tmp}/dump.c")
    records = sorted(subprocess.run([f"{tmp}/dump"], capture_output=True, check=True).stdout.splitlines())
records = [r.decode() for r in records]
total = len(records)
if control:
    records = [r for r in records if re.match(CONTROL, r)]

n = collections.Counter(r.split()[0] for r in records)
counts = f"{len(records)} = {n['const']} const, {n['size']} size, {n['align']} align, {n['offset']} offset, {n['fsize']} fsize"
unions = ", ".join(f"{s}.{f}" for s, fields in structs.items() for f, inside in fields if inside)
note = f"the control side only, of {total} in the header: {CONTROL_NAMES}" if control else f"members of anonymous unions: {unions}"
machine = gcc("-dumpmachine").split("-")[0]
print(f"# expected ublk constants and struct layout: {PATH} of Linux v6.18")
print("".join(f"# url: {u}\n" for u in URLS), end="")
print(f"# header sha256: {SHA256} ({len(text.splitlines())} lines; v6.17 has the same file)")
print("# identity: the file was fetched from the first url, its sha256 was compared with the line above, then gcc compiled that file")
print(f"# compiler: gcc {gcc('-dumpfullversion').strip()}, {machine}, {' '.join(FLAGS)}, 0 warnings; records sorted with LC_ALL=C sort")
print(f"# records: {counts}; {note}")
print("# format: 'const NAME 0x%016llx' (value cast to signed then unsigned 64-bit), 'size|align S N', 'offset|fsize S.F N'")
print("\n".join(records))
