# pplx-space-ublk-uapi

Hand-written Rust definitions of the control side of the Linux ublk kernel
interface: the control commands, the feature flags, the device states and the
two control structs. That is 46 constants and 2 `#[repr(C)]` structs. No
dependency, no build script, no `unsafe` code.

The crate mirrors a part of one C header and copies no text from it:

- file: `include/uapi/linux/ublk_cmd.h` of Linux `v6.18` (`v6.17` has the
  same file)
- <https://git.kernel.org/pub/scm/linux/kernel/git/torvalds/linux.git/plain/include/uapi/linux/ublk_cmd.h?h=v6.18>
- <https://raw.githubusercontent.com/torvalds/linux/v6.18/include/uapi/linux/ublk_cmd.h>
- sha256: `b33e00cd199499fb8ba2ca8e4edb5ef0c737ef37ce9ff45d2c813cf5aae44b90`
- licence line of the header: `GPL-2.0 WITH Linux-syscall-note`

The header is not in this repository. `src/expected-v6.18.txt` lists what gcc
reports for its control side, and the tests compare the crate with that
list. To make the file again, with gcc and python3:

    curl -fsSLo /tmp/ublk_cmd.h 'https://git.kernel.org/pub/scm/linux/kernel/git/torvalds/linux.git/plain/include/uapi/linux/ublk_cmd.h?h=v6.18'
    python3 gen-expected.py /tmp/ublk_cmd.h control > src/expected-v6.18.txt

The script stops if the header's sha256 is not the value above. It takes the
names from the header, and the values and the layout from a C program that
gcc compiles against it. The `# compiler:` line of the file names the gcc
that made it.

`control` keeps the constants `UBLK_CMD_*`, `UBLK_U_CMD_*`,
`UBLK_FEATURES_LEN`, `UBLK_F_*` and `UBLK_S_DEV_*` and the structs
`ublksrv_ctrl_*`: 94 of the header's 276 records. The device parameters and
the I/O side of the header are not here; the next change adds them.
