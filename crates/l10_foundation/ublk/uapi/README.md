# pplx-space-ublk-uapi

Hand-written Rust definitions of the Linux ublk kernel interface: 106
constants, 12 `#[repr(C)]` structs and one function. No dependency, no build
script, no `unsafe` code.

The crate mirrors one C header and copies no text from it:

- file: `include/uapi/linux/ublk_cmd.h` of Linux `v6.18` (`v6.17` has the
  same file)
- <https://git.kernel.org/pub/scm/linux/kernel/git/torvalds/linux.git/plain/include/uapi/linux/ublk_cmd.h?h=v6.18>
- <https://raw.githubusercontent.com/torvalds/linux/v6.18/include/uapi/linux/ublk_cmd.h>
- sha256: `b33e00cd199499fb8ba2ca8e4edb5ef0c737ef37ce9ff45d2c813cf5aae44b90`
- licence line of the header: `GPL-2.0 WITH Linux-syscall-note`

The header is not in this repository. `src/expected-v6.18.txt` lists what gcc
reports for it, and the tests compare the crate with that list. To make the
file again, with gcc, sha256sum and cargo:

    dir=$(mktemp -d -p src) &&
    curl -fsSLo "$dir/ublk_cmd.h" 'https://git.kernel.org/pub/scm/linux/kernel/git/torvalds/linux.git/plain/include/uapi/linux/ublk_cmd.h?h=v6.18' &&
    cargo run -p pplx-space-ublk-uapi --example gen_expected -- "$dir/ublk_cmd.h" > "$dir/expected-v6.18.txt" &&
    mv "$dir/expected-v6.18.txt" src/expected-v6.18.txt &&
    rm -rf "$dir"

The example stops if the header's sha256 is not the value above. If it stops or
an earlier step fails, `src/expected-v6.18.txt` is left as it was. A failed
step leaves the folder the first line made under `src`; remove it. It takes the
names from the header, and the values and the layout from a C program that
gcc compiles against it. The `# compiler:` line of the file names the gcc
that made it.

Two anonymous unions of the header are plain fields here, with the same layout
and no `unsafe` code to read them: `nr_sectors` of `ublksrv_io_desc` (second
name `nr_zones`) and `addr` of `ublksrv_io_cmd` (second name
`zone_append_lba`). The header has four `static inline` functions. One is
here, `ublk_auto_buf_reg_to_sqe_addr`. Three are not here: `ublksrv_get_op`,
`ublksrv_get_flags` and `ublk_sqe_addr_to_auto_buf_reg`.

`ublk_params` is 136 bytes, as in v6.18. An older kernel accepts it. This is
read from `drivers/block/ublk_drv.c`, not run on a kernel: `SET_PARAMS` and
`GET_PARAMS` cut the length to the kernel's own struct size (64 bytes in
v6.1, `GET_PARAMS`: lines 1820-1821, `SET_PARAMS`: lines 1855-1856; 112 bytes
in v6.12, `GET_PARAMS`: lines 2617-2618, `SET_PARAMS`: lines 2648-2649;
v6.18, `GET_PARAMS`: lines 3326-3327, `SET_PARAMS`: lines 3356-3357) and
return no error.
`SET_PARAMS` then clears the `types` bits the kernel does not know (v6.1
line 1870, v6.12 line 2659, v6.18 line 3370), so `UBLK_PARAM_TYPE_DMA_ALIGN`
and `UBLK_PARAM_TYPE_SEGMENT` are dropped without an error before v6.15.
`GET_PARAMS` fills only the kernel's own size.
