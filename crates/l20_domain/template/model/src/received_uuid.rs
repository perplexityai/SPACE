use uuid::Uuid;

/// Frozen namespace for `deterministic_template_received_uuid`. Generated
/// once with `uuidgen --random`; pinned here forever because the UUIDv5
/// values it seeds become wire-format in every btrfs send stream that
/// references a template-as-parent. Regenerating this constant would
/// invalidate every existing stream. **Do not change.**
pub const SPACE_TEMPLATE_RECEIVED_UUID_NS: Uuid =
    Uuid::from_u128(0x1f3a_9c44_5e6b_47d8_b9c1_2a0f_8e51_7d36);

/// Compute the deterministic `received_uuid` to stamp on a template
/// subvolume installed as `{name}/{build_dir}`.
///
/// Two nodes that independently install the same build arrive at the
/// exact same 16-byte UUID via UUIDv5 (SHA-1 of `namespace || name`),
/// enabling `btrfs send -p` streams produced on one node to be received on
/// the other without distributing template send streams.
///
/// `build_dir` is the build's directory name: its content-addressed digest
/// (typically `"sha256:..."`), followed by `@{environment}` for builds in
/// an environment's cache partition. It's included in the v5 name so
/// distinct builds of the same template name, including one rootfs bound
/// to two environments, produce distinct UUIDs and cannot be confused for
/// each other. Legacy builds' directory name is the bare digest, so their
/// UUIDs are unchanged.
pub fn deterministic_template_received_uuid(name: &str, build_dir: &str) -> Uuid {
    let name = format!("{name}@{build_dir}");
    Uuid::new_v5(&SPACE_TEMPLATE_RECEIVED_UUID_NS, name.as_bytes())
}

#[cfg(test)]
mod tests;
