//! Versioned wire contract for the local application API.

pub mod proto {
    tonic::include_proto!("space.local.v1");
}

pub const FILE_DESCRIPTOR_SET: &[u8] = tonic::include_file_descriptor_set!("local_descriptor");
