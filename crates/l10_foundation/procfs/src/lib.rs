//! Parses the text of Linux `/proc` files: mount tables (`mountinfo`), a file
//! descriptor's `fdinfo` and a process's memory `maps`. Callers read the files;
//! these functions take their contents.

pub mod fdinfo;
pub mod maps;
pub mod mountinfo;
