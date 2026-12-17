fn main() -> std::io::Result<()> {
    let spec = format!(
        "{}\n",
        pplx_space_public_api_http::public_docs::stable_openapi_value()
    );
    if let Some(out_path) = std::env::args().nth(1) {
        std::fs::write(out_path, spec)?;
    } else {
        print!("{spec}");
    }
    Ok(())
}
