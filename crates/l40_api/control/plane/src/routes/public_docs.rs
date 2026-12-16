#[cfg(test)]
use pplx_space_public_api_http::public_docs::{
    OPENAPI_HTTP_METHODS, path_contract, public_openapi_value, schema_contract,
};
pub(crate) use pplx_space_public_api_http::public_docs::{
    full_openapi_json, llms_txt, m1_openapi_json, m1_sdk_openapi_value, openapi_json,
};

#[cfg(test)]
mod compatibility;
#[cfg(test)]
mod tests;
