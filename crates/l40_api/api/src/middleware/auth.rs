//! Request authentication, split by the surface each gate serves: [`core`]
//! holds the extensions and the console session gate that several surfaces
//! share, [`native`] the native `/v1` gate, and [`ecw`] the ECW gate.

mod core;
mod ecw;
mod native;

pub(crate) use self::core::bearer_token;
pub use self::core::{AuthApiKey, AuthFederatedOwner, AuthOrg, AuthUser, require_auth};
pub use self::ecw::{AuthEcwActor, EcwCallerIdentity, require_e2b_api_key};
pub(crate) use self::native::owner_not_required;
pub use self::native::require_native_auth;
