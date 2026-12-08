//! Accounts authentication and authorization for the API server: password
//! and token hashing, session and API-key lookups, the optional external
//! console identity, the organization access rules, and which users may sign
//! in to the console.

pub mod auth;
pub mod authz;
mod console_sign_in;
pub mod external_console;
pub mod metrics;
pub mod user_role;

pub use console_sign_in::ConsoleSignIn;
