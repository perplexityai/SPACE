//! The tenant a SPACE request or resource belongs to.
//!
//! A calling service names its tenant in `x-tenant-id`; SPACE trusts the
//! caller and runs no check on the value. A request without the header has
//! no tenant: [`Tenant::Unset`]. See
//! `docs/space/rfcs/2026-12-07-tenant-identity.md`.
//!
//! Two types, so a handler cannot mistake "no tenant" for a tenant:
//!
//! - [`TenantId`] is a tenant a caller named. It is never the nil UUID, and
//!   there is no way to make one other than parsing or converting a non-nil
//!   UUID: no `new`, no `Default`.
//! - [`Tenant`] is what a request carries: [`Tenant::Named`] or
//!   [`Tenant::Unset`].
//!
//! Stored, `Named` is its UUID and `Unset` is NULL ([`Tenant::stored`],
//! [`Tenant::from_stored`]). NULL is never equal to anything, so two `Unset`
//! rows never share a tenant. A NULL row is either `Unset` or predates the
//! column; nothing needs to tell those apart.

use std::fmt;
use std::str::FromStr;

use uuid::Uuid;

#[cfg(test)]
mod tests;

/// The header a calling service names its tenant in.
pub const TENANT_ID_HEADER: &str = "x-tenant-id";

/// Why a tenant value was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum InvalidTenant {
    /// The header was present with an empty value.
    #[error("x-tenant-id must not be empty")]
    Empty,
    /// The header was sent more than once.
    #[error("x-tenant-id must be sent at most once")]
    Repeated,
    /// The value is not a hyphenated UUID.
    #[error("x-tenant-id must be a hyphenated UUID")]
    NotUuid,
    /// The value is the nil UUID, which means "no tenant" and cannot be
    /// named. Omit the header instead.
    #[error("x-tenant-id must not be the nil UUID; omit the header to send no tenant")]
    Nil,
}

/// A tenant a caller named: a UUID that is never nil.
///
/// # Examples
///
/// ```rust
/// # use pplx_space_tenant::{InvalidTenant, TenantId};
/// let id: TenantId = "7d444840-9dc0-11d1-b245-5ffdce74fad2".parse().unwrap();
/// assert_eq!(id.to_string(), "7d444840-9dc0-11d1-b245-5ffdce74fad2");
/// assert_eq!(
///     "00000000-0000-0000-0000-000000000000".parse::<TenantId>(),
///     Err(InvalidTenant::Nil)
/// );
/// assert_eq!("7d4448409dc011d1b2455ffdce74fad2".parse::<TenantId>(), Err(InvalidTenant::NotUuid));
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TenantId(Uuid);

impl TenantId {
    /// The UUID.
    #[must_use]
    pub const fn as_uuid(self) -> Uuid {
        self.0
    }
}

impl TryFrom<Uuid> for TenantId {
    type Error = InvalidTenant;

    fn try_from(uuid: Uuid) -> Result<Self, Self::Error> {
        if uuid.is_nil() {
            Err(InvalidTenant::Nil)
        } else {
            Ok(Self(uuid))
        }
    }
}

impl From<TenantId> for Uuid {
    fn from(id: TenantId) -> Self {
        id.0
    }
}

impl FromStr for TenantId {
    type Err = InvalidTenant;

    /// Only the 36-character hyphenated form, in either case; the simple,
    /// braced and URN forms `Uuid::parse_str` also takes are refused, so a
    /// tenant has one spelling on the wire.
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        if value.is_empty() {
            return Err(InvalidTenant::Empty);
        }
        if value.len() != uuid::fmt::Hyphenated::LENGTH {
            return Err(InvalidTenant::NotUuid);
        }
        let uuid = Uuid::try_parse(value).map_err(|_| InvalidTenant::NotUuid)?;
        Self::try_from(uuid)
    }
}

impl fmt::Display for TenantId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.hyphenated().fmt(f)
    }
}

/// The tenant a request carries.
///
/// Deliberately not `PartialEq`: two `Unset` requests are not the same
/// tenant, so `==` would answer a question nothing should ask. Match on the
/// variant, or compare [`Tenant::named`].
///
/// Callers must supply a resolved tenant or explicitly choose `Unset`.
///
/// ```compile_fail
/// let tenant: pplx_space_tenant::Tenant = Default::default();
/// ```
#[derive(Debug, Clone, Copy)]
pub enum Tenant {
    /// The caller named this tenant.
    Named(TenantId),
    /// The caller named no tenant.
    Unset,
}

impl Tenant {
    /// The tenant the values of `x-tenant-id` on one request name: no value
    /// is [`Tenant::Unset`]; one valid value is [`Tenant::Named`]. A
    /// repeated header, an empty value, a value that is not a hyphenated
    /// UUID (surrounding whitespace aside) and the nil UUID are refused.
    pub fn from_header_values<'a>(
        values: impl IntoIterator<Item = &'a [u8]>,
    ) -> Result<Self, InvalidTenant> {
        let mut values = values.into_iter();
        let Some(value) = values.next() else {
            return Ok(Self::Unset);
        };
        if values.next().is_some() {
            return Err(InvalidTenant::Repeated);
        }
        let value = std::str::from_utf8(value)
            .map_err(|_| InvalidTenant::NotUuid)?
            .trim();
        value.parse().map(Self::Named)
    }

    /// Whether to omit an optional tenant field on the wire.
    #[must_use]
    pub const fn is_unset(&self) -> bool {
        matches!(self, Self::Unset)
    }

    /// The tenant, when one was named.
    #[must_use]
    pub const fn named(self) -> Option<TenantId> {
        match self {
            Self::Named(id) => Some(id),
            Self::Unset => None,
        }
    }

    /// The value a store writes: the tenant's UUID, or NULL for
    /// [`Tenant::Unset`].
    #[must_use]
    pub const fn stored(self) -> Option<Uuid> {
        match self {
            Self::Named(id) => Some(id.0),
            Self::Unset => None,
        }
    }

    /// The tenant a stored value holds: [`Tenant::Unset`] for NULL. A nil
    /// UUID is never written, but reads as [`Tenant::Unset`] too.
    #[must_use]
    pub fn from_stored(uuid: Option<Uuid>) -> Self {
        uuid.and_then(|uuid| TenantId::try_from(uuid).ok())
            .map_or(Self::Unset, Self::Named)
    }
}

impl From<TenantId> for Tenant {
    fn from(id: TenantId) -> Self {
        Self::Named(id)
    }
}

/// Keep the wire form a UUID string or null, never an externally tagged enum.
/// Optional fields can omit `Unset` with [`Tenant::is_unset`].
#[cfg(feature = "serde")]
impl serde::Serialize for Tenant {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.named().serialize(serializer)
    }
}

#[cfg(feature = "serde")]
impl<'de> serde::Deserialize<'de> for Tenant {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Ok(Option::<TenantId>::deserialize(deserializer)?.map_or(Self::Unset, Self::Named))
    }
}

#[cfg(feature = "serde")]
impl serde::Serialize for TenantId {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

#[cfg(feature = "serde")]
impl<'de> serde::Deserialize<'de> for TenantId {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;

        impl serde::de::Visitor<'_> for Visitor {
            type Value = TenantId;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a hyphenated, non-nil UUID")
            }

            fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<TenantId, E> {
                value.parse().map_err(E::custom)
            }
        }

        deserializer.deserialize_str(Visitor)
    }
}
