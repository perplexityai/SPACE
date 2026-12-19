use pplx_space_durations::SimpleDuration;

use crate::PublicApiParseError;

#[cfg(feature = "serde")]
pub(crate) fn deserialize_required_idle_timeout<'de, Deserializer>(
    deserializer: Deserializer,
) -> Result<SimpleDuration, Deserializer::Error>
where
    Deserializer: serde::Deserializer<'de>,
{
    deserialize_idle_timeout(deserializer)?
        .ok_or_else(|| serde::de::Error::custom("idle_timeout must be a duration string"))
}

pub(crate) fn idle_timeout_secs(timeout: SimpleDuration) -> Result<u32, PublicApiParseError> {
    let duration = timeout.as_duration();
    // u32 is the range of the node API's seconds field, a wire bound rather
    // than a product limit: idle timeouts have no maximum.
    if duration.subsec_nanos() != 0 {
        return Err(PublicApiParseError(
            "idle_timeout must resolve to whole seconds, at most 4294967295 seconds",
        ));
    }
    u32::try_from(duration.as_secs()).map_err(|_| {
        PublicApiParseError(
            "idle_timeout must resolve to whole seconds, at most 4294967295 seconds",
        )
    })
}

#[cfg(feature = "serde")]
pub(crate) fn deserialize_idle_timeout<'de, Deserializer>(
    deserializer: Deserializer,
) -> Result<Option<SimpleDuration>, Deserializer::Error>
where
    Deserializer: serde::Deserializer<'de>,
{
    use serde::Deserialize;

    Option::<String>::deserialize(deserializer)?
        .map(|value| {
            let seconds = pplx_space_durations::parse_simple_duration_secs(&value)
                .map_err(serde::de::Error::custom)?;
            let timeout = SimpleDuration::new(std::time::Duration::from_secs(seconds))
                .map_err(serde::de::Error::custom)?;
            idle_timeout_secs(timeout).map_err(serde::de::Error::custom)?;
            Ok(timeout)
        })
        .transpose()
}

#[cfg(feature = "serde")]
pub(crate) fn deserialize_idle_action<'de, Deserializer>(
    deserializer: Deserializer,
) -> Result<Option<crate::SandboxIdleAction>, Deserializer::Error>
where
    Deserializer: serde::Deserializer<'de>,
{
    use serde::Deserialize;

    Option::<String>::deserialize(deserializer)?
        .map(|value| {
            crate::SandboxIdleAction::parse_known(&value).map_err(serde::de::Error::custom)
        })
        .transpose()
}
