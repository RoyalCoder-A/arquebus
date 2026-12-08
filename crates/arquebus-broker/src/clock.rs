//! Broker clock: Unix milliseconds used for every stored timestamp.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arquebus_repo::Millis;

/// Current time as Unix milliseconds (0 if the system clock is before the epoch).
pub(crate) fn now_ms() -> Millis {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, duration_ms)
}

/// `d` in whole milliseconds, saturating at `Millis::MAX`.
pub(crate) fn duration_ms(d: Duration) -> Millis {
    Millis::try_from(d.as_millis()).unwrap_or(Millis::MAX)
}

/// `at + d`, saturating.
pub(crate) fn after(at: Millis, d: Duration) -> Millis {
    at.saturating_add(duration_ms(d))
}

/// `at - d`, saturating.
pub(crate) fn before(at: Millis, d: Duration) -> Millis {
    at.saturating_sub(duration_ms(d))
}
