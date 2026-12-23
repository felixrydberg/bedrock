use super::*;

/// 2026-01-01T00:00:00Z, a Thursday.
const THURSDAY: u64 = 1_767_225_600_000;
const MINUTE: u64 = 60_000;
const HOUR: u64 = 60 * MINUTE;
const DAY: u64 = 24 * HOUR;

#[test]
fn fires_on_cloudflare_syntax() {
    let next = |cron| next_after(cron, THURSDAY).unwrap() - THURSDAY;
    // Strictly after, so a fired time never repeats.
    assert_eq!(next("* * * * *"), MINUTE);
    assert_eq!(next("*/15 * * * *"), 15 * MINUTE);
    assert_eq!(next("5,10-12 * * * *"), 5 * MINUTE);
    assert_eq!(next("30 2 * * *"), 2 * HOUR + 30 * MINUTE);
    // 1 is Sunday, so 6 is Friday.
    assert_eq!(next("0 0 * * 6"), DAY);
    assert_eq!(next("0 0 * * 1"), 3 * DAY);
    assert_eq!(next("0 0 * * SUN"), 3 * DAY);
    // The last day of the month, and the last Friday.
    assert_eq!(next("0 0 L * *"), 30 * DAY);
    assert_eq!(next("0 0 * * 6L"), 29 * DAY);
}

#[test]
fn refuses_what_is_not_five_fields() {
    for bad in [
        "",
        "* * * *",
        "* * * * * *",
        "@daily",
        "60 * * * *",
        "a b c d e",
    ] {
        assert!(next_after(bad, THURSDAY).is_err(), "{bad:?}");
    }
    // A date that never comes is refused rather than searched for ever.
    assert!(next_after("0 0 30 2 *", THURSDAY).is_err());
}
