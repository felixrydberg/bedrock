use super::*;

/// #282: every range that waits for one lost source fails on each pass, and together they ask for newer routes once.
#[test]
fn failed_copies_share_one_refresh_of_a_cells_routes() {
    let mut refreshed = BTreeMap::new();
    let now = bedrock_lib::monotonic_now();
    assert!(refresh(&mut refreshed, "a", now));
    assert!(!refresh(&mut refreshed, "a", now));
    assert!(refresh(&mut refreshed, "b", now), "another cell's routes");
    assert!(refresh(&mut refreshed, "a", now + REFRESH));
}
