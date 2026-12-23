use super::*;

const MINUTE: u64 = 60_000;
/// A whole hour.
const START: u64 = 1_767_225_600_000;

#[test]
fn a_kept_schedule_keeps_its_last_run() {
    let mut state = State::default();
    let crons = |c: &[&str]| c.iter().map(|c| c.to_string()).collect::<Vec<_>>();
    state.set(crons(&["* * * * *", "0 * * * *", "* * * * *"]), START);
    assert_eq!(state.schedules.len(), 2, "a repeated expression runs once");
    assert_eq!(state.next().unwrap(), Some((0, START + MINUTE)));

    // Resent five minutes later, `0 * * * *` is still due from when it was added; the new one is from now.
    state.set(crons(&["0 * * * *", "*/10 * * * *"]), START + 5 * MINUTE);
    assert_eq!(state.schedules[0].last_ms, START);
    assert_eq!(state.next().unwrap(), Some((1, START + 10 * MINUTE)));

    state.set(Vec::new(), START);
    assert_eq!(state.next().unwrap(), None);
}
