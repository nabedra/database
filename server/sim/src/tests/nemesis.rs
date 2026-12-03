use nabedra_check::Gen;

use crate::nemesis::{Nemesis, Profile};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Act {
    Calm,
    Crash,
    Partition,
    Restart(u64),
}

fn profile() -> Profile<Act> {
    Profile::new("mixed", (100, 400))
        .with(Act::Calm, 2)
        .with(Act::Crash, 1)
        .with(Act::Partition, 1)
        .with(Act::Restart(0), 0)
}

/// Drives a nemesis for `ms` virtual milliseconds in 10 ms steps.
fn drive(g: &mut Gen, ms: u64) -> Vec<(u64, Act)> {
    let mut nemesis = Nemesis::new(profile(), 0, g);
    let mut log = Vec::new();
    let mut now = 0;
    while now < ms {
        now += 10;
        for action in nemesis.poll(now, g) {
            if action == Act::Crash {
                nemesis.after(now + 250, Act::Restart(now));
            }
            log.push((now, action));
        }
    }
    for action in nemesis.stop() {
        log.push((now, action));
    }
    assert!(nemesis.is_stopped());
    assert_eq!(nemesis.pending_follow_ups(), 0);
    assert!(nemesis.poll(now + 10_000, g).is_empty());
    log
}

#[test]
fn the_schedule_is_a_function_of_the_tape() {
    let mut a = Gen::from_seed(5);
    let mut b = Gen::from_seed(5);
    let first = drive(&mut a, 10_000);
    assert_eq!(first, drive(&mut b, 10_000));
    // Between 25 and 100 picks in 10 s with gaps of 100 to 400 ms.
    let picked = first
        .iter()
        .filter(|(_, act)| !matches!(act, Act::Restart(_)))
        .count();
    assert!((25..=100).contains(&picked), "{picked}");
    // Every crash is followed by its restart, at the scheduled time or at the stop.
    let crashes: Vec<u64> = first
        .iter()
        .filter(|(_, act)| *act == Act::Crash)
        .map(|(at, _)| *at)
        .collect();
    let restarts: Vec<u64> = first
        .iter()
        .filter_map(|(_, act)| match act {
            Act::Restart(at) => Some(*at),
            _ => None,
        })
        .collect();
    assert_eq!(crashes, restarts);
    // Replaying the recorded tape gives the same schedule.
    let tape = a.into_tape();
    assert_eq!(drive(&mut Gen::from_tape(tape), 10_000), first);
    assert_ne!(drive(&mut Gen::from_seed(6), 10_000), first);
}
