//! The website's simulator (`site/simulator.html`): a cluster in memory
//! ([`turbofan::testing::Cluster`]), the real core and clients on a clock the page moves, compiled
//! to WebAssembly. This file is what the page calls; [`sim`] is the simulation.
//!
//! The page makes an instance of the module for each run: [`start`], then [`advance`], [`act`] and
//! [`state`] as it goes. A run depends only on its seed, its number of nodes and what was done to
//! it when, so the same link replays it exactly, however the page's frames fall. A check that
//! fails panics, which traps: the page then asks for [`failure`], and makes no other call.

pub mod sim;

use std::cell::RefCell;

use sim::Sim;

thread_local! {
    static SIM: RefCell<Option<Sim>> = const { RefCell::new(None) };
    /// What the page reads, at the address and of the length the last call gave it.
    static STATE: RefCell<String> = const { RefCell::new(String::new()) };
    static FAILURE: RefCell<String> = const { RefCell::new(String::new()) };
}

/// Starts a run: a cluster of `nodes`, its first leader elected.
#[allow(unsafe_code, reason = "exported by name; the crate defines no other `start`")]
#[unsafe(no_mangle)]
pub extern "C" fn start(seed: u32, nodes: u32) {
    std::panic::set_hook(Box::new(|info| {
        FAILURE.with(|f| f.replace(info.to_string()));
    }));
    SIM.with(|s| s.replace(Some(Sim::new(seed, nodes))));
}

/// Runs for `micros` of the cluster's time.
#[allow(unsafe_code, reason = "exported by name; the crate defines no other `advance`")]
#[unsafe(no_mangle)]
pub extern "C" fn advance(micros: u32) {
    with_sim(|sim| sim.advance(micros));
}

/// Does action `op` to the cluster, now: see [`Sim::act`].
#[allow(unsafe_code, reason = "exported by name; the crate defines no other `act`")]
#[unsafe(no_mangle)]
pub extern "C" fn act(op: u32, a: u32, b: u32) {
    with_sim(|sim| sim.act(op, a, b));
}

/// Writes the cluster's state as JSON, [`state_len`] bytes of UTF-8 at the address returned, there
/// until the next call.
#[allow(unsafe_code, reason = "exported by name; the crate defines no other `state`")]
#[unsafe(no_mangle)]
pub extern "C" fn state() -> *const u8 {
    let json = with_sim(|sim| sim.state());
    STATE.with_borrow_mut(|state| {
        *state = json;
        state.as_ptr()
    })
}

/// How long what [`state`] last wrote is.
#[allow(unsafe_code, reason = "exported by name; the crate defines no other `state_len`")]
#[unsafe(no_mangle)]
pub extern "C" fn state_len() -> usize {
    STATE.with_borrow(String::len)
}

/// Why the last call trapped, [`failure_len`] bytes of UTF-8 at the address returned.
#[allow(unsafe_code, reason = "exported by name; the crate defines no other `failure`")]
#[unsafe(no_mangle)]
pub extern "C" fn failure() -> *const u8 {
    FAILURE.with_borrow(|f| f.as_ptr())
}

/// How long [`failure`]'s message is: 0 if nothing failed.
#[allow(unsafe_code, reason = "exported by name; the crate defines no other `failure_len`")]
#[unsafe(no_mangle)]
pub extern "C" fn failure_len() -> usize {
    FAILURE.with_borrow(String::len)
}

fn with_sim<T>(f: impl FnOnce(&mut Sim) -> T) -> T {
    SIM.with_borrow_mut(|sim| f(sim.as_mut().expect("the page starts a run first")))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What the page reads, at the address and of the length it's given, is the state, and why a call
    /// failed.
    #[test]
    fn the_page_reads_the_state_and_a_failure() {
        start(1, 3);
        advance(1_000);
        let at = state();
        STATE.with_borrow(|state| {
            assert!(state.ends_with("]}") && *state == with_sim(|sim| sim.state()));
            assert_eq!((at, state_len()), (state.as_ptr(), state.len()));
        });
        assert_eq!(failure_len(), 0);

        // Not through `advance`, whose panic aborts: on the page, that is the trap.
        SIM.with(|sim| sim.replace(None));
        let failed = std::panic::catch_unwind(|| with_sim(|sim| sim.advance(1)));
        // The hook `start` set is the process's: the other tests' failures are to be printed.
        drop(std::panic::take_hook());
        assert!(failed.is_err());
        FAILURE.with_borrow(|why| {
            assert!(why.contains("the page starts a run first"), "{why}");
            assert_eq!((failure(), failure_len()), (why.as_ptr(), why.len()));
        });
    }
}
