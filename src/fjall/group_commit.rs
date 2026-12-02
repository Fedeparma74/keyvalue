//! The syncs of the journal that commits wait for under
//! [`FjallDurability::SyncData`].

use std::{
    io,
    sync::{Condvar, Mutex, MutexGuard, PoisonError},
};

use fjall::{PersistMode, SingleWriterTxDatabase};

use super::FjallDurability;

/// Under [`FjallDurability::SyncData`], makes every commit wait, before it
/// returns, for a sync of the journal that started after the commit wrote to
/// it, and lets the commits that land together share one sync.
///
/// A commit is *under way* from just before it queues for fjall's write lock
/// until fjall's commit returns, and *landed* after, at a position: the count
/// of commits landed by then. A sync covers every position up to the count
/// read before it starts, so every commit it covers had written to the
/// journal by then.
///
/// A landed commit waits until a sync covers it. When none is led, it leads
/// one: it closes the round of the commits under way, waits for each of them
/// to land or give up, and syncs once for every commit landed by then; the
/// waiting commits the sync covers return with it. A commit that begins once
/// the round is closed joins the next round. fjall holds its journal for the
/// whole sync, so no commit lands during one: the wait is what brings the
/// commits queued for the write lock into the same sync. A commit that comes
/// alone leads a round of its own and syncs at once.
///
/// A sync that fails fails every commit it does not cover yet, and every
/// commit after, until the database is re-opened: what the failed sync was
/// writing back may not be on disk, and a later sync that succeeds does not
/// say it is.
pub(super) struct GroupCommit {
    /// Whether commits wait for a sync: [`FjallDurability::SyncData`].
    syncs: bool,
    state: Mutex<State>,
    /// Notified when a commit lands or gives up.
    landed: Condvar,
    /// Notified when a sync ends, or a failure is recorded.
    synced: Condvar,
    /// Held over each sync of the journal started here until its outcome is
    /// recorded, so that a sync starts only once the failure of the one
    /// before it is known.
    syncing: Mutex<()>,
    #[cfg(test)]
    pub(super) probe: Probe,
}

#[derive(Default)]
struct State {
    /// The commits under way, counted at the parity of the round they
    /// joined. A round is closed only once the round before it has none
    /// under way, so at most two rounds have.
    under_way: [usize; 2],
    /// The round a commit joins when it begins.
    round: u64,
    /// The commits landed: the position of the last one.
    landed: u64,
    /// The position up to which the syncs that completed cover the commits.
    synced: u64,
    /// Whether a commit leads a round, from closing it to the end of its
    /// sync.
    leading: bool,
    /// The failure of a sync, kept until the database is re-opened.
    failed: Option<Failure>,
}

impl State {
    /// The outcome of the commit at `position`, once known: covered by a sync
    /// that completed, or failed with one that failed.
    fn outcome(&self, position: u64) -> Option<io::Result<()>> {
        if self.synced >= position {
            return Some(Ok(()));
        }
        self.failed.as_ref().map(|failure| Err(failure.error()))
    }
}

/// The failure of a sync, which each commit it fails reports.
struct Failure {
    kind: io::ErrorKind,
    message: String,
}

impl Failure {
    fn of(error: &io::Error) -> Self {
        Self {
            kind: error.kind(),
            message: error.to_string(),
        }
    }

    fn error(&self) -> io::Error {
        io::Error::new(
            self.kind,
            format!("a sync of the fjall journal failed: {}", self.message),
        )
    }
}

/// Where the commits under way of `round` are counted.
fn parity(round: u64) -> usize {
    usize::from(round % 2 == 1)
}

impl GroupCommit {
    pub(super) fn new(durability: FjallDurability) -> Self {
        Self {
            syncs: durability == FjallDurability::SyncData,
            state: Mutex::default(),
            landed: Condvar::new(),
            synced: Condvar::new(),
            syncing: Mutex::new(()),
            #[cfg(test)]
            probe: Probe::default(),
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Marks a commit under way. Called before the commit queues for fjall's
    /// write lock, so that a round closed while it waits there waits for it.
    pub(super) fn begin(&self) -> UnderWay<'_> {
        let round = self.syncs.then(|| {
            let mut state = self.state();
            let round = state.round;
            state.under_way[parity(round)] += 1;
            round
        });
        UnderWay { group: self, round }
    }

    /// Runs `sync`, a sync of the journal that no round starts, in turn with
    /// the rounds' syncs. Its failure fails the commits as theirs would.
    pub(super) fn sync_journal(&self, sync: impl FnOnce() -> io::Result<()>) -> io::Result<()> {
        let _syncing = self.syncing.lock().unwrap_or_else(PoisonError::into_inner);
        let outcome = sync();
        if let Err(error) = &outcome {
            self.state()
                .failed
                .get_or_insert_with(|| Failure::of(error));
            self.synced.notify_all();
        }
        outcome
    }

    /// Clears the failure of a sync, once the database has been re-opened.
    pub(super) fn reopened(&self) {
        self.state().failed = None;
    }

    /// Leads a round: closes it, waits for its commits to land or give up,
    /// and syncs the journal through `sync` for every commit landed by then.
    fn lead<'a>(
        &'a self,
        mut state: MutexGuard<'a, State>,
        sync: impl FnOnce() -> io::Result<()>,
    ) -> MutexGuard<'a, State> {
        state.leading = true;
        let round = state.round;
        state.round += 1;
        while state.under_way[parity(round)] > 0 {
            state = self
                .landed
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        }
        let covers = state.landed;
        drop(state);

        #[cfg(test)]
        let sync = move || self.probe.before_sync(covers).and_then(|()| sync());
        let syncing = self.syncing.lock().unwrap_or_else(PoisonError::into_inner);
        let mut leading = Leading {
            group: self,
            covers,
            outcome: None,
        };
        // A failure recorded since the round was closed fails the round
        // without a sync.
        let failed = self.state().failed.as_ref().map(Failure::error);
        leading.outcome = Some(match failed {
            Some(error) => Err(error),
            None => sync(),
        });
        drop(leading);
        drop(syncing);
        self.state()
    }

    /// The commits landed: the position of the last one.
    #[cfg(all(test, feature = "transactional"))]
    pub(super) fn landed_count(&self) -> u64 {
        self.state().landed
    }
}

/// A round's sync, from its start until its outcome is recorded. Dropped
/// with no outcome, as when the sync panics, it records a failure, so that
/// no commit waits for a sync that will not end.
struct Leading<'a> {
    group: &'a GroupCommit,
    /// The position up to which the sync covers the commits.
    covers: u64,
    outcome: Option<io::Result<()>>,
}

impl Drop for Leading<'_> {
    fn drop(&mut self) {
        let outcome = self
            .outcome
            .take()
            .unwrap_or_else(|| Err(io::Error::other("the sync of the journal panicked")));
        let mut state = self.group.state();
        state.leading = false;
        match outcome {
            Ok(()) => {
                state.synced = state.synced.max(self.covers);
                #[cfg(test)]
                self.group.probe.synced(self.covers);
            }
            Err(error) => {
                state.failed.get_or_insert_with(|| Failure::of(&error));
            }
        }
        drop(state);
        self.group.synced.notify_all();
    }
}

/// A commit under way, from [`GroupCommit::begin`]. Dropped before it lands,
/// as when the commit fails, it gives up its place in its round.
pub(super) struct UnderWay<'a> {
    group: &'a GroupCommit,
    /// The round the commit joined: `None` once it has landed, or when
    /// commits do not wait for syncs.
    round: Option<u64>,
}

impl<'a> UnderWay<'a> {
    /// Marks the commit landed. Called once fjall's commit has returned, so
    /// once the commit has written to the journal.
    pub(super) fn landed(mut self) -> Landed<'a> {
        let position = self.round.take().map(|round| {
            let mut state = self.group.state();
            state.under_way[parity(round)] -= 1;
            state.landed += 1;
            state.landed
        });
        if position.is_some() {
            self.group.landed.notify_all();
        }
        Landed {
            group: self.group,
            position,
        }
    }
}

impl Drop for UnderWay<'_> {
    fn drop(&mut self) {
        if let Some(round) = self.round.take() {
            self.group.state().under_way[parity(round)] -= 1;
            self.group.landed.notify_all();
        }
    }
}

/// A commit that has written to the journal, from [`UnderWay::landed`].
pub(super) struct Landed<'a> {
    group: &'a GroupCommit,
    /// The commit's position: `None` when commits do not wait for syncs.
    position: Option<u64>,
}

impl Landed<'_> {
    /// Returns once a sync of `db`'s journal covers the commit, waiting for
    /// the one led or leading one, or with the failure of a sync that keeps
    /// it from being covered. Returns at once when commits do not wait for
    /// syncs.
    pub(super) fn on_disk(self, db: &SingleWriterTxDatabase) -> io::Result<()> {
        self.synced_by(|| sync(db))
    }

    /// [`Landed::on_disk`], with `sync` as the sync of the journal it leads.
    fn synced_by(self, sync: impl FnOnce() -> io::Result<()>) -> io::Result<()> {
        let Some(position) = self.position else {
            return Ok(());
        };
        let group = self.group;
        let mut sync = Some(sync);
        let mut state = group.state();
        let outcome = loop {
            if let Some(outcome) = state.outcome(position) {
                break outcome;
            }
            state = if !state.leading
                && let Some(sync) = sync.take()
            {
                group.lead(state, sync)
            } else {
                group
                    .synced
                    .wait(state)
                    .unwrap_or_else(PoisonError::into_inner)
            };
        };
        #[cfg(test)]
        if outcome.is_ok() {
            group.probe.returned(position, state.synced);
        }
        outcome
    }
}

/// Syncs `db`'s journal with `fdatasync`, which writes back the journal's
/// data and, where an append grew the file, its size: all a read of the
/// journal after a crash needs, as fjall syncs a journal file's directory
/// when it creates the file. A database fjall has poisoned by the time the
/// sync returns fails it: a background sync of the journal that failed
/// first may have taken the error this one would report.
fn sync(db: &SingleWriterTxDatabase) -> io::Result<()> {
    db.persist(PersistMode::SyncData)
        .map_err(io::Error::other)?;
    if db.inner().is_poisoned() {
        return Err(io::Error::other(fjall::Error::Poisoned));
    }
    Ok(())
}

/// A hook a test runs before a sync.
#[cfg(test)]
type BeforeSync = Box<dyn FnMut(u64) -> io::Result<()> + Send>;

/// What the tests read of the syncs of a database, and a hook they run
/// before each sync.
#[cfg(test)]
#[derive(Default)]
pub(super) struct Probe {
    /// The position each sync that completed covered, in order.
    syncs: Mutex<Vec<u64>>,
    /// Each commit that returned on disk: its position, and the position the
    /// syncs completed by then covered.
    returns: Mutex<Vec<(u64, u64)>>,
    /// Run by a leader before its sync, with the position the sync is to
    /// cover. An error it returns stands for the sync's outcome.
    before_sync: Mutex<Option<BeforeSync>>,
}

#[cfg(test)]
impl Probe {
    /// The position each sync that completed covered, in order.
    pub(super) fn syncs(&self) -> Vec<u64> {
        self.syncs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Each commit that returned on disk: its position, and the position the
    /// syncs completed by then covered.
    #[cfg(feature = "transactional")]
    pub(super) fn returns(&self) -> Vec<(u64, u64)> {
        self.returns
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Runs `hook` before every sync from now on.
    #[cfg(feature = "transactional")]
    pub(super) fn set_before_sync(&self, hook: impl FnMut(u64) -> io::Result<()> + Send + 'static) {
        *self
            .before_sync
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(Box::new(hook));
    }

    /// Runs no hook before the syncs from now on.
    #[cfg(feature = "transactional")]
    pub(super) fn clear_before_sync(&self) {
        *self
            .before_sync
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = None;
    }

    fn before_sync(&self, covers: u64) -> io::Result<()> {
        match self
            .before_sync
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_mut()
        {
            Some(hook) => hook(covers),
            None => Ok(()),
        }
    }

    fn synced(&self, covers: u64) {
        self.syncs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(covers);
    }

    fn returned(&self, position: u64, synced: u64) {
        self.returns
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((position, synced));
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::mpsc;
    use std::time::Duration;

    use super::*;

    /// How long a test waits for what a correct implementation does at once.
    const PATIENCE: Duration = Duration::from_secs(10);

    fn synced_group() -> GroupCommit {
        GroupCommit::new(FjallDurability::SyncData)
    }

    /// A round's leader syncs only once every commit of its round has landed
    /// or given up, and its sync covers the ones that landed.
    #[test]
    fn a_leader_waits_for_the_commits_of_its_round_and_for_none_that_gave_up() {
        let group = synced_group();
        let synced = AtomicBool::new(false);
        std::thread::scope(|scope| {
            let under_way = group.begin();
            let gives_up = group.begin();
            let leader = scope.spawn(|| {
                group.begin().landed().synced_by(|| {
                    synced.store(true, Ordering::SeqCst);
                    Ok(())
                })
            });
            std::thread::sleep(Duration::from_millis(50));
            assert!(
                !leader.is_finished(),
                "the leader synced while two commits of its round were under way"
            );
            drop(gives_up);
            std::thread::sleep(Duration::from_millis(50));
            assert!(
                !leader.is_finished(),
                "the leader synced while a commit of its round was under way"
            );
            let landed = under_way.landed();
            leader
                .join()
                .expect("the leader's thread")
                .expect("the leader's sync");
            assert!(synced.load(Ordering::SeqCst));
            landed
                .synced_by(|| panic!("a second sync for a commit the first one covered"))
                .expect("the commit the leader waited for is covered");
        });
        assert_eq!(group.probe.syncs(), vec![2]);
    }

    /// A commit that begins once a round is closed joins the next one: the
    /// leader of the closed round syncs without waiting for it.
    #[test]
    fn a_leader_waits_for_no_commit_that_begins_once_its_round_is_closed() {
        let group = synced_group();
        let (started, sync_started) = mpsc::channel();
        let (release, released) = mpsc::channel::<()>();
        std::thread::scope(|scope| {
            let group = &group;
            let leader = scope.spawn(move || {
                group.begin().landed().synced_by(move || {
                    started.send(()).expect("the test waits for the sync");
                    released.recv().expect("the test releases the sync");
                    Ok(())
                })
            });
            sync_started
                .recv_timeout(PATIENCE)
                .expect("the leader started no sync");
            let late = group.begin();
            release.send(()).expect("the sync waits");
            leader
                .join()
                .expect("the leader's thread")
                .expect("the leader's sync");
            late.landed()
                .synced_by(|| Ok(()))
                .expect("the late commit's sync");
        });
        assert_eq!(group.probe.syncs(), vec![1, 2]);
    }

    /// A sync of the journal that the rounds do not start, such as a
    /// flush's, fails when it fails the commits already landed and those
    /// after, until the database is re-opened.
    #[test]
    fn a_failed_sync_outside_the_rounds_fails_the_commits_landed_and_those_after() {
        let group = synced_group();
        let landed = group.begin().landed();
        let error = group
            .sync_journal(|| Err(io::Error::other("injected seal failure")))
            .expect_err("the sync's failure is returned");
        assert_eq!(error.to_string(), "injected seal failure");
        let error = landed
            .synced_by(|| panic!("a sync after a failed one"))
            .expect_err("a commit landed before the failure returned");
        assert!(
            error.to_string().contains("injected seal failure"),
            "{error}"
        );
        group
            .begin()
            .landed()
            .synced_by(|| panic!("a sync after a failed one"))
            .expect_err("a commit after the failure returned");

        group.reopened();
        let mut synced = false;
        group
            .begin()
            .landed()
            .synced_by(|| {
                synced = true;
                Ok(())
            })
            .expect("a commit once the database is re-opened");
        assert!(synced);
        assert_eq!(group.probe.syncs(), vec![3]);
    }

    /// A sync that panics fails its round, and holds up no commit after it.
    #[test]
    fn a_sync_that_panics_fails_its_round_and_holds_up_no_commit() {
        let group = synced_group();
        let landed = group.begin().landed();
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            landed.synced_by(|| panic!("the sync panics"))
        }));
        assert!(panicked.is_err(), "the sync did not run");
        let error = group
            .begin()
            .landed()
            .synced_by(|| panic!("a sync after a failed one"))
            .expect_err("a commit after a sync that panicked returned");
        assert!(error.to_string().contains("panicked"), "{error}");
    }
}
