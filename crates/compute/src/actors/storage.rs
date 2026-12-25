//! An awake actor's storage over its [`Writer`] (#115 / S-07, `statefull/v2.md` §5, §8): key/value reads and commits,
//! and SQLite over a VFS whose pages are volume keys.
//!
//! - **Pages.** Page `n` (0-based, [`PAGE`] bytes) is the key `n` as a big-endian `u32`; the file size is [`SIZE_KEY`].
//! - **Misses.** SQLite's VFS calls are synchronous and the volume client is async (user decision 2026-11-17, "page
//!   cache + retry"). A read of a page not in the cache fails the transaction; [`Storage::sql`] rolls it back, fetches
//!   the aligned [`super::volume::CHUNK_PAGES`] chunk around the page and runs the transaction again. The closure must therefore do
//!   nothing but SQL.
//! - **Commits.** Each committed transaction becomes one entry of its written pages (and size), and [`Storage::sql`]
//!   returns only once that entry has its quorum. Every commit returns only after its quorum, so a response that waits
//!   for its storage calls never precedes durability (the output gate). One entry holds at most
//!   [`super::volume::MAX_ENTRY_BYTES`], including the change envelopes.
// Each event commits its complete KV batch in one call. Sandboxed code (S-10) commits one transaction per storage op;
// pipelining them is a later measurement.
//! - **Pending pages.** A transaction's pages enter the cache before their entry commits. A commit that fails drops the
//!   database (cache and connection). A commit whose caller is cancelled may still commit later, so it fences the
//!   storage instead: every later call fails and the actor host claims the actor again, recovering from the slots.
//! - **Cache bound** (#119 / S-11). Once a transaction has ended (and its commit answered), the least recently used
//!   pages are evicted down to [`CACHE_PAGES`]. Never during one: a transaction touching more pages still finishes.
//!
//! An actor uses either the key/value calls or SQLite: a page key is 4 bytes, so a customer key could alias it.

use std::collections::BTreeMap;
use std::ffi::CString;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Once, PoisonError};

use bedrock_lib::crypto::CryptoError;
use bedrock_lib::volume as pb;
use rusqlite::{Connection, OpenFlags, Transaction};
use sqlite_plugin::flags::{AccessFlags, LockLevel, OpenKind, OpenOpts};
use sqlite_plugin::vars;
use sqlite_plugin::vfs::{RegisterOpts, Vfs, VfsHandle, VfsResult};
use tokio::sync::Notify;
use tonic::Status;
use zeroize::Zeroizing;

use super::crypto::{ActorKeyRing, crypto_error_to_volume};
use super::volume::{Error, Writer};

/// SQLite page size; set on every new database.
pub const PAGE: usize = 4096;
/// The key holding the database file's size in bytes, big-endian `u64`.
pub const SIZE_KEY: &[u8] = b"sqlite/size";
const VFS: &str = "bedrock";

/// An awake actor's storage. Clones share the writer and the database.
#[derive(Clone)]
pub struct Storage(Arc<Inner>);

struct Inner {
    writer: Writer,
    db: Mutex<Option<Db>>,
    /// Set once a commit's outcome is unknown to this storage (its caller was cancelled).
    fenced: AtomicBool,
    fenced_changed: Arc<Notify>,
    /// Held by a SQLite transaction until its commit answered: a later transaction never builds on pages that may
    /// not commit.
    sql: tokio::sync::Mutex<()>,
    keys: Arc<ActorKeyRing>,
}

/// Fences the storage when dropped armed: a commit future cancelled before its quorum answered.
struct Barrier<'a>(&'a Inner);

impl Drop for Barrier<'_> {
    fn drop(&mut self) {
        self.0.fenced.store(true, Ordering::Relaxed);
        self.0.fenced_changed.notify_waiters();
    }
}

impl Storage {
    pub(crate) fn new(writer: Writer, keys: Arc<ActorKeyRing>) -> Self {
        Storage(Arc::new(Inner {
            writer,
            db: Mutex::new(None),
            fenced: AtomicBool::new(false),
            fenced_changed: Arc::new(Notify::new()),
            sql: tokio::sync::Mutex::new(()),
            keys,
        }))
    }

    pub(crate) fn actor_keys(&self) -> &Arc<ActorKeyRing> {
        &self.0.keys
    }

    /// Drops cached plaintext SQLite pages and zeroizes unshared actor subkeys.
    pub(crate) fn evict_crypto_state(&self) {
        self.0.keys.clear_subkeys();
        *self.lock() = None;
    }

    fn handle_crypto_error(&self, err: &CryptoError) {
        if matches!(
            err,
            CryptoError::Revoked { .. } | CryptoError::RegionDenied { .. }
        ) {
            self.evict_crypto_state();
        }
    }

    /// Whether this storage may still be read and written: not fenced, and its writer serving.
    pub(crate) fn serving(&self) -> bool {
        !self.0.fenced.load(Ordering::Relaxed) && self.0.writer.serving()
    }

    /// Gives this storage up: an op still in its quorum has outlived its event.
    pub(crate) fn fence(&self) {
        drop(Barrier(&self.0));
    }

    pub(crate) async fn wait_stopped(&self) {
        let changed = self.0.fenced_changed.notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        if !self.serving() {
            return;
        }
        tokio::select! {
            biased;
            () = changed => {},
            () = self.0.writer.wait_stopped() => {},
        }
    }

    /// Notifiers fired on writer state/alarm changes and local storage fencing, without holding a `Storage` clone.
    pub(crate) fn notifiers(&self) -> (Arc<Notify>, Arc<Notify>) {
        (self.0.writer.changed(), self.0.fenced_changed.clone())
    }

    fn check(&self) -> Result<(), Error> {
        if self.0.fenced.load(Ordering::Relaxed) {
            return Err(Error::Fenced(
                "a commit's caller was cancelled before its quorum answered".into(),
            ));
        }
        Ok(())
    }

    /// The writer, once no other clone is left.
    pub(crate) fn into_writer(self) -> Option<Writer> {
        Arc::into_inner(self.0).map(|inner| inner.writer)
    }

    /// `keys` at the commit point or later; a missing key has no value.
    pub async fn get(&self, keys: Vec<Vec<u8>>) -> Result<Vec<pb::Value>, Error> {
        self.check()?;
        self.0.writer.read(keys).await
    }

    /// Ordered keys at the commit point or later; `more` means another page follows.
    pub async fn scan(&self, start: Vec<u8>, limit: u32) -> Result<(Vec<pb::Value>, bool), Error> {
        self.check()?;
        self.0.writer.scan(start, limit).await
    }

    /// The claim epoch this storage writes at: a later claim of the actor has a higher one.
    pub fn epoch(&self) -> u64 {
        self.0.writer.epoch()
    }

    /// The current acknowledged alarm, in Unix milliseconds.
    pub fn alarm_ms(&self) -> Option<u64> {
        self.0.writer.alarm_ms()
    }

    /// Commits `changes` as one entry; returns its sequence once two voting slots hold it.
    /// If the caller is cancelled before the answer, the storage fences: the entry may still commit.
    pub async fn commit(&self, changes: Vec<pb::Change>) -> Result<u64, Error> {
        self.commit_at(changes, bedrock_lib::wall_ms()).await
    }

    /// A built-in event's timestamp is sampled once and preserved in both the log and its stored records.
    pub async fn commit_at(
        &self,
        changes: Vec<pb::Change>,
        committed_at: u64,
    ) -> Result<u64, Error> {
        self.write_at(changes, None, committed_at).await
    }

    /// Commits state and an alarm clear (`None`) or reschedule atomically.
    pub async fn commit_with_alarm(
        &self,
        changes: Vec<pb::Change>,
        at_ms: Option<u64>,
    ) -> Result<u64, Error> {
        self.write(changes, Some(pb::Alarm { at_ms })).await
    }

    async fn write(
        &self,
        changes: Vec<pb::Change>,
        alarm: Option<pb::Alarm>,
    ) -> Result<u64, Error> {
        self.write_at(changes, alarm, bedrock_lib::wall_ms()).await
    }

    async fn write_at(
        &self,
        changes: Vec<pb::Change>,
        alarm: Option<pb::Alarm>,
        committed_at: u64,
    ) -> Result<u64, Error> {
        self.check()?;
        let barrier = Barrier(&self.0);
        let committed = self.0.writer.commit(changes, alarm, committed_at).await;
        std::mem::forget(barrier);
        committed
    }

    /// Runs `f` in a SQLite transaction and commits what it wrote as one entry; returns once that entry has its
    /// quorum. `f` may run more than once (see the module docs). An error of `f`'s own rolls the transaction back.
    pub async fn sql<R>(
        &self,
        f: impl Fn(&Transaction<'_>) -> rusqlite::Result<R>,
    ) -> Result<rusqlite::Result<R>, Error> {
        let committed = self.transaction(f, |_| None, None).await?;
        Ok(committed.map(|(result, _)| result))
    }

    /// [`Storage::sql`] under a [`deadline`] that covers SQLite's own commit too, but not the wait for the quorum; also
    /// returns the database's size in bytes as committed (#119 / S-11).
    pub async fn sql_until<R>(
        &self,
        at: tokio::time::Instant,
        f: impl Fn(&Transaction<'_>) -> rusqlite::Result<R>,
    ) -> Result<rusqlite::Result<(R, u64)>, Error> {
        self.transaction(f, |_| None, Some(at)).await
    }

    /// Commits SQLite pages and the alarm atomically; a failed transaction changes neither.
    pub async fn sql_with_alarm<R>(
        &self,
        f: impl Fn(&Transaction<'_>) -> rusqlite::Result<R>,
        at_ms: Option<u64>,
    ) -> Result<rusqlite::Result<R>, Error> {
        let alarm = Some(pb::Alarm { at_ms });
        let committed = self.transaction(f, |_| alarm, None).await?;
        Ok(committed.map(|(result, _)| result))
    }

    /// [`Storage::sql_with_alarm`] with the alarm `f` answers, read from what it wrote.
    pub async fn sql_then_alarm<R>(
        &self,
        f: impl Fn(&Transaction<'_>) -> rusqlite::Result<(R, Option<u64>)>,
    ) -> Result<rusqlite::Result<R>, Error> {
        let alarm = |(_, at_ms): &(R, Option<u64>)| Some(pb::Alarm { at_ms: *at_ms });
        let committed = self.transaction(f, alarm, None).await?;
        Ok(committed.map(|((result, _), _)| result))
    }

    /// [`Storage::sql_until`] with the alarm `f` answers, if it answers one: `None` leaves the alarm as it is.
    pub(crate) async fn sql_moving_alarm<R>(
        &self,
        at: Option<tokio::time::Instant>,
        f: impl Fn(&Transaction<'_>) -> rusqlite::Result<(R, Option<Option<u64>>)>,
    ) -> Result<rusqlite::Result<R>, Error> {
        let alarm = |(_, moved): &(R, Option<Option<u64>>)| moved.map(|at_ms| pb::Alarm { at_ms });
        let committed = self.transaction(f, alarm, at).await?;
        Ok(committed.map(|((result, _), _)| result))
    }

    /// Closes the SQLite connection between two transactions, and its settings with it. The committed pages stay cached.
    pub(crate) async fn close(&self) {
        let _serial = self.0.sql.lock().await;
        if let Some(db) = self.lock().as_mut() {
            db.connection = None;
        }
    }

    async fn transaction<R>(
        &self,
        f: impl Fn(&Transaction<'_>) -> rusqlite::Result<R>,
        alarm: impl Fn(&R) -> Option<pb::Alarm>,
        at: Option<tokio::time::Instant>,
    ) -> Result<rusqlite::Result<(R, u64)>, Error> {
        self.check()?;
        let _serial = self.0.sql.lock().await;
        // The transaction before may have fenced the storage while this one waited.
        self.check()?;
        // Reads for the transaction share its deadline; the quorum wait does not.
        let interrupted = || {
            Ok(Err(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_INTERRUPT),
                Some("the SQL time limit passed while reading pages".into()),
            )))
        };
        if self.lock().is_none() {
            let size = match within(at, self.get(vec![SIZE_KEY.to_vec()])).await {
                Some(size) => size?,
                None => return interrupted(),
            };
            let size = match size.first().and_then(|v| v.value.as_deref()) {
                None => 0,
                Some(bytes) => {
                    let raw = match within(at, self.0.keys.decrypt_meta(SIZE_KEY, bytes)).await {
                        Some(Ok(plain)) => plain,
                        Some(Err(err)) => {
                            self.handle_crypto_error(&err);
                            return Err(crypto_error_to_volume(err));
                        }
                        None => return interrupted(),
                    };
                    u64::from_be_bytes(raw.as_slice().try_into().map_err(|_| {
                        Error::Rpc(Status::data_loss("the SQLite size key is not 8 bytes"))
                    })?)
                }
            };
            let mut db = self.lock();
            if db.is_none() {
                *db = Some(Db::new(size));
            }
        }
        loop {
            let (outcome, pages) = {
                let mut guard = self.lock();
                let db = guard.as_mut().ok_or_else(|| {
                    Error::Fenced("SQLite storage was evicted while transaction was running".into())
                })?;
                (db.attempt(&f, at), db.pages.clone())
            };
            match outcome {
                Err(page) => {
                    // A failed transaction trims the pages it loaded too.
                    let values = match within(at, self.0.writer.read_chunk(page)).await {
                        Some(Ok(values)) => values,
                        read => {
                            lock(&pages).evict(CACHE_PAGES);
                            return match read {
                                Some(Err(error)) => Err(error),
                                _ => interrupted(),
                            };
                        }
                    };
                    let mut decrypted = Vec::with_capacity(values.len());
                    for value in values {
                        if let (Ok(n), Some(bytes)) =
                            (<[u8; 4]>::try_from(value.key.as_slice()), value.value)
                        {
                            let page_no = u32::from_be_bytes(n);
                            let plain =
                                match within(at, self.0.keys.decrypt_page(page_no, &bytes)).await {
                                    Some(Ok(plain)) => plain,
                                    Some(Err(err)) => {
                                        lock(&pages).evict(CACHE_PAGES);
                                        self.handle_crypto_error(&err);
                                        return Err(crypto_error_to_volume(err));
                                    }
                                    None => {
                                        lock(&pages).evict(CACHE_PAGES);
                                        return interrupted();
                                    }
                                };
                            decrypted.push((page_no, plain));
                        }
                    }
                    let mut pages = lock(&pages);
                    for (n, bytes) in decrypted {
                        if let std::collections::btree_map::Entry::Vacant(slot) =
                            pages.cached.entry(n)
                        {
                            slot.insert(bytes);
                        }
                        pages.touch(n);
                    }
                    if !pages.cached.contains_key(&page) {
                        pages.evict(CACHE_PAGES);
                        return Err(Error::Rpc(Status::data_loss(format!(
                            "SQLite page {page} lies within the file but has no value"
                        ))));
                    }
                }
                Ok((result, changes)) => {
                    let alarm = result.as_ref().ok().and_then(|(out, _)| alarm(out));
                    if result.is_ok() && (!changes.is_empty() || alarm.is_some()) {
                        let min_bytes: usize = changes.iter().fold(0usize, |acc, (key, value)| {
                            let value_len = value.as_ref().map_or(0, |plain| {
                                plain
                                    .len()
                                    .saturating_add(bedrock_lib::crypto::aead::MIN_CIPHERTEXT_LEN)
                            });
                            acc.saturating_add(key.len()).saturating_add(value_len)
                        });
                        if min_bytes > super::volume::MAX_ENTRY_BYTES {
                            drop(changes);
                            *self.lock() = None;
                            return Err(Error::TooLarge(min_bytes));
                        }
                        let changes = match encrypt_sql_changes(&self.0.keys, changes).await {
                            Ok(encrypted) => encrypted,
                            Err(err) => {
                                *self.lock() = None;
                                self.handle_crypto_error(&err);
                                return Err(crypto_error_to_volume(err));
                            }
                        };
                        if let Err(error) = self.write(changes, alarm).await {
                            // The pages are cached but not committed (too large, or the writer stopped): drop the
                            // database, so the next transaction reads the committed state from the slots.
                            *self.lock() = None;
                            return Err(error);
                        }
                    }
                    lock(&pages).evict(CACHE_PAGES);
                    return Ok(result);
                }
            }
        }
    }

    fn lock(&self) -> MutexGuard<'_, Option<Db>> {
        self.0.db.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Encrypts SQLite page and `SIZE_KEY` payloads before they reach `Writer::commit`.
async fn encrypt_sql_changes(
    keys: &ActorKeyRing,
    changes: Vec<SqlChange>,
) -> Result<Vec<pb::Change>, CryptoError> {
    let mut encrypted = Vec::with_capacity(changes.len());
    for (key, plain) in changes {
        let value = match plain {
            Some(plain) => {
                let sealed = if key == SIZE_KEY {
                    keys.encrypt_meta(SIZE_KEY, &plain).await?
                } else if let Ok(page_bytes) = <[u8; 4]>::try_from(key.as_slice()) {
                    let page_no = u32::from_be_bytes(page_bytes);
                    keys.encrypt_page(page_no, &plain).await?
                } else {
                    return Err(CryptoError::InvalidInput(
                        "unexpected non-SQLite key in SQLite transaction".into(),
                    ));
                };
                drop(plain);
                Some(sealed.into())
            }
            None => None,
        };
        encrypted.push(pb::Change { key, value });
    }
    Ok(encrypted)
}

/// `f`'s output, or `None` once `at` has passed.
async fn within<T>(at: Option<tokio::time::Instant>, f: impl Future<Output = T>) -> Option<T> {
    match at {
        Some(at) => {
            let left = at.saturating_duration_since(bedrock_lib::monotonic_now());
            tokio::time::timeout(left, f).await.ok()
        }
        None => Some(f.await),
    }
}

thread_local! {
    static GUARDED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static DEADLINE: std::cell::Cell<Option<tokio::time::Instant>> = const { std::cell::Cell::new(None) };
    /// The table a top-level INSERT names, set by the authorizer; `None` while a statement is prepared, until it names one.
    static TARGET: std::cell::RefCell<Option<String>> = const { std::cell::RefCell::new(Some(String::new())) };
    /// Whether a row with a row ID was inserted into [`TARGET`], set by the update hook.
    static INSERTED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Whether one of those rows had the row ID [`NO_ROW`].
    static INSERTED_NO_ROW: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// SQLite instructions between two checks of [`deadline`].
const CHECK_EVERY: i32 = 1000;

/// Whether the statement running under [`deadline`] must stop.
#[cfg(not(madsim))]
fn expired() -> bool {
    DEADLINE
        .get()
        .is_some_and(|at| bedrock_lib::monotonic_now() >= at)
}

#[cfg(madsim)]
thread_local! {
    /// The simulated clock stands still during synchronous SQL, so there a deadline is also a number of checks.
    static CHECKS: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
}

#[cfg(madsim)]
fn expired() -> bool {
    DEADLINE.get().is_some_and(|at| {
        CHECKS.set(CHECKS.get() + 1);
        CHECKS.get() > 10_000 || bedrock_lib::monotonic_now() >= at
    })
}

/// Runs `f`, whose statements SQLite interrupts (`SQLITE_INTERRUPT`) once `at` has passed (#119 / S-11), or under madsim
/// after a fixed number of instructions.
pub fn deadline<R>(at: tokio::time::Instant, f: impl FnOnce() -> R) -> R {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            DEADLINE.set(None);
        }
    }
    DEADLINE.set(Some(at));
    #[cfg(madsim)]
    CHECKS.set(0);
    let _reset = Reset;
    f()
}

/// Fails as an interrupted statement once the [`deadline`] has passed. SQLite counts instructions per statement, so a
/// run of short statements never reaches the progress handler.
pub(crate) fn in_time() -> rusqlite::Result<()> {
    if expired() {
        return Err(rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_INTERRUPT),
            None,
        ));
    }
    Ok(())
}

/// Runs `f`, whose statements are customer SQL (#118 / S-10): while it runs, statements prepared on this thread may not
/// name a table starting `_cf_` (the hidden tables), attach a database, control the transaction, create a temporary object
/// (it would live on this connection only, which closes on a page miss) or run a pragma outside [`PRAGMAS`]. SQLite asks
/// the authorizer while it prepares, on the calling thread. The authorizer never sees an `ALTER TABLE … RENAME`'s new
/// name, so a run that leaves more `_cf_` names in `connection`'s schema fails, which rolls its transaction back.
pub fn guarded<R>(
    connection: &Connection,
    f: impl FnOnce() -> rusqlite::Result<R>,
) -> rusqlite::Result<R> {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            GUARDED.set(false);
        }
    }
    let reserved = || {
        connection.query_row(
            "SELECT count(*) FROM sqlite_schema WHERE lower(substr(name, 1, 4)) = '_cf_'",
            [],
            |row| row.get::<_, i64>(0),
        )
    };
    let before = reserved()?;
    let result = {
        GUARDED.set(true);
        let _reset = Reset;
        f()?
    };
    if reserved()? != before {
        return Err(rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_AUTH),
            Some("not authorized: names starting _cf_ are reserved".into()),
        ));
    }
    Ok(result)
}

/// Prepares a statement under [`guarded`], so that [`inserted`] answers for it once it ran.
pub(crate) fn inserting<R>(prepare: impl FnOnce() -> R) -> R {
    INSERTED.set(false);
    INSERTED_NO_ROW.set(false);
    TARGET.set(None);
    let prepared = prepare();
    // Statements a virtual table prepares while this one runs name no target.
    TARGET.with_borrow_mut(|target| {
        target.get_or_insert_default();
    });
    prepared
}

/// SQLite's last row ID while the statement runs, until a row the statement itself inserted sets it.
const NO_ROW: i64 = i64::MIN;

fn set_last_insert_rowid(connection: &Connection, rowid: i64) {
    // SAFETY: the handle is this open connection's, used on its own thread.
    unsafe { rusqlite::ffi::sqlite3_set_last_insert_rowid(connection.handle(), rowid) };
}

/// Run right before the statement of the last [`inserting`], so that [`inserted`] can tell its own rows from its
/// triggers': SQLite restores the last row ID once a trigger ends. Returns the last row ID to pass to [`inserted`].
/// Only an INSERT runs with [`NO_ROW`], so only an INSERT that reads `last_insert_rowid()` itself would see it.
pub(crate) fn before_inserting(connection: &Connection) -> i64 {
    let before = connection.last_insert_rowid();
    if TARGET.with_borrow(|target| target.as_deref().is_some_and(|t| !t.is_empty())) {
        set_last_insert_rowid(connection, NO_ROW);
    }
    before
}

/// The last row ID the statement of the last [`inserting`] itself inserted: none for a table without row IDs, for an
/// UPSERT that updated, or for rows only its triggers inserted. A statement that set none gets back `before`, so later
/// statements see SQLite's own last row ID.
pub(crate) fn inserted(connection: &Connection, before: i64) -> rusqlite::Result<Option<i64>> {
    let target = TARGET.with_borrow(|target| target.clone().unwrap_or_default());
    let own = connection.last_insert_rowid() != NO_ROW || INSERTED_NO_ROW.get();
    if !own {
        set_last_insert_rowid(connection, before);
    }
    // The hook reports no insert into a virtual table, which has no root page. Such a table takes no UPSERT, so any row
    // it changed was inserted.
    let inserted = INSERTED.get() && own
        || !target.is_empty()
            && connection.changes() > 0
            && connection
                .prepare(
                    "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND rootpage = 0 AND name = ?",
                )?
                .exists([target])?;
    Ok(inserted.then(|| connection.last_insert_rowid()))
}

/// The pragmas customer SQL may run, as Cloudflare's, and `data_version`, which FTS5 reads itself.
const PRAGMAS: &[&str] = &[
    "data_version",
    "table_list",
    "table_info",
    "table_xinfo",
    "index_list",
    "index_info",
    "index_xinfo",
    "foreign_key_list",
    "foreign_key_check",
    "quick_check",
    "integrity_check",
    "optimize",
    "foreign_keys",
    "defer_foreign_keys",
    "case_sensitive_like",
    "ignore_check_constraints",
    "legacy_alter_table",
    "recursive_triggers",
    "reverse_unordered_selects",
];

/// The tables, indexes, triggers and views an action names; not its columns or functions.
fn names<'a>(action: &rusqlite::hooks::AuthAction<'a>) -> [Option<&'a str>; 2] {
    use rusqlite::hooks::AuthAction as A;
    match *action {
        A::CreateIndex {
            index_name: a,
            table_name: b,
        }
        | A::CreateTempIndex {
            index_name: a,
            table_name: b,
        }
        | A::DropIndex {
            index_name: a,
            table_name: b,
        }
        | A::DropTempIndex {
            index_name: a,
            table_name: b,
        }
        | A::CreateTrigger {
            trigger_name: a,
            table_name: b,
        }
        | A::CreateTempTrigger {
            trigger_name: a,
            table_name: b,
        }
        | A::DropTrigger {
            trigger_name: a,
            table_name: b,
        }
        | A::DropTempTrigger {
            trigger_name: a,
            table_name: b,
        } => [Some(a), Some(b)],
        A::CreateTable { table_name: a }
        | A::CreateTempTable { table_name: a }
        | A::DropTable { table_name: a }
        | A::DropTempTable { table_name: a }
        | A::Delete { table_name: a }
        | A::Insert { table_name: a }
        | A::Read { table_name: a, .. }
        | A::Update { table_name: a, .. }
        | A::AlterTable { table_name: a, .. }
        | A::Analyze { table_name: a }
        | A::CreateVtable { table_name: a, .. }
        | A::DropVtable { table_name: a, .. }
        | A::CreateView { view_name: a }
        | A::CreateTempView { view_name: a }
        | A::DropView { view_name: a }
        | A::DropTempView { view_name: a }
        | A::Reindex { index_name: a } => [Some(a), None],
        // `table_info(t)` and its kin name a table as the value.
        A::Pragma { pragma_value, .. } => [pragma_value, None],
        A::Unknown { arg1, arg2, .. } => [arg1, arg2],
        _ => [None, None],
    }
}

/// Installs the authorizer [`guarded`] relies on, the hook behind [`inserted`], and SQLite's defensive mode, which
/// refuses writes to the schema table.
pub fn restrict(connection: &mut Connection) -> rusqlite::Result<()> {
    use rusqlite::config::DbConfig;
    use rusqlite::hooks::{Action, AuthAction, AuthContext, Authorization};
    connection.set_db_config(DbConfig::SQLITE_DBCONFIG_DEFENSIVE, true)?;
    connection.update_hook(Some(|action, _: &str, table: &str, rowid| {
        if action == Action::SQLITE_INSERT
            && TARGET.with_borrow(|target| target.as_deref() == Some(table))
        {
            INSERTED.set(true);
            INSERTED_NO_ROW.set(INSERTED_NO_ROW.get() || rowid == NO_ROW);
        }
    }))?;
    connection.authorizer(Some(|context: AuthContext<'_>| {
        if !GUARDED.get() {
            return Authorization::Allow;
        }
        if let AuthAction::Insert { table_name } = context.action
            && context.accessor.is_none()
        {
            TARGET.with_borrow_mut(|target| {
                target.get_or_insert_with(|| table_name.to_owned());
            });
        }
        match context.action {
            AuthAction::Attach { .. }
            | AuthAction::Detach { .. }
            | AuthAction::Transaction { .. }
            | AuthAction::Savepoint { .. }
            | AuthAction::CreateTempTrigger { .. } => Authorization::Deny,
            // Creating any other temporary object inserts into that database's schema table, `temp.x` included.
            AuthAction::Insert { .. } if context.database_name == Some("temp") => {
                Authorization::Deny
            }
            // Others could change the journal, locking or page size the VFS relies on, or the schema's protection.
            AuthAction::Pragma { pragma_name, .. }
                if !PRAGMAS.iter().any(|p| pragma_name.eq_ignore_ascii_case(p)) =>
            {
                Authorization::Deny
            }
            action
                if names(&action).into_iter().flatten().any(|name| {
                    name.get(..4)
                        .is_some_and(|p| p.eq_ignore_ascii_case("_cf_"))
                }) =>
            {
                Authorization::Deny
            }
            _ => Authorization::Allow,
        }
    }))
}

/// Runs `f` in a transaction and commits it.
fn run<R>(
    connection: &mut Connection,
    f: &impl Fn(&Transaction<'_>) -> rusqlite::Result<R>,
) -> rusqlite::Result<R> {
    let tx = connection.transaction()?;
    let result = f(&tx)?;
    tx.commit()?;
    Ok(result)
}

/// One actor's SQLite file and its connection, opened on first use and again after a miss.
struct Db {
    connection: Option<Connection>,
    pages: Arc<Mutex<Pages>>,
    name: String,
}

impl Db {
    fn new(size: u64) -> Self {
        register();
        // Unique in the process, also across simulated nodes and seeds; the name never reaches output.
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let name = format!("actor-{}", NEXT.fetch_add(1, Ordering::Relaxed));
        let pages = Arc::new(Mutex::new(Pages::with_size(size)));
        lock(&FILES).insert(name.clone(), pages.clone());
        Db {
            connection: None,
            pages,
            name,
        }
    }

    fn connection(&mut self) -> rusqlite::Result<&mut Connection> {
        if self.connection.is_none() {
            let mut connection = Connection::open_with_flags_and_vfs(
                &self.name,
                OpenFlags::SQLITE_OPEN_READ_WRITE
                    | OpenFlags::SQLITE_OPEN_CREATE
                    | OpenFlags::SQLITE_OPEN_NO_MUTEX,
                VFS,
            )?;
            // Only the main database touches the VFS: the journal and temporary tables stay in memory, and one
            // connection holds the file.
            connection.execute_batch(&format!(
                "PRAGMA page_size = {PAGE}; PRAGMA journal_mode = MEMORY; PRAGMA temp_store = MEMORY;                  PRAGMA locking_mode = EXCLUSIVE; PRAGMA foreign_keys = ON;"
            ))?;
            restrict(&mut connection)?;
            connection.progress_handler(CHECK_EVERY, Some(expired))?;
            self.connection = Some(connection);
        }
        Ok(self.connection.as_mut().expect("opened above"))
    }

    /// Runs `f` in a transaction and commits it, both within the deadline `at`: its result and the committed size, with
    /// the changes to append, or the page it missed.
    fn attempt<R>(
        &mut self,
        f: &impl Fn(&Transaction<'_>) -> rusqlite::Result<R>,
        at: Option<tokio::time::Instant>,
    ) -> Result<Attempt<R>, u32> {
        let result = self.connection().and_then(|c| match at {
            // Also an attempt that waited for the SQL lock or a page past the deadline never starts.
            Some(at) => deadline(at, || in_time().and_then(|()| run(c, f))),
            None => run(c, f),
        });
        let mut pages = lock(&self.pages);
        match (pages.missing.take(), result) {
            // Whatever the transaction did, SQLite's state may have used the page it could not read: start again from
            // a new connection over the synced pages.
            (Some(page), _) => {
                pages.discard();
                drop(pages);
                self.connection = None;
                Err(page)
            }
            (None, Err(error)) => {
                pages.discard();
                drop(pages);
                // A failed run may have changed connection settings (pragmas) the rollback keeps.
                self.connection = None;
                Ok((Err(error), Vec::new()))
            }
            (None, Ok(result)) => {
                let changes = pages.sync();
                Ok((Ok((result, pages.size)), changes))
            }
        }
    }
}

/// A plaintext SQLite page or `SIZE_KEY` mutation, zeroized automatically on drop.
type SqlChange = (Vec<u8>, Option<Zeroizing<Vec<u8>>>);

/// A finished transaction: its result and the database's size, and the plaintext changes to encrypt and append.
type Attempt<R> = (rusqlite::Result<(R, u64)>, Vec<SqlChange>);

impl Drop for Db {
    fn drop(&mut self) {
        // The connection closes before its file leaves the VFS.
        self.connection = None;
        lock(&FILES).remove(&self.name);
    }
}

/// The open databases' pages by file name, for the VFS.
static FILES: Mutex<BTreeMap<String, Arc<Mutex<Pages>>>> = Mutex::new(BTreeMap::new());

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn register() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        let name = CString::new(VFS).expect("no NUL");
        if let Err(code) = sqlite_plugin::vfs::register_static(
            name,
            PagesVfs,
            RegisterOpts {
                make_default: false,
            },
        ) {
            panic!("registering the SQLite VFS failed: {code}");
        }
    });
}

/// A database file: pages read from the volume or written by this holder, and writes since the last sync.
#[derive(Default)]
struct Pages {
    cached: BTreeMap<u32, Zeroizing<Vec<u8>>>,
    /// Written since the last sync; `None` is a page a truncation removed.
    dirty: BTreeMap<u32, Option<Zeroizing<Vec<u8>>>>,
    size: u64,
    synced_size: u64,
    /// A page read that missed the cache, for [`Storage::sql`] to fetch.
    missing: Option<u32>,
    /// When each cached page was last read or stored, by [`Pages::tick`].
    used: BTreeMap<u32, u64>,
    tick: u64,
}

/// Cached pages kept between transactions: 64 MiB per awake actor.
pub const CACHE_PAGES: usize = 16_384;

impl Pages {
    fn with_size(size: u64) -> Self {
        Self {
            cached: BTreeMap::new(),
            dirty: BTreeMap::new(),
            size,
            synced_size: size,
            missing: None,
            used: BTreeMap::new(),
            tick: 0,
        }
    }

    fn touch(&mut self, page: u32) {
        self.tick += 1;
        self.used.insert(page, self.tick);
    }

    /// Drops the least recently used pages until at most `cap` remain; ties go to the lower page, so the order is
    /// deterministic.
    fn evict(&mut self, cap: usize) {
        let excess = self.cached.len().saturating_sub(cap);
        if excess == 0 {
            return;
        }
        let mut order: Vec<(u64, u32)> = self
            .cached
            .keys()
            .map(|p| (self.used.get(p).copied().unwrap_or(0), *p))
            .collect();
        order.sort_unstable();
        for (_, page) in order.into_iter().take(excess) {
            self.cached.remove(&page);
            self.used.remove(&page);
        }
    }

    /// Drops the writes since the last sync.
    fn discard(&mut self) {
        self.dirty.clear();
        self.size = self.synced_size;
    }

    /// Moves the writes since the last sync into the cache and returns them as plaintext changes, with the size if it changed.
    fn sync(&mut self) -> Vec<SqlChange> {
        let mut changes = Vec::with_capacity(self.dirty.len() + 1);
        for (page, bytes) in std::mem::take(&mut self.dirty) {
            let value = match bytes {
                Some(bytes) => {
                    let raw = Zeroizing::new(bytes.to_vec());
                    self.cached.insert(page, bytes);
                    self.touch(page);
                    Some(raw)
                }
                None => {
                    self.cached.remove(&page);
                    self.used.remove(&page);
                    None
                }
            };
            changes.push((page.to_be_bytes().to_vec(), value));
        }
        if !changes.is_empty() || self.size != self.synced_size {
            changes.push((
                SIZE_KEY.to_vec(),
                Some(Zeroizing::new(self.size.to_be_bytes().to_vec())),
            ));
            self.synced_size = self.size;
        }
        changes
    }
}

/// The VFS: every call works on the in-memory [`Pages`] of the file it opened.
struct PagesVfs;

struct File(Arc<Mutex<Pages>>);

impl VfsHandle for File {
    fn readonly(&self) -> bool {
        false
    }

    fn in_memory(&self) -> bool {
        false
    }
}

fn page_of(offset: usize, len: usize) -> Option<(u32, usize)> {
    let page = u32::try_from(offset / PAGE).ok()?;
    let within = offset % PAGE;
    (within + len <= PAGE).then_some((page, within))
}

impl Vfs for PagesVfs {
    type Handle = File;

    fn open(&self, path: Option<&str>, opts: OpenOpts) -> VfsResult<File> {
        if opts.kind() != OpenKind::MainDb {
            return Err(vars::SQLITE_CANTOPEN);
        }
        let pages = path
            .and_then(|path| lock(&FILES).get(path).cloned())
            .ok_or(vars::SQLITE_CANTOPEN)?;
        Ok(File(pages))
    }

    fn delete(&self, _path: &str) -> VfsResult<()> {
        Ok(())
    }

    fn access(&self, path: &str, _flags: AccessFlags) -> VfsResult<bool> {
        Ok(lock(&FILES).contains_key(path))
    }

    fn file_size(&self, file: &mut File) -> VfsResult<usize> {
        usize::try_from(lock(&file.0).size).map_err(|_| vars::SQLITE_IOERR_FSTAT)
    }

    fn truncate(&self, file: &mut File, size: usize) -> VfsResult<()> {
        let mut pages = lock(&file.0);
        let keep = size.div_ceil(PAGE) as u64;
        let end = pages.size.div_ceil(PAGE as u64);
        for page in keep..end {
            pages.dirty.insert(page as u32, None);
        }
        pages.size = size as u64;
        Ok(())
    }

    fn write(&self, file: &mut File, offset: usize, data: &[u8]) -> VfsResult<usize> {
        if !offset.is_multiple_of(PAGE) || data.len() != PAGE {
            return Err(vars::SQLITE_IOERR_WRITE);
        }
        let (page, _) = page_of(offset, data.len()).ok_or(vars::SQLITE_IOERR_WRITE)?;
        let mut pages = lock(&file.0);
        pages
            .dirty
            .insert(page, Some(Zeroizing::new(data.to_vec())));
        pages.size = pages.size.max((offset + PAGE) as u64);
        Ok(data.len())
    }

    fn read(&self, file: &mut File, offset: usize, data: &mut [u8]) -> VfsResult<usize> {
        let mut pages = lock(&file.0);
        if offset as u64 >= pages.size {
            return Ok(0);
        }
        let (page, within) = page_of(offset, data.len()).ok_or(vars::SQLITE_IOERR_READ)?;
        if !pages.dirty.contains_key(&page) && pages.cached.contains_key(&page) {
            pages.touch(page);
        }
        let bytes = match pages.dirty.get(&page) {
            Some(Some(bytes)) => bytes.as_slice(),
            Some(None) => return Ok(0),
            None => match pages.cached.get(&page) {
                Some(bytes) => bytes.as_slice(),
                None => {
                    pages.missing = Some(page);
                    return Err(vars::SQLITE_IOERR_READ);
                }
            },
        };
        let n = data.len().min(bytes.len().saturating_sub(within));
        data[..n].copy_from_slice(&bytes[within..within + n]);
        Ok(n)
    }

    fn lock(&self, _file: &mut File, _level: LockLevel) -> VfsResult<()> {
        Ok(())
    }

    fn unlock(&self, _file: &mut File, _level: LockLevel) -> VfsResult<()> {
        Ok(())
    }

    fn check_reserved_lock(&self, _file: &mut File) -> VfsResult<bool> {
        Ok(false)
    }

    fn close(&self, _file: File) -> VfsResult<()> {
        Ok(())
    }
}

#[cfg(test)]
#[path = "../../tests/unit/storage.rs"]
mod tests;
