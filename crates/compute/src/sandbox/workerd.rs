//! The workerd adapter: each loaded bundle runs in its own workerd child process, as V8 isolates, behind the bedrock
//! shim (`shim.js`), which turns an entrypoint call into the customer's `fetch` or `alarm` and its `env` and
//! `ctx.storage` calls into [`HostOp`]s.
//!
//! The transport is HTTP over two unix sockets in the bundle's directory:
//!
//! - `worker.sock` (workerd listens): one request per [`Call`]. A fetch is the customer's request with a `bedrock-call`
//!   header of JSON `{id, url, target, alarm}`; the answer is the customer's response, or a `bedrock-error` header and
//!   the exception's text.
//! - `host.sock` (the host listens; the shim's `HOST` binding): one POST per op whose body is the op's JSON, which
//!   names its call `id`, a newline, then the op's payload (a stub `fetch`'s request body). The answer is JSON, a stub's
//!   response, or a `bedrock-error` header and the error.
//!
//! An asset's answer is streamed with its `content-length`, so a read that fails closes the connection short and the
//! code's read of the body fails. It closes its connection too, and the call's end drops one still unread: workerd
//! itself keeps it while the event's `waitUntil` lasts.
//!
//! The process, its files and its sockets go when the [`Loaded`] is dropped. File and process access stays here.
//!
//! Limits (S-26, Linux only): a watchdog kills the process when its anonymous and swapped memory passes the bundle's
//! limit by [`RUNTIME_MB`], when its main thread burns the CPU stall limit without answering a ping, or when code an event
//! left behind (workerd's own `waitUntil`) keeps burning CPU with no call in progress. An rlimit set once it has
//! loaded catches a single allocation between two looks. workerd can enforce none of these itself.
// Adapter code: the bundle's files and the workerd child process are OS resources by design (B-23a); the module is not
// built under madsim.
#![allow(clippy::disallowed_methods, clippy::disallowed_types)]

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::io::Write;
use std::os::unix::fs::DirBuilderExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use bedrock_lib::deploy::Limit;
use bedrock_lib::volume as pb;
use futures_util::TryStreamExt;
use http_body_util::combinators::UnsyncBoxBody;
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::{Frame, Incoming};
use hyper_util::rt::TokioIo;
use prost::bytes::Bytes;
use serde::Deserialize;
use serde_json::json;
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{mpsc, watch};
use zeroize::{Zeroize, Zeroizing};

use super::{Bundle, Call, HostChannel, HostOp, HostReply, Loaded, Sandbox, Target, WorkerdConfig};
use crate::runtime::Error;

const SHIM: &str = include_str!("shim.js");
/// How long a new process may take to listen.
const START: Duration = Duration::from_secs(10);
/// How often the watchdog looks at a process that ran since its last look.
const WATCH: Duration = Duration::from_millis(100);
/// [`WATCH`] until it has loaded, with no rlimit yet: code can fill about 20 MiB in it, ten times that in [`WATCH`].
const WATCH_LOAD: Duration = Duration::from_millis(10);
/// The memory allowed above a bundle's limit for the runtime itself.
const RUNTIME_MB: u64 = 64;
/// The CPU a process burns after an answered ping before it is pinged again: more than a ping costs, so an idle process
/// is left alone.
const PING_AFTER: Duration = Duration::from_millis(20);
/// The CPU a process may burn after its last call ended, plus a tenth of the time since: garbage collection, not work.
const LEFT_BEHIND: Duration = Duration::from_secs(1);
/// Environment variables preserved for `workerd`; everything else (including host KMS credentials) is stripped.
const CHILD_ENV_ALLOWLIST: &[&str] = &["PATH", "TMPDIR", "TZ", "LANG", "LC_ALL"];

fn apply_clean_env(command: &mut Command) {
    command.env_clear();
    for key in CHILD_ENV_ALLOWLIST {
        if let Some(value) = std::env::var_os(key) {
            command.env(key, value);
        }
    }
}
/// Fixed child file descriptor carrying the RAM-only settings JSON (vars + decrypted secrets).
const SETTINGS_FD: libc::c_int = 3;
/// Directory passed to `workerd serve -I` so `embed "/<SETTINGS_FD>"` reads the inherited descriptor.
#[cfg(target_os = "linux")]
const SETTINGS_FD_DIR: &str = "/proc/self/fd";
/// Directory passed to `workerd serve -I` so `embed "/<SETTINGS_FD>"` reads the inherited descriptor.
#[cfg(not(target_os = "linux"))]
const SETTINGS_FD_DIR: &str = "/dev/fd";

pub struct Workerd {
    config: WorkerdConfig,
    next: AtomicU64,
    reclaim: std::sync::Once,
}

/// Creates an anonymous, RAM-only, close-on-exec file descriptor backed by `memfd_create`.
#[cfg(target_os = "linux")]
fn create_ram_file() -> std::io::Result<std::fs::File> {
    use std::os::fd::FromRawFd;
    // SAFETY: `memfd_create` takes a valid NUL-terminated name pointer and flags; returns a new owned fd or -1.
    let fd = unsafe { libc::memfd_create(c"bedrock-settings".as_ptr(), libc::MFD_CLOEXEC) };
    if fd < 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: `fd` is a newly created, open, exclusively owned descriptor returned by `memfd_create`.
    Ok(unsafe { std::fs::File::from_raw_fd(fd) })
}

/// Creates an immediately unlinked, close-on-exec POSIX shared-memory descriptor on non-Linux Unix.
#[cfg(not(target_os = "linux"))]
fn create_ram_file() -> std::io::Result<std::fs::File> {
    use std::os::fd::{AsRawFd, FromRawFd};
    static NEXT_SHM: AtomicU64 = AtomicU64::new(0);
    loop {
        // Keep the name within macOS's 31-byte PSHMNAMLEN limit.
        let name = std::ffi::CString::new(format!(
            "/bs{:x}-{:x}",
            std::process::id(),
            NEXT_SHM.fetch_add(1, Ordering::Relaxed)
        ))
        .expect("shm name contains no interior NUL");
        // SAFETY: `name` is a valid NUL-terminated C string; `shm_open` returns a new owned fd or -1.
        let fd = unsafe {
            libc::shm_open(
                name.as_ptr(),
                libc::O_RDWR | libc::O_CREAT | libc::O_EXCL,
                0o600,
            )
        };
        if fd < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::AlreadyExists {
                continue;
            }
            return Err(err);
        }
        // SAFETY: `fd` is a newly created, open, exclusively owned descriptor returned by `shm_open`.
        let file = unsafe { std::fs::File::from_raw_fd(fd) };
        // Unlink immediately so the shared-memory object has no persistent name.
        // SAFETY: `name` is a valid NUL-terminated C string.
        let _ = unsafe { libc::shm_unlink(name.as_ptr()) };
        // Ensure the original fd is close-on-exec; only `SETTINGS_FD` is inherited in `pre_exec`.
        // SAFETY: `file` owns a valid open descriptor.
        if unsafe { libc::fcntl(file.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC) } < 0 {
            return Err(std::io::Error::last_os_error());
        }
        return Ok(file);
    }
}

/// Overwrites a RAM-only settings descriptor's contents with zeros, truncates it to zero bytes, and closes it.
fn scrub_and_close(mut file: std::fs::File) {
    use std::io::{Seek, SeekFrom};
    use std::os::fd::AsRawFd;
    let len = file
        .metadata()
        .map(|m| m.len())
        .or_else(|_| file.seek(SeekFrom::End(0)))
        .unwrap_or(0);
    if len > 0 && file.seek(SeekFrom::Start(0)).is_ok() {
        let zeros = [0u8; 4096];
        let mut remaining = len;
        while remaining > 0 {
            let chunk = remaining.min(zeros.len() as u64) as usize;
            if file.write_all(&zeros[..chunk]).is_err() {
                break;
            }
            remaining -= chunk as u64;
        }
    }
    // SAFETY: `file` owns a valid open descriptor for the duration of this call.
    while unsafe { libc::ftruncate(file.as_raw_fd(), 0) } < 0
        && std::io::Error::last_os_error().raw_os_error() == Some(libc::EINTR)
    {}
    drop(file);
}

/// RAII wrapper around the RAM-only settings descriptor that scrubs and closes it on drop.
struct SettingsFd(Option<std::fs::File>);

impl SettingsFd {
    fn new(contents: &[u8]) -> std::io::Result<Self> {
        use std::io::{Seek, SeekFrom};
        let mut settings = Self(Some(create_ram_file()?));
        let file = settings.0.as_mut().expect("settings fd open");
        file.write_all(contents)?;
        file.seek(SeekFrom::Start(0))?;
        Ok(settings)
    }

    fn as_raw_fd(&self) -> libc::c_int {
        use std::os::fd::AsRawFd;
        self.0.as_ref().expect("settings fd open").as_raw_fd()
    }
}

impl Drop for SettingsFd {
    fn drop(&mut self) {
        if let Some(file) = self.0.take() {
            scrub_and_close(file);
        }
    }
}

/// Removes the bundle directories of hosts that are gone (a crash runs no `Drop`); a live host's stay.
fn reclaim(root: &Path) {
    let Ok(entries) = std::fs::read_dir(root) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let pid = name.to_str().and_then(|n| {
            n.strip_prefix('b')?
                .split_once('-')?
                .0
                .parse::<libc::pid_t>()
                .ok()
        });
        // SAFETY: signal 0 only checks that the process exists.
        let gone = |pid| unsafe { libc::kill(pid, 0) } != 0
            && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH);
        if let Some(pid) = pid
            && pid > 0
            && gone(pid)
        {
            let _ = std::fs::remove_dir_all(entry.path());
        }
    }
}

impl Workerd {
    pub fn new(config: WorkerdConfig) -> Self {
        Self {
            config,
            next: AtomicU64::new(0),
            reclaim: std::sync::Once::new(),
        }
    }
}

fn io(context: &str) -> impl Fn(std::io::Error) -> Error + '_ {
    move |e| Error::Handler(format!("workerd {context}: {e}"))
}

/// The calls in progress. A call's `watch` closes when its entry goes.
type Calls = Arc<Mutex<BTreeMap<u64, (Arc<dyn HostChannel>, watch::Sender<()>)>>>;

#[async_trait]
impl Sandbox for Workerd {
    async fn launch(&self, bundle: Arc<Bundle>) -> Result<Arc<dyn Loaded>, Error> {
        // Written into the config below as Cap'n Proto strings.
        let root = self
            .config
            .dir
            .to_str()
            .filter(|d| !d.chars().any(|c| c == '"' || c == '\\' || c.is_control()));
        let Some(root) = root else {
            return Err(Error::Handler(format!(
                "workerd.dir {:?} cannot be written into workerd's config",
                self.config.dir
            )));
        };
        std::fs::create_dir_all(root).map_err(io("directory"))?;
        // Another user able to rename in it could swap a bundle's directory for their own.
        use std::os::unix::fs::MetadataExt;
        let meta = std::fs::symlink_metadata(root).map_err(io("directory"))?;
        // SAFETY: geteuid has no preconditions.
        if !meta.is_dir() || meta.uid() != unsafe { libc::geteuid() } || meta.mode() & 0o022 != 0 {
            return Err(Error::Handler(format!(
                "workerd.dir {root:?} must be a directory of this user that no one else can write"
            )));
        }
        // Without it the watchdog would see nothing and enforce nothing.
        if cfg!(target_os = "linux") && cpu(std::process::id()).is_none() {
            return Err(Error::Handler(
                "cannot enforce limits: /proc/<pid>/task/<pid>/schedstat is unreadable (CONFIG_SCHED_INFO)"
                    .into(),
            ));
        }
        self.reclaim.call_once(|| reclaim(Path::new(root)));
        // Short names: the socket paths must fit in 107 bytes. Created anew and private, so never another launch's or
        // another host's.
        let dir = loop {
            let dir = self.config.dir.join(format!(
                "b{}-{}",
                std::process::id(),
                self.next.fetch_add(1, Ordering::Relaxed)
            ));
            // A unix socket path is at most 107 bytes; `worker.sock` is the longer one.
            if dir.join("worker.sock").as_os_str().len() > 107 {
                return Err(Error::Handler(format!(
                    "workerd.dir {root:?} is too long for the bundles' socket paths"
                )));
            }
            match std::fs::DirBuilder::new().mode(0o700).create(&dir) {
                Ok(()) => break dir,
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(e) => return Err(io("directory")(e)),
            }
        };
        // Owns the directory, server and child from here: a failed launch drops it, which cleans up.
        let mut process = Process {
            dir,
            child: Arc::default(),
            stopped: Arc::default(),
            calls: Calls::default(),
            next: Arc::default(),
            server: None,
            watchdog: None,
            reported: AtomicBool::new(false),
        };
        let dir = process.dir.clone();
        let settings = &bundle.settings;
        let date = if settings.compatibility_date.is_empty() {
            &self.config.compatibility_date
        } else {
            &settings.compatibility_date
        };
        // Written into the config below: anything but a date could add to it.
        if !bedrock_lib::deploy::is_date(date) {
            return Err(Error::Handler(format!(
                "invalid compatibility date {date:?}"
            )));
        }
        let limits = settings.limits.unwrap_or_default();
        let memory = u64::from(limits.memory_mb());
        // Secrets are merged solely into a RAM-only descriptor for this isolate; never written to disk or logged.
        let merged_vars = bundle.secrets.merge_vars(&settings.vars);
        let mut env = json!({
            "vars": merged_vars.as_map(),
            "bindings": settings.bindings.iter().map(|b| json!({
                "name": b.name, "durable_object": b.durable_object, "region": b.region, "d1": b.d1,
                "kv": b.kv, "queue": b.queue, "workflow": b.workflow,
                "assets": b.assets,
            })).collect::<Vec<_>>(),
        });
        let env_bytes = Zeroizing::new(env.to_string().into_bytes());
        if let Some(vars) = env
            .get_mut("vars")
            .and_then(serde_json::Value::as_object_mut)
        {
            for value in vars.values_mut() {
                if let serde_json::Value::String(mut text) = std::mem::take(value) {
                    text.zeroize();
                }
            }
        }
        drop(merged_vars);
        let settings_fd = SettingsFd::new(&env_bytes).map_err(io("settings"))?;
        drop(env_bytes);
        for (name, contents) in [
            ("shim.js", SHIM.as_bytes()),
            ("user.js", bundle.code.as_ref()),
            ("config.capnp", config(&dir, date, memory).as_bytes()),
        ] {
            std::fs::write(dir.join(name), contents).map_err(io("files"))?;
        }
        let listener = UnixListener::bind(dir.join("host.sock")).map_err(io("host socket"))?;
        process.server = Some(tokio::spawn(serve(listener, process.calls.clone())));
        let log = std::fs::File::create(dir.join("log")).map_err(io("log"))?;
        let mut command = Command::new(&self.config.binary);
        command
            .arg("serve")
            .arg("-I")
            .arg(SETTINGS_FD_DIR)
            .arg(dir.join("config.capnp"))
            .arg("--experimental")
            .stdin(Stdio::null())
            .stdout(log.try_clone().map_err(io("log"))?)
            .stderr(log);
        apply_clean_env(&mut command);
        configure_child(&mut command, settings_fd.as_raw_fd());
        let child = command.spawn().map_err(io("spawn"))?;
        let pid = child.id();
        *process.lock() = Some(child);
        if cfg!(target_os = "linux") {
            process.watchdog = Some(tokio::spawn(watchdog(
                pid,
                process.child.clone(),
                process.stopped.clone(),
                process.dir.clone(),
                process.next.clone(),
                process.calls.clone(),
                (memory + RUNTIME_MB) << 10,
                limits.cpu_stall(),
            )));
        }
        let deadline = bedrock_lib::monotonic_now() + START;
        let sock = process.dir.join("worker.sock");
        while UnixStream::connect(&sock).await.is_err() {
            if !process.alive() || bedrock_lib::monotonic_now() > deadline {
                drop(settings_fd);
                return Err(process.not_started().await);
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        // workerd has embedded the RAM-only settings descriptor into isolate memory; scrub and close it now.
        drop(settings_fd);
        // It listens before it has run the bundle's top level: wait for that too, so a kill while loading fails the
        // launch. The stall limit runs out first, so code that spins there is stopped by it, not retried on another host.
        let deadline = deadline + limits.cpu_stall();
        let loaded = tokio::time::timeout_at(deadline, ping(&process.dir)).await;
        if !matches!(loaded, Ok(Ok(()))) {
            return Err(process.not_started().await);
        }
        // Not before: a process may listen before V8 has mapped its half a GiB, which would then count against it.
        backstop(pid, memory);
        Ok(Arc::new(process))
    }
}

/// Limits the process's data segment to what it has mapped once loaded plus twice its limit and 256 MiB, as a
/// backstop: it counts mapped bytes, well above the used ones the watchdog counts.
#[cfg(target_os = "linux")]
fn backstop(pid: u32, memory_mb: u64) {
    let Some(mapped) = status_kib(pid, &["VmData:"]) else {
        return;
    };
    let bytes = (mapped + ((2 * memory_mb + 256) << 10)) << 10;
    let limit = libc::rlimit {
        rlim_cur: bytes,
        rlim_max: bytes,
    };
    // SAFETY: prlimit reads `limit` and writes nothing; the pid is this host's unreaped child.
    if unsafe {
        libc::prlimit(
            pid.cast_signed(),
            libc::RLIMIT_DATA,
            &limit,
            std::ptr::null_mut(),
        )
    } != 0
    {
        tracing::warn!(error = %std::io::Error::last_os_error(), "limiting workerd's memory failed");
    }
}

#[cfg(not(target_os = "linux"))]
fn backstop(_: u32, _: u64) {}

/// The sum of the fields of `/proc/{pid}/status` named in `fields`, in KiB.
fn status_kib(pid: u32, fields: &[&str]) -> Option<u64> {
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    let values = status.lines().filter_map(|line| {
        let mut words = line.split_whitespace();
        fields
            .contains(&words.next()?)
            .then(|| words.next()?.parse::<u64>().ok())?
    });
    Some(values.sum())
}

/// The CPU time of the main thread, which runs the code.
fn cpu(pid: u32) -> Option<Duration> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/task/{pid}/schedstat")).ok()?;
    Some(Duration::from_nanos(
        stat.split_whitespace().next()?.parse().ok()?,
    ))
}

/// An empty request, answered once the isolate has run the bundle's top level and is not stalled.
async fn ping(dir: &Path) -> Result<(), Error> {
    let request = pb::HttpRequest {
        method: "POST".into(),
        url: "http://ping/".into(),
        ..Default::default()
    };
    send(dir, &Target::Worker, request, json!({ "ping": true })).await?;
    Ok(())
}

/// Kills the process once it passes a limit, noting which; ends with the process.
#[allow(clippy::too_many_arguments)] // What it watches, and the limits.
async fn watchdog(
    pid: u32,
    child: Arc<Mutex<Option<Child>>>,
    stopped: Arc<OnceLock<Limit>>,
    dir: PathBuf,
    started: Arc<AtomicU64>,
    calls: Calls,
    memory_kib: u64,
    stall: Duration,
) {
    let kill = |limit: Limit| {
        let _ = stopped.set(limit);
        // A no-op once the child is reaped, so never another process.
        if let Some(child) = child
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_mut()
        {
            let _ = child.kill();
        }
    };
    let (mut seen, mut answered) = (Duration::ZERO, Duration::ZERO);
    // Dropped with the process, which aborts it.
    let mut pinged: Option<(tokio::task::JoinSet<()>, Duration)> = None;
    // The calls started so far (`MAX` while any runs), and when and at what CPU time the last one ended at the latest.
    let (mut count, mut last) = (0, None);
    loop {
        let loading = answered.is_zero();
        tokio::time::sleep(if loading { WATCH_LOAD } else { WATCH }).await;
        let exited = child
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_mut()
            .is_none_or(|child| !matches!(child.try_wait(), Ok(None)));
        if exited {
            return;
        }
        // A host out of file descriptors cannot look, and looks again.
        let Some(now) = cpu(pid) else { continue };
        if pinged
            .as_mut()
            .is_some_and(|(ping, _)| ping.try_join_next().is_some())
        {
            pinged = None;
            answered = now;
        }
        let idle = calls
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty();
        let begun = if idle {
            started.load(Ordering::Relaxed)
        } else {
            u64::MAX
        };
        if std::mem::replace(&mut count, begun) != begun || !idle {
            last = Some((bedrock_lib::monotonic_now(), now));
        }
        // Nothing ran, so nothing was allocated or stalled.
        let before = std::mem::replace(&mut seen, now);
        if before == now {
            continue;
        }
        if status_kib(pid, &["RssAnon:", "VmSwap:"]).is_some_and(|used| used > memory_kib) {
            return kill(Limit::Memory);
        }
        if last.is_some_and(|(at, then)| now.saturating_sub(then) > LEFT_BEHIND + at.elapsed() / 10)
        {
            return kill(Limit::Cpu);
        }
        match &pinged {
            // Over it at the last look too: a host that was held up itself has read an answer by now.
            Some((_, sent)) if before.saturating_sub(*sent) > stall => return kill(Limit::Cpu),
            // Until it has its socket it runs no code of the bundle.
            None if (answered.is_zero() || now.saturating_sub(answered) > PING_AFTER)
                && dir.join("worker.sock").exists() =>
            {
                let dir = dir.clone();
                let mut task = tokio::task::JoinSet::new();
                // Only an answer ends it: a stalled process refuses connections once its queue is full.
                task.spawn(async move {
                    while ping(&dir).await.is_err() {
                        tokio::time::sleep(WATCH).await;
                    }
                });
                pinged = Some((task, now));
            }
            _ => {}
        }
    }
}

/// Configures the forked child before exec: maps the RAM-only settings descriptor onto [`SETTINGS_FD`], and on Linux
/// disables core dumps and ties the child's lifetime to this host thread (`PR_SET_PDEATHSIG`).
///
/// Linux ties `PR_SET_PDEATHSIG` to the thread that spawns the child: a launch on a thread that exits first loses its
/// process, which the next call finds dead and launches again. On non-Linux Unix (macOS development), children have no
/// `PR_SET_PDEATHSIG` and may outlive SIGKILL.
fn configure_child(command: &mut Command, settings_fd: libc::c_int) {
    use std::os::unix::process::CommandExt;
    #[cfg(target_os = "linux")]
    let host = std::process::id();
    // SAFETY: between fork and exec the closure makes only async-signal-safe calls and does not allocate.
    unsafe {
        command.pre_exec(move || {
            #[cfg(target_os = "linux")]
            {
                // No core file of a process the backstop aborts: it holds a tenant's memory. A piped `core_pattern`
                // ignores this limit (docs/deployment/security.md, "Compute hosts: core dumps").
                let none = libc::rlimit {
                    rlim_cur: 0,
                    rlim_max: 0,
                };
                if libc::setrlimit(libc::RLIMIT_CORE, &none) != 0
                    || libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) != 0
                {
                    return Err(std::io::Error::last_os_error());
                }
                // The host may have died before the prctl took effect.
                if libc::getppid() as u32 != host {
                    return Err(std::io::Error::from_raw_os_error(libc::ESRCH));
                }
            }
            if settings_fd == SETTINGS_FD {
                // `dup2(fd, fd)` is a no-op and preserves `FD_CLOEXEC`; clear it explicitly.
                if libc::fcntl(SETTINGS_FD, libc::F_SETFD, 0) < 0 {
                    return Err(std::io::Error::last_os_error());
                }
            } else {
                loop {
                    if libc::dup2(settings_fd, SETTINGS_FD) >= 0 {
                        break;
                    }
                    let err = std::io::Error::last_os_error();
                    if err.raw_os_error() != Some(libc::EINTR) {
                        return Err(err);
                    }
                }
            }
            Ok(())
        });
    }
}

/// The workerd config: the shim as the main module, the bundle beside it, and the host as the `HOST` service.
fn config(dir: &Path, date: &str, memory_mb: u64) -> String {
    let dir = dir.display();
    // Below the limit, so V8 collects before the watchdog's line. Every collection is a full one: a young one leaves the
    // buffers of dropped bodies unfreed, gigabytes of them.
    let old_space = memory_mb * 3 / 4;
    format!(
        r#"using Workerd = import "/workerd/workerd.capnp";
const config :Workerd.Config = (
  services = [
    (name = "main", worker = (
      modules = [
        (name = "shim.js", esModule = embed "shim.js"),
        (name = "user.js", esModule = embed "user.js"),
      ],
      compatibilityDate = "{date}",
      compatibilityFlags = ["nodejs_compat"],
      bindings = [
        (name = "HOST", service = "host"),
        (name = "BEDROCK", json = embed "/{SETTINGS_FD}"),
      ],
    )),
    (name = "host", external = (address = "unix:{dir}/host.sock", http = ())),
  ],
  sockets = [(name = "http", address = "unix:{dir}/worker.sock", http = (), service = "main")],
  v8Flags = ["--max-old-space-size={old_space}", "--gc-global"],
);
"#
    )
}

struct Process {
    dir: PathBuf,
    child: Arc<Mutex<Option<Child>>>,
    /// The limit the watchdog killed it for.
    stopped: Arc<OnceLock<Limit>>,
    calls: Calls,
    next: Arc<AtomicU64>,
    server: Option<tokio::task::JoinHandle<()>>,
    watchdog: Option<tokio::task::JoinHandle<()>>,
    /// Whether [`Process::own_death`] has warned of it.
    reported: AtomicBool,
}

impl Process {
    fn lock(&self) -> std::sync::MutexGuard<'_, Option<Child>> {
        self.child.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The limit a process that died on its own passed, read from its log: V8 at its heap cap, or an allocation the
    /// backstop refused. A death with no such sign is warned of, once. `None` while it runs.
    fn own_death(&self) -> Option<Limit> {
        use std::io::{Read, Seek, SeekFrom};
        let status = self.lock().as_mut()?.try_wait().ok()??;
        let mut tail = Vec::new();
        if let Ok(mut log) = std::fs::File::open(self.dir.join("log")) {
            let end = log.seek(SeekFrom::End(0)).unwrap_or_default();
            let _ = log.seek(SeekFrom::Start(end.saturating_sub(64 << 10)));
            let _ = log.read_to_end(&mut tail);
        }
        let tail = String::from_utf8_lossy(&tail);
        let limit = [
            "JavaScript heap out of memory",
            "Fatal process out of memory",
            "Fatal JavaScript out of memory",
            "Cannot allocate memory",
        ]
        .iter()
        .any(|sign| tail.contains(sign))
        .then_some(Limit::Memory);
        if limit.is_none() && !self.reported.swap(true, Ordering::Relaxed) {
            // The last few KiB are enough to tell why.
            let end = &tail[tail.floor_char_boundary(tail.len().saturating_sub(4 << 10))..];
            tracing::warn!(%status, log = %end, "workerd died without passing a limit");
        }
        limit
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        // One that died since its last call is told of here, before it is killed below.
        if self.stopped.get().is_none() {
            self.own_death();
        }
        if let Some(mut child) = self.lock().take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        for task in [&self.server, &self.watchdog].into_iter().flatten() {
            task.abort();
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// Removes a call from the map when it ends, so its late ops are refused.
struct Registered<'a>(&'a Calls, u64);

impl Drop for Registered<'_> {
    fn drop(&mut self) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.1);
    }
}

/// Marks a 101 between the shim and this host, both ways (#267). Forging it opens nothing: the host knows whether an
/// object accepted the client's WebSocket.
const UPGRADED: &str = "bedrock-upgraded";

/// Hop-by-hop and framing headers, which each HTTP hop sets for itself.
fn hop(name: &str) -> bool {
    [
        "connection",
        "content-length",
        "transfer-encoding",
        "keep-alive",
        "upgrade",
        "te",
        "trailer",
    ]
    .iter()
    .any(|h| name.eq_ignore_ascii_case(h))
}

#[async_trait]
impl Loaded for Process {
    fn alive(&self) -> bool {
        matches!(self.lock().as_mut().map(Child::try_wait), Some(Ok(None)))
    }

    async fn limit_hit(&self) -> Option<Limit> {
        if let Some(limit) = self.stopped.get() {
            return Some(*limit);
        }
        self.own_death()
    }

    async fn release(&self, target: &Target) {
        let release = pb::HttpRequest {
            method: "POST".into(),
            url: "http://release/".into(),
            ..Default::default()
        };
        // Idempotent, so retried; a lost release keeps only memory, as the next wake is a new instance.
        for attempt in 1..=3 {
            match self
                .send(target, release.clone(), json!({ "release": true }))
                .await
            {
                Ok(_) => return,
                Err(error) if attempt == 3 => {
                    tracing::warn!(%error, "releasing a Durable Object instance failed")
                }
                Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
            }
        }
    }

    async fn call(
        &self,
        target: &Target,
        call: Call,
        host: Arc<dyn HostChannel>,
    ) -> Result<pb::HttpResponse, Error> {
        let event = |url: &str| pb::HttpRequest {
            method: "POST".into(),
            url: url.into(),
            ..Default::default()
        };
        let (request, mut meta) = match call {
            Call::Fetch(request) => {
                let upgrade = request.socket.as_ref().map(|socket| &socket.id);
                let meta = json!({ "upgrade": upgrade });
                (request, meta)
            }
            Call::Rpc { method, args } => (
                pb::HttpRequest {
                    body: args,
                    ..event("http://rpc/")
                },
                json!({ "rpc": method }),
            ),
            Call::Alarm(at) => (event("http://alarm/"), json!({ "alarm": at })),
            Call::Socket(socket) => {
                let close = socket.close.unwrap_or(pb::SocketClose {
                    // As in browsers: the peer named none.
                    code: 1005,
                    reason: String::new(),
                });
                let frame = socket.frame.unwrap_or_default();
                let connection = socket.connection.unwrap_or_default();
                let meta = json!({ "socket": {
                    "id": connection.id,
                    "tags": connection.tags,
                    "kind": socket.kind,
                    "text": frame.text,
                    "attachment": String::from_utf8_lossy(&socket.attachment),
                    "code": close.code,
                    "reason": close.reason,
                } });
                let request = pb::HttpRequest {
                    body: frame.data,
                    ..event("http://socket/")
                };
                (request, meta)
            }
            Call::Queue(batch) => {
                // The bodies travel in the request body, as they may be larger than a header holds.
                let messages: Vec<_> = batch
                    .messages
                    .iter()
                    .map(|m| {
                        let content_type = m.content_type.name();
                        json!({ "id": m.id, "type": content_type, "time": m.sent_ms, "attempts": m.attempts,
                            "len": m.body.len() })
                    })
                    .collect();
                let mut request = event("http://queue/");
                request.body = batch
                    .messages
                    .iter()
                    .flat_map(|m| m.body.iter().copied())
                    .collect();
                (
                    request,
                    json!({ "queue": { "name": batch.queue, "messages": messages } }),
                )
            }
            Call::Scheduled { cron, at } => (
                event("http://scheduled/"),
                json!({ "scheduled": { "cron": cron, "time": at } }),
            ),
        };
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        self.calls
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(id, (host, watch::channel(()).0));
        let _registered = Registered(&self.calls, id);
        meta["id"] = json!(id);
        self.send(target, request, meta).await
    }
}

impl Process {
    /// Gives a process that broke a connection the time to exit, if it is dying.
    async fn exiting(&self) {
        for _ in 0..20 {
            if !self.alive() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Why this process did not start. A bundle workerd cannot start makes it exit, naming the bundle's service. It names
    /// that in warnings too, so a process that was killed or still runs is the host's failure whatever its log says.
    async fn not_started(&self) -> Error {
        self.exiting().await;
        if let Some(limit) = self.limit_hit().await {
            return Error::Limit(limit);
        }
        let log = std::fs::read(self.dir.join("log")).unwrap_or_default();
        let log = String::from_utf8_lossy(&log);
        // The code may have logged any amount before it failed.
        let log = log[log.floor_char_boundary(log.len().saturating_sub(4 << 10))..].trim();
        let status = self.lock().as_mut().map(Child::try_wait);
        let exited = matches!(status, Some(Ok(Some(status))) if status.code().is_some());
        if exited && log.contains("service main: ") {
            Error::Start(log.to_owned())
        } else {
            Error::Handler(format!("workerd did not start: {log}"))
        }
    }

    /// [`send`] to this process. A broken connection is answered once a dying process has exited, so that
    /// [`Loaded::alive`] and [`Loaded::limit_hit`] know.
    async fn send(
        &self,
        target: &Target,
        request: pb::HttpRequest,
        meta: serde_json::Value,
    ) -> Result<pb::HttpResponse, Error> {
        let sent = send(&self.dir, target, request, meta).await;
        if sent.is_err() {
            self.exiting().await;
        }
        let (mut parts, body) = sent?;
        if parts.headers.contains_key("bedrock-error") {
            return Err(Error::Handler(String::from_utf8_lossy(&body).into_owned()));
        }
        // workerd cannot answer a plain request with a 101.
        let upgraded = parts.headers.remove(UPGRADED).is_some();
        Ok(pb::HttpResponse {
            status: if upgraded {
                101
            } else {
                parts.status.as_u16().into()
            },
            headers: headers(&parts.headers),
            body: body.to_vec(),
            ..Default::default()
        })
    }
}

/// One request to the shim of the process in `dir`; `meta` gains the target and the customer's URL.
async fn send(
    dir: &Path,
    target: &Target,
    request: pb::HttpRequest,
    mut meta: serde_json::Value,
) -> Result<(hyper::http::response::Parts, Bytes), Error> {
    let target = match target {
        Target::Worker => json!({ "worker": true }),
        Target::Object {
            class,
            id,
            instance,
            workflow,
        } => {
            json!({ "object": { "class": class, "id": id, "instance": instance, "workflow": workflow } })
        }
    };
    meta["url"] = json!(request.url);
    meta["target"] = target;
    let mut builder = hyper::Request::builder()
        .method(request.method.as_str())
        .uri("/")
        .header("host", "worker")
        .header("bedrock-call", ascii_json(&meta));
    for header in &request.headers {
        // The customer's URL travels in `bedrock-call`; HTTP/1 needs exactly one Host.
        if !header.name.eq_ignore_ascii_case("bedrock-call")
            && !header.name.eq_ignore_ascii_case("host")
            && !hop(&header.name)
        {
            builder = builder.header(&header.name, &header.value);
        }
    }
    let request = builder
        .body(Full::new(Bytes::from(request.body)))
        .map_err(|e| Error::Handler(format!("invalid request: {e}")))?;
    let stream = UnixStream::connect(dir.join("worker.sock"))
        .await
        .map_err(|e| Error::Refused(format!("workerd connect: {e}")))?;
    let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .map_err(|e| Error::Handler(format!("workerd: {e}")))?;
    // Aborted when dropped, also when this call is cancelled.
    let mut connection_task = tokio::task::JoinSet::new();
    connection_task.spawn(connection);
    let response = sender
        .send_request(request)
        .await
        .map_err(|e| Error::Handler(format!("workerd: {e}")))?;
    let (parts, body) = response.into_parts();
    // Bounded while it arrives, not only once held: the code chooses its size.
    let body = http_body_util::Limited::new(body, bedrock_lib::kv::MAX_MESSAGE_BYTES)
        .collect()
        .await
        .map_err(|e| Error::Handler(format!("workerd response: {e}")))?
        .to_bytes();
    drop(connection_task);
    Ok((parts, body))
}

fn headers(map: &hyper::HeaderMap) -> Vec<pb::Header> {
    map.iter()
        .filter(|(name, _)| !hop(name.as_str()))
        .filter_map(|(name, value)| {
            Some(pb::Header {
                name: name.to_string(),
                value: value.to_str().ok()?.to_owned(),
            })
        })
        .collect()
}

/// JSON with every non-ASCII character escaped, so it fits in a header.
fn ascii_json(value: &serde_json::Value) -> String {
    let mut out = String::new();
    for c in value.to_string().chars() {
        if c.is_ascii() {
            out.push(c);
        } else {
            for unit in c.encode_utf16(&mut [0; 2]) {
                out.push_str(&format!("\\u{unit:04x}"));
            }
        }
    }
    out
}

#[cfg(test)]
#[path = "../../tests/unit/workerd.rs"]
mod tests;

async fn serve(listener: UnixListener, calls: Calls) {
    // Owned here, so aborting the server stops every connection's task with it.
    let mut connections = tokio::task::JoinSet::new();
    while let Ok((stream, _)) = listener.accept().await {
        while connections.try_join_next().is_some() {}
        let calls = calls.clone();
        connections.spawn(async move {
            let (streaming, mut streamed) = mpsc::unbounded_channel::<watch::Receiver<()>>();
            let service = hyper::service::service_fn(move |request| {
                op(request, calls.clone(), streaming.clone())
            });
            let connection = hyper::server::conn::http1::Builder::new()
                .serve_connection(TokioIo::new(stream), service);
            // A connection with an asset on it goes with its call: a body nobody reads would otherwise stay.
            let ended = async {
                match streamed.recv().await {
                    Some(mut call) => while call.changed().await.is_ok() {},
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                biased;
                _ = connection => {}
                _ = ended => {}
            }
        });
    }
}

#[derive(Deserialize)]
struct Envelope {
    call: u64,
    #[serde(flatten)]
    op: HostOp,
}

type Reply = UnsyncBoxBody<Bytes, Error>;

fn full(body: impl Into<Bytes>) -> Reply {
    Full::new(body.into())
        .map_err(|never| match never {})
        .boxed_unsync()
}

async fn op(
    request: hyper::Request<Incoming>,
    calls: Calls,
    streaming: mpsc::UnboundedSender<watch::Receiver<()>>,
) -> Result<hyper::Response<Reply>, Infallible> {
    let mut call = None;
    let reply = async {
        // Bounded while it arrives: the code chooses an op's size, and it is held before any check.
        let body =
            http_body_util::Limited::new(request.into_body(), bedrock_lib::kv::MAX_MESSAGE_BYTES)
                .collect()
                .await
                .map_err(|e| Error::Handler(e.to_string()))?
                .to_bytes();
        let split = body.iter().position(|b| *b == b'\n').unwrap_or(body.len());
        let envelope: Envelope = serde_json::from_slice(&body[..split])
            .map_err(|e| Error::Handler(format!("invalid op: {e}")))?;
        let host = calls
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&envelope.call)
            .map(|(host, ended)| {
                call = Some(ended.subscribe());
                host.clone()
            })
            .ok_or_else(|| Error::Handler("the event has finished".into()))?;
        host.handle(envelope.op, body.slice((split + 1).min(body.len())..))
            .await
    }
    .await;
    let response = match reply {
        Ok(HostReply::Json(value)) => hyper::Response::builder()
            .header("content-type", "application/json")
            .body(full(value.to_string())),
        Ok(HostReply::Response(response)) => {
            let mut builder = if response.status == 101 {
                hyper::Response::builder().header(UPGRADED, "1")
            } else {
                hyper::Response::builder().status(response.status as u16)
            };
            for header in response.headers {
                let ours = ["bedrock-error", UPGRADED];
                if !ours
                    .iter()
                    .any(|name| header.name.eq_ignore_ascii_case(name))
                    && !hop(&header.name)
                {
                    builder = builder.header(header.name, header.value);
                }
            }
            builder.body(full(response.body))
        }
        Ok(HostReply::Asset {
            content_type,
            size,
            body,
        }) => {
            if let Some(call) = call {
                let _ = streaming.send(call);
            }
            hyper::Response::builder()
                .header("content-type", content_type)
                .header("content-length", size)
                .header("connection", "close")
                .body(StreamBody::new(body.0.map_ok(Frame::data)).boxed_unsync())
        }
        Err(error) => hyper::Response::builder()
            .status(500)
            .header("bedrock-error", "1")
            .body(full(error.to_string())),
    };
    Ok(response.unwrap_or_else(|e| {
        hyper::Response::builder()
            .status(500)
            .header("bedrock-error", "1")
            .body(full(e.to_string()))
            .expect("a fixed response")
    }))
}
