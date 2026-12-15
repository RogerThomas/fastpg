//! The native connection object wrapped by `fastpg.Connection`.
//!
//! Every operation takes an asyncio future created by the Python wrapper and runs the
//! database round trip as a task of the connection's executor (`event_loop.rs`), polled on
//! the loop thread. Tasks queue [`Completion`]s in the mailbox; every entry point from Python
//! ends with [`Shared::pump`], which polls the woken tasks, turns completions into Python
//! objects and resolves the futures.
//!
//! Large `select_many` results are streamed: every [`CHUNK_ROWS`] rows (or [`CHUNK_BYTES`])
//! the task queues the rows received so far, so chunk N is decoded while chunk N+1 is still
//! on the wire.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use postgres_protocol::message::backend::Message;
use pyo3::intern;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyBytes, PyList, PyString, PyTuple};
use xitca_postgres::error::{DbError, SqlState};
use xitca_postgres::iter::AsyncLendingIterator;
use xitca_postgres::{Client, Driver, Execute, Statement};

use crate::bulk::{self, Bulk, RowReader};
use crate::cancel::{self, Cancel, Cancels, InFlight};
use crate::copy_check;
use crate::decode;
use crate::errors::{QueryError, py_err};
use crate::event_loop;
use crate::json;
use crate::listen::{self, Inbox, Listener};
use crate::mailbox::Mailbox;
use crate::msgpack;
use crate::net::{self, IoWatch};
use crate::params::{self, ParamError, Params, indexed};
use crate::rows::RowBuffer;
use crate::stmt_cache::{CachedStmt, StatementCache};
use crate::structs::{StructBuilder, StructSpec, collect_list, scalar_columns, tuple_row};

/// Rows per streamed chunk of a `select_many` result. 512 measured 5-8% less loop CPU than
/// 1,024 on 1,000-row fetches (the first chunk is decoded while the rest is in flight, and
/// the arena stays smaller) and the same on 10,000-row ones; smaller chunks cost more per
/// row, larger ones up to 18% more (`notes/perf-decode.md`).
const CHUNK_ROWS: usize = 512;

/// A streamed chunk also ends once its rows take this many bytes, so a result of large
/// values is decoded (and its raw bytes freed) a few at a time instead of held whole
/// next to the Python objects built from it. 512 rows of a few hundred bytes stay well
/// under it, so ordinary results are chunked by [`CHUNK_ROWS`] as before.
const CHUNK_BYTES: usize = 1024 * 1024;

/// Most bytes of row buffers a connection keeps for reuse (see [`Shared::row_buffer`]): a
/// 512-row chunk of rows of a few hundred bytes, or hundreds of point-lookup rows. A chunk
/// of large values (up to [`CHUNK_BYTES`]) is freed instead: an idle connection would hold it.
const SPARE_ROW_BYTES: usize = 256 * 1024;

/// `asyncio._get_running_loop` (C, in `_asyncio`): the loop running on this thread, or None.
static GET_RUNNING_LOOP: PyOnceLock<Py<PyAny>> = PyOnceLock::new();

/// Refusal of an operation submitted outside the connection's event loop.
const OTHER_LOOP: &str = "this connection belongs to a different event loop (the one that \
                          opened it): open it, or its pool, inside the loop that uses it";

/// Bumped in a child process right after `os.fork()` (see [`after_fork_in_child`]): the
/// connections of an earlier generation were inherited from the parent process.
static FORK_GENERATION: AtomicU64 = AtomicU64::new(0);

/// `os.register_at_fork(after_in_child=...)` hook. The parent keeps using the sockets of the
/// connections that exist now (the child shares them), so in the child they must never be
/// read or written: their operations raise, and closing or dropping one sends nothing.
#[pyfunction]
pub fn after_fork_in_child() {
    FORK_GENERATION.fetch_add(1, Ordering::Relaxed);
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Shape {
    /// Exactly one row (NoRowsError / TooManyRowsError otherwise).
    One,
    /// Zero or one row.
    OneOrNone,
    All,
}

impl Shape {
    fn from_code(code: u8) -> PyResult<Self> {
        match code {
            0 => Ok(Self::One),
            1 => Ok(Self::OneOrNone),
            2 => Ok(Self::All),
            _ => Err(pyo3::exceptions::PyValueError::new_err(format!(
                "invalid shape {code}"
            ))),
        }
    }
}

/// What the rows should become.
enum Target {
    None,
    Tuple,
    Struct(Py<StructSpec>),
    /// Rows encoded for a validating decoder.
    Msgpack(EncodedFields),
    /// As `Msgpack`; the flag: the decoder takes `NaN`/`Infinity` tokens (pydantic does,
    /// msgspec doesn't).
    Json(EncodedFields, bool),
}

/// What the msgpack and JSON routes know of the target type's fields.
struct EncodedFields {
    /// The columns that feed `str` fields: a json/jsonb value there is encoded as its text
    /// (ADR 0003).
    text_columns: Vec<String>,
    /// The column name of every field. One appearing twice in a result raises
    /// `TypeMismatchError`, as in direct construction: a decoder would keep one of the
    /// values and silently drop the other.
    field_columns: Vec<String>,
    /// The columns that feed `uuid.UUID` fields: a uuid value there is encoded as 16-byte
    /// bin, which msgspec decodes faster than the 36-character text. Msgpack route only
    /// (JSON has no binary form).
    uuid_columns: Vec<String>,
}

impl EncodedFields {
    fn check_distinct(&self, py: Python<'_>, names: &[&str]) -> PyResult<()> {
        for (i, name) in names.iter().enumerate() {
            if self.field_columns.iter().any(|f| f == name) && names[..i].contains(name) {
                return Err(py_err(
                    py,
                    "TypeMismatchError",
                    format!("column {name:?} appears more than once in the result"),
                ));
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
enum Op {
    Fetch(Shape),
    Execute,
}

/// The statement a query runs: from the cache, or prepared from its SQL on a cache miss.
enum StmtSource {
    Cached(Arc<CachedStmt>),
    Sql(String),
}

/// One awaiting Python call. Shared between the I/O task and the completions it posts; the
/// task hands its last reference to the final completion, so the Python objects inside are
/// always released on the loop thread.
pub(crate) struct Request {
    future: Py<PyAny>,
    target: Target,
    /// Rows decoded from earlier chunks of a streamed `select_many` (loop thread only).
    acc: Mutex<Option<Py<PyList>>>,
}

pub(crate) enum Outcome {
    Done,
    Affected(u64),
    /// A partial `select_many` result; more completions for this request follow.
    Chunk {
        stmt: Arc<CachedStmt>,
        rows: RowBuffer,
    },
    Rows {
        stmt: Arc<CachedStmt>,
        rows: RowBuffer,
        shape: Shape,
    },
    Failed(QueryError),
}

struct Completion {
    request: Arc<Request>,
    outcome: Outcome,
}

/// asyncio registrations of the database socket: `functools.partial`s made in Python.
struct Hooks {
    add_writer: Py<PyAny>,
    remove_writer: Py<PyAny>,
    /// Schedules `flush()` with `loop.call_soon`.
    flush_soon: Py<PyAny>,
    /// Unregisters the socket from the loop and closes it; called once the driver is gone.
    detach: Py<PyAny>,
    writer_on: bool,
}

pub(crate) struct Shared {
    mailbox: Mailbox<Completion>,
    /// Set by `close()`; a connect still in progress closes itself once established.
    closing: AtomicBool,
    /// Notified by `close()`: a connect still in progress abandons its handshake (a server
    /// that never answers would otherwise keep the socket open, e.g. after a connect timed
    /// out with `asyncio.timeout`).
    abort_connect: tokio::sync::Notify,
    /// Notified by `terminate()`: the connection ends at once, without a Terminate.
    abort: tokio::sync::Notify,
    client: Mutex<Option<Arc<Client>>>,
    cache: StatementCache,
    /// Ordinary operations hold it shared for their whole run; bulk writes (`bulk.rs`) hold it
    /// exclusively, so nothing else is pipelined into their transaction or COPY stream.
    pub(crate) gate: tokio::sync::RwLock<()>,
    /// Socket observer (EOF, bytes written), set once connected.
    pub(crate) io: std::sync::OnceLock<Arc<net::IoWatch>>,
    /// Set once the driver is gone. Every operation races against it: xitca 0.4 doesn't
    /// fail requests still waiting when its driver is dropped (their response senders live
    /// in state shared with the `Client`, which the waiting operations themselves keep
    /// alive), so without this they would wait forever.
    dead: tokio::sync::watch::Sender<bool>,
    /// Polls this connection's tasks on the loop thread (see `event_loop.rs`).
    pub(crate) exec: event_loop::Executor,
    /// The socket's readiness, fed by the loop's `add_reader` / `add_writer` callbacks.
    readiness: Arc<event_loop::IoState>,
    /// Set by `attach()`; cleared once the socket is detached.
    hooks: Mutex<Option<Hooks>>,
    /// Reused buffer for drained completions (only used on the loop thread).
    scratch: Mutex<Vec<Completion>>,
    /// A `flush()` is scheduled on the loop: new queries are queued for it instead of being
    /// written at once (see [`Shared::pump`]).
    flush_pending: AtomicBool,
    /// Row buffers of resolved results and the bytes they hold, for the next queries (loop
    /// thread only).
    spare_rows: Mutex<(Vec<RowBuffer>, usize)>,
    /// [`FORK_GENERATION`] when created: another one now means this is a fork()ed child,
    /// and the socket belongs to the parent.
    generation: u64,
    /// The asyncio loop that opened the connection: operations submitted while another loop
    /// runs (or none) are refused before anything is sent (see `require_client`).
    event_loop: Py<PyAny>,
    /// Server-side cancel of an abandoned operation (see `cancel.rs`).
    pub(crate) cancels: Cancels,
    /// The open listeners' queues (see `listen.rs`).
    pub(crate) listeners: Mutex<Vec<Arc<Inbox>>>,
}

impl Shared {
    /// Whether this process is a fork()ed child of the one that opened the connection.
    pub(crate) fn inherited(&self) -> bool {
        self.generation != FORK_GENERATION.load(Ordering::Relaxed)
    }

    /// The driver is gone: closed, terminated or lost.
    pub(crate) fn dead(&self) -> bool {
        *self.dead.borrow()
    }

    /// Count `request`'s operation as on the wire until the guard drops (see `cancel.rs`):
    /// call it once past the gates, i.e. right before it sends anything.
    pub(crate) fn in_flight(&self, request: &Request) -> InFlight<'_> {
        self.cancels.track(&request.future)
    }

    /// Queue a completion for `pump`. Only tasks post, and they only run inside `pump` on
    /// the loop thread, which drains right after: no wake-up needed.
    pub(crate) fn post(&self, request: Arc<Request>, outcome: Outcome) {
        debug_assert!(self.exec.on_loop_thread());
        self.mailbox.push(Completion { request, outcome });
    }

    /// An empty buffer for a result's rows, reusing one a resolved result left behind: a
    /// point lookup then allocates nothing for its row (two allocations fewer), and each
    /// chunk of a large result starts at full size instead of regrowing from empty.
    fn row_buffer(&self, ncols: usize) -> RowBuffer {
        let mut guard = self
            .spare_rows
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let (spare, held) = &mut *guard;
        match spare.pop() {
            Some(rows) => {
                *held -= rows.capacity_bytes();
                rows.reset(ncols)
            }
            None => RowBuffer::new(ncols),
        }
    }

    /// Keep a decoded result's buffer for [`Self::row_buffer`], within [`SPARE_ROW_BYTES`].
    fn keep_row_buffer(&self, rows: RowBuffer) {
        let size = rows.capacity_bytes();
        let mut guard = self
            .spare_rows
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let (spare, held) = &mut *guard;
        if size > 0 && *held + size <= SPARE_ROW_BYTES {
            *held += size;
            spare.push(rows);
        }
    }

    /// Run `fut` as a task of this connection, polled on the loop thread. Tasks must not use
    /// anything that needs a tokio runtime (timers, `tokio::spawn`).
    pub(crate) fn spawn(&self, fut: impl Future<Output = ()> + Send + 'static) {
        self.exec.spawn(fut);
    }

    /// Poll the woken tasks, resolve every completed operation, then update the socket's
    /// loop registrations. Every Python entry point ends here.
    ///
    /// Write coalescing: resolving several results at once wakes several tasks, which the
    /// loop runs next and which typically send their next query right away. Each query
    /// would then be written with its own `send`. Instead, a `flush()` is scheduled behind
    /// those tasks' wake-ups, and queries submitted until it runs only queue their task
    /// (`flush_pending`): the flush writes them all at once. A lone result (sequential use)
    /// schedules nothing, so its next query is written at once as before.
    pub(crate) fn pump(&self, py: Python<'_>) {
        if !self.exec.on_loop_thread() || self.inherited() {
            // E.g. a garbage-collector `__del__` on another thread: the task it woke poked
            // the mailbox, so the loop pumps instead. In a fork()ed child, nothing may run:
            // the socket is the parent's.
            return;
        }
        // Resolving completions can wake tasks again: a completion's `Arc<CachedStmt>` may
        // hold the last `Arc<Client>`, whose drop queues `Terminate` and wakes the driver.
        let mut resolved = 0;
        loop {
            self.exec.run();
            resolved += self.drain(py);
            if !self.exec.has_ready() {
                break;
            }
        }
        let dead = *self.dead.borrow();
        if resolved > 1 && !dead {
            self.flush_soon(py);
        }
        self.sync_hooks(py, dead);
    }

    /// Schedule a `flush()` (once) for the queries the woken tasks are about to submit.
    fn flush_soon(&self, py: Python<'_>) {
        if self.flush_pending.swap(true, Ordering::AcqRel) {
            return;
        }
        let guard = self.hooks.lock().unwrap_or_else(PoisonError::into_inner);
        let scheduled = guard
            .as_ref()
            .is_some_and(|hooks| hooks.flush_soon.call0(py).is_ok());
        if !scheduled {
            // Nothing would run the flush (detached, or the loop is closed): write at once.
            self.flush_pending.store(false, Ordering::Release);
        }
    }

    /// Whether submissions should leave their task to the scheduled flush.
    fn defer_writes(&self) -> bool {
        self.flush_pending.load(Ordering::Acquire)
    }

    /// The scheduled flush: write every query queued since it was scheduled.
    fn flush(&self, py: Python<'_>) {
        self.flush_pending.store(false, Ordering::Release);
        self.pump(py);
    }

    /// Keep the loop's writer registration in step with what the socket needs; once the
    /// connection is dead, unregister and close the socket (Python owns the fd). The same for
    /// a cancel's socket.
    fn sync_hooks(&self, py: Python<'_>, dead: bool) {
        self.cancels.sync_hooks(py);
        let mut guard = self.hooks.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(hooks) = guard.as_mut() else { return };
        if dead {
            if hooks.writer_on {
                let _ = hooks.remove_writer.call0(py);
            }
            let _ = hooks.detach.call0(py);
            *guard = None;
            return;
        }
        let want = self.readiness.wants_writer();
        if want != hooks.writer_on {
            let hook = if want {
                &hooks.add_writer
            } else {
                &hooks.remove_writer
            };
            let _ = hook.call0(py);
            hooks.writer_on = want;
        }
    }

    /// Resolve every queued completion; returns how many operations finished (streamed
    /// chunks don't count).
    fn drain(&self, py: Python<'_>) -> usize {
        let mut batch =
            std::mem::take(&mut *self.scratch.lock().unwrap_or_else(PoisonError::into_inner));
        self.mailbox.take_into(&mut batch);
        let finished = batch
            .iter()
            .filter(|c| !matches!(c.outcome, Outcome::Chunk { .. }))
            .count();
        for completion in batch.drain(..) {
            if let Some(rows) = resolve(py, completion) {
                self.keep_row_buffer(rows);
            }
        }
        *self.scratch.lock().unwrap_or_else(PoisonError::into_inner) = batch;
        finished
    }

    /// The error for an operation on a dead connection: closed by `close()`, or lost.
    pub(crate) fn closed_error(&self) -> QueryError {
        if self.closing.load(Ordering::SeqCst) {
            QueryError::Closed
        } else {
            QueryError::Lost
        }
    }

    /// Run `op` unless (or until) the connection dies; then fail (see `closed_error`).
    pub(crate) async fn unless_dead<T>(
        &self,
        op: impl Future<Output = Result<T, QueryError>>,
    ) -> Result<T, QueryError> {
        let mut dead = self.dead.subscribe();
        tokio::select! {
            biased;
            result = op => result,
            _ = dead.wait_for(|dead| *dead) => Err(self.closed_error()),
        }
    }

    fn client(&self) -> Option<Arc<Client>> {
        self.client
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn shutdown(&self) {
        let client = self
            .client
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        // Cached statements hold the client too; once they and any in-flight queries are
        // gone the client drops, which terminates the driver task. Statements still being
        // prepared are then not cached either.
        self.cache.close();
        drop(client);
    }
}

fn request(future: Py<PyAny>, target: Target) -> Arc<Request> {
    Arc::new(Request {
        future,
        target,
        acc: Mutex::new(None),
    })
}

/// A request whose future resolves to `None`, an int (`Outcome::Affected`) or an error.
pub(crate) fn plain_request(future: Py<PyAny>) -> Arc<Request> {
    request(future, Target::None)
}

/// Run the driver until it ends, as `Driver::into_future` does (`Ok` once the server or
/// the client closed the session, `Err` on an I/O or protocol error), handing each
/// notification to the connection's listeners. Notices and parameter status changes are
/// dropped, as `into_future` drops them.
async fn drive(shared: &Shared, mut driver: Driver) -> Result<(), xitca_postgres::Error> {
    while let Some(message) = driver.try_next().await? {
        if let Message::NotificationResponse(body) = message {
            listen::deliver(shared, &body);
        }
    }
    Ok(())
}

/// From "connect attempt finished" to "driver gone": resolves `connected`, runs the driver
/// until the client is dropped (once Terminate is written: see `net::Writes`), the server
/// goes away or `terminate()` is called, then marks the connection dead and resolves
/// `closed`.
async fn serve(
    shared: Arc<Shared>,
    connection: Result<(Client, Driver, Arc<IoWatch>), QueryError>,
    connected: Arc<Request>,
    closed: Arc<Request>,
) {
    match connection {
        Ok((client, driver, watch)) => {
            let _ = shared.io.set(watch.clone());
            *shared.client.lock().unwrap_or_else(PoisonError::into_inner) = Some(Arc::new(client));
            if shared.closing.load(Ordering::SeqCst) {
                // close() ran while we were connecting (e.g. connect() was cancelled).
                shared.shutdown();
            }
            shared.post(connected, Outcome::Done);
            // `biased`: `terminate()` wins over everything. Then the driver, so messages
            // already received (e.g. the server's final ErrorResponse) are routed before the
            // driver is dropped on EOF; `dead` (below) then fails every still-pending request.
            let driver = drive(&shared, driver);
            tokio::pin!(driver);
            tokio::select! {
                biased;
                () = shared.abort.notified() => {}
                _ = &mut driver => {}
                () = watch.eof.notified() => {}
            }
            shared.shutdown();
        }
        Err(e) => shared.post(connected, Outcome::Failed(e)),
    }
    shared.dead.send_replace(true);
    listen::wake_all(&shared);
    shared.post(closed, Outcome::Done);
}

/// A view's switch (see `transaction_view`, `acquire_view`): while it is off, every
/// operation through the view, or through a view made from it, is refused with `refused`.
struct Gate {
    open: AtomicBool,
    refused: &'static str,
    /// The gate of the view this one was made from, if any: it must be open too.
    outer: Option<Arc<Gate>>,
}

#[pyclass(frozen, module = "fastpg._native")]
pub struct Connection {
    shared: Arc<Shared>,
    /// A view's gate; `None` for the connection's own handle.
    gate: Option<Arc<Gate>>,
}

#[pymethods]
impl Connection {
    #[new]
    /// Create it on the event loop's thread: the connection's tasks only run there.
    /// `event_loop` is that loop: only it may submit operations.
    #[pyo3(signature = (event_loop, statement_cache_size = 256))]
    fn new(event_loop: Py<PyAny>, statement_cache_size: usize) -> PyResult<Self> {
        let mailbox = Mailbox::new()?;
        let exec = event_loop::Executor::new(mailbox.poker()?);
        Ok(Self {
            shared: Arc::new(Shared {
                mailbox,
                closing: AtomicBool::new(false),
                abort_connect: tokio::sync::Notify::new(),
                abort: tokio::sync::Notify::new(),
                client: Mutex::new(None),
                cache: StatementCache::new(statement_cache_size),
                gate: tokio::sync::RwLock::new(()),
                io: std::sync::OnceLock::new(),
                dead: tokio::sync::watch::Sender::new(false),
                exec,
                readiness: Arc::default(),
                hooks: Mutex::new(None),
                scratch: Mutex::new(Vec::new()),
                flush_pending: AtomicBool::new(false),
                spare_rows: Mutex::new((Vec::new(), 0)),
                generation: FORK_GENERATION.load(Ordering::Relaxed),
                event_loop,
                cancels: Cancels::default(),
                listeners: Mutex::new(Vec::new()),
            }),
            gate: None,
        })
    }

    /// A handle on the same session for a transaction's queries, refused (`InterfaceError`)
    /// unless `set_active(True)`: before BEGIN and after COMMIT / ROLLBACK, a query through
    /// it would run outside the transaction (on a pooled connection, maybe inside someone
    /// else's).
    fn transaction_view(&self) -> Self {
        self.view(
            false,
            "the transaction is not active: use it inside its `async with` block",
        )
    }

    /// A handle on the same session for a pool's `acquire()` block, refused
    /// (`InterfaceError`) once `set_active(False)`: the block has ended and the pool may have
    /// handed the session to another caller. Also refused through `close()` and
    /// `terminate()`, and through transaction views made from it.
    fn acquire_view(&self) -> Self {
        self.view(
            true,
            "this connection was released back to the pool when its acquire() block ended",
        )
    }

    /// Allow or refuse a view's operations (no-op on the connection's own handle).
    fn set_active(&self, active: bool) {
        if let Some(gate) = &self.gate {
            gate.open.store(active, Ordering::Release);
        }
    }

    /// Descriptor that becomes readable when a task was woken from another thread; the loop
    /// then calls `drain()`.
    fn fileno(&self) -> event_loop::RawSocket {
        self.shared.mailbox.fileno()
    }

    /// Closed, or inherited by a fork()ed child (where it can't be used).
    #[getter]
    fn closed(&self) -> bool {
        self.shared.inherited() || self.shared.client().is_none()
    }

    /// Whether this process is a fork()ed child of the one that opened the connection.
    #[getter]
    fn inherited(&self) -> bool {
        self.shared.inherited()
    }

    /// Connect over `fd`, a connected non-blocking socket that Python keeps open: run TLS
    /// negotiation and the PostgreSQL handshake on this thread. `host` and `port` are the DSN
    /// host and port the socket connected to (the TLS server name, and the password file
    /// entry). `add_writer` / `remove_writer` toggle the loop's writer registration;
    /// `flush_soon` schedules `flush()` (`loop.call_soon`); `detach` unregisters and closes
    /// the socket once the connection is over. Resolves `connected` once ready and `closed`
    /// when the connection ends. Returns a warning for Python to issue when the password file
    /// is ignored.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (dsn, fd, *, unix, host, port, add_writer, remove_writer, flush_soon, detach, connected, closed))]
    fn attach(
        &self,
        py: Python<'_>,
        dsn: String,
        fd: event_loop::RawSocket,
        unix: bool,
        host: String,
        port: u16,
        add_writer: Py<PyAny>,
        remove_writer: Py<PyAny>,
        flush_soon: Py<PyAny>,
        detach: Py<PyAny>,
        connected: Py<PyAny>,
        closed: Py<PyAny>,
    ) -> Option<String> {
        *self
            .shared
            .hooks
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(Hooks {
            add_writer,
            remove_writer,
            flush_soon,
            detach,
            writer_on: false,
        });
        let socket = event_loop::LoopSocket::new(fd, unix, self.shared.readiness.clone());
        let shared = self.shared.clone();
        let connected = request(connected, Target::None);
        let closed = request(closed, Target::None);
        let (config, warning) = match net::config_for(&dsn, &host, port) {
            Ok((cfg, options, warning)) => (Ok((cfg, options)), warning),
            Err(e) => (Err(e), None),
        };
        #[cfg(windows)]
        let config = if unix {
            Err(QueryError::Connect(
                "unix-domain sockets are not supported on Windows".to_owned(),
            ))
        } else {
            config
        };
        self.shared.spawn(async move {
            let host = (!unix).then_some(host.as_str());
            let handshake = async {
                let (cfg, options) = config?;
                let connection = net::handshake(socket, cfg, &options.tls, host).await?;
                if let Some(host) = host
                    && connection.2.encrypted()
                {
                    shared.cancels.use_tls(&options.tls, host);
                }
                Ok(connection)
            };
            let connection = tokio::select! {
                biased;
                connection = handshake => connection,
                () = shared.abort_connect.notified() => Err(QueryError::Closed),
            };
            serve(shared, connection, connected, closed).await;
        });
        self.shared.pump(py);
        warning
    }

    /// The socket is readable (`loop.add_reader` callback).
    fn on_readable(&self, py: Python<'_>) {
        self.shared.readiness.on_readable();
        self.shared.exec.rehome();
        self.shared.pump(py);
    }

    /// The socket is writable (`loop.add_writer` callback).
    fn on_writable(&self, py: Python<'_>) {
        self.shared.readiness.on_writable();
        self.shared.exec.rehome();
        self.shared.pump(py);
    }

    /// Write the queries queued since the flush was scheduled (`loop.call_soon` callback;
    /// see `Shared::pump`).
    fn flush(&self, py: Python<'_>) {
        self.shared.exec.rehome();
        self.shared.flush(py);
    }

    /// Stop accepting work. In-flight queries finish; then Terminate is written, and the
    /// socket closed without waiting for the server. A connect still in progress is
    /// abandoned, and its socket closed.
    /// In a fork()ed child it only stops accepting work: the session is the parent's.
    fn close(&self, py: Python<'_>) -> PyResult<()> {
        self.check_gates(py)?;
        self.shared.closing.store(true, Ordering::SeqCst);
        if self.shared.inherited() {
            return Ok(());
        }
        // A permit for the handshake if it is still running; never looked at otherwise.
        self.shared.abort_connect.notify_one();
        self.shared.shutdown();
        self.shared.pump(py);
        Ok(())
    }

    /// Close at once: pending and in-flight operations fail with `ConnectionClosedError`, and
    /// the socket is closed (no Terminate: the server notices the closed socket). Does
    /// nothing more on a closed connection. In a fork()ed child it only stops accepting work.
    fn terminate(&self, py: Python<'_>) -> PyResult<()> {
        self.check_gates(py)?;
        self.shared.closing.store(true, Ordering::SeqCst);
        if self.shared.inherited() {
            return Ok(());
        }
        // Permits, looked at by the handshake if it is still running, and by `serve` after.
        self.shared.abort_connect.notify_one();
        self.shared.abort.notify_one();
        self.shared.pump(py);
        Ok(())
    }

    /// Close at once, for a connection whose event loop is closed (`__del__` after the loop
    /// is gone): no callback will run its tasks again, and they hold its shared state (its
    /// descriptors included), which holds them. A Terminate is written if the socket takes
    /// it right away; then the tasks are dropped unpolled and the socket is closed.
    fn abandon(&self, py: Python<'_>) {
        self.shared.closing.store(true, Ordering::SeqCst);
        if self.shared.inherited() {
            return; // the socket and its loop registrations are the parent's
        }
        self.shared.abort_connect.notify_one();
        self.shared.shutdown();
        self.shared.pump(py);
        self.shared.dead.send_replace(true);
        self.shared.exec.clear();
        self.shared.sync_hooks(py, true);
    }

    #[pyo3(signature = (future, query, params, shape, spec = None))]
    fn fetch(
        &self,
        future: Py<PyAny>,
        query: &Bound<'_, PyString>,
        params: &Bound<'_, PyTuple>,
        shape: u8,
        spec: Option<Py<StructSpec>>,
    ) -> PyResult<()> {
        let target = spec.map_or(Target::Tuple, Target::Struct);
        self.submit(
            future,
            query,
            params,
            Op::Fetch(Shape::from_code(shape)?),
            target,
        )
    }

    /// `text_columns`: the columns feeding `str` fields; `field_columns`: every field's
    /// column; `uuid_columns`: the columns feeding `uuid.UUID` fields (see
    /// [`EncodedFields`]).
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (future, query, params, shape, text_columns = Vec::new(), field_columns = Vec::new(), uuid_columns = Vec::new()))]
    fn fetch_msgpack(
        &self,
        future: Py<PyAny>,
        query: &Bound<'_, PyString>,
        params: &Bound<'_, PyTuple>,
        shape: u8,
        text_columns: Vec<String>,
        field_columns: Vec<String>,
        uuid_columns: Vec<String>,
    ) -> PyResult<()> {
        let fields = EncodedFields {
            text_columns,
            field_columns,
            uuid_columns,
        };
        self.submit(
            future,
            query,
            params,
            Op::Fetch(Shape::from_code(shape)?),
            Target::Msgpack(fields),
        )
    }

    /// As `fetch_msgpack`. `non_finite_floats`: the decoder takes `NaN`/`Infinity` tokens;
    /// otherwise a non-finite float4/float8 value fails the query with a `DecodeError`.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (future, query, params, shape, text_columns = Vec::new(), field_columns = Vec::new(), *, non_finite_floats = true))]
    fn fetch_json(
        &self,
        future: Py<PyAny>,
        query: &Bound<'_, PyString>,
        params: &Bound<'_, PyTuple>,
        shape: u8,
        text_columns: Vec<String>,
        field_columns: Vec<String>,
        non_finite_floats: bool,
    ) -> PyResult<()> {
        let fields = EncodedFields {
            text_columns,
            field_columns,
            uuid_columns: Vec::new(),
        };
        self.submit(
            future,
            query,
            params,
            Op::Fetch(Shape::from_code(shape)?),
            Target::Json(fields, non_finite_floats),
        )
    }

    fn execute(
        &self,
        future: Py<PyAny>,
        query: &Bound<'_, PyString>,
        params: &Bound<'_, PyTuple>,
    ) -> PyResult<()> {
        self.submit(future, query, params, Op::Execute, Target::None)
    }

    /// Run one or more `;`-separated statements via the simple query protocol (no params).
    fn execute_script(&self, py: Python<'_>, future: Py<PyAny>, query: String) -> PyResult<()> {
        let client = self.require_client(py)?;
        if copy_check::copies_with_client(&query) {
            return Err(py_err(py, "InterfaceError", copy_check::REFUSED));
        }
        let shared = self.shared.clone();
        let req = request(future, Target::None);
        self.shared.spawn(async move {
            let _gate = shared.gate.read().await;
            shared.cancels.settled().await;
            let _flight = shared.in_flight(&req);
            let script = async { Ok(query.as_str().execute(&*client).await?) };
            let outcome = match shared.unless_dead(script).await {
                Ok(_) => Outcome::Done,
                Err(e) => Outcome::Failed(e),
            };
            drop(client);
            shared.post(req, outcome);
        });
        self.shared.pump(py);
        Ok(())
    }

    /// Start `execute_many` (or `insert_many`, with a `RowReader` for its row type): one
    /// prepared statement, many parameter rows, pipelined. `ready` resolves once rows can be
    /// fed to the returned handle; `done` to the total affected row count. See `bulk.rs`.
    #[pyo3(signature = (ready, done, query, reader = None))]
    fn execute_many(
        &self,
        py: Python<'_>,
        ready: Py<PyAny>,
        done: Py<PyAny>,
        query: String,
        reader: Option<Py<RowReader>>,
    ) -> PyResult<Bulk> {
        let client = self.require_client(py)?;
        let statements = bulk::Statements::PerRow(query);
        let bulk = bulk::start_execute_many(
            py,
            self.shared.clone(),
            client,
            statements,
            reader,
            ready,
            done,
        )?;
        self.shared.pump(py);
        Ok(bulk)
    }

    /// Start `insert_many`: like `execute_many`, but each statement is
    /// `<prefix> (<width> parameters), ...` covering `group` rows.
    #[allow(clippy::too_many_arguments)]
    fn insert_many(
        &self,
        py: Python<'_>,
        ready: Py<PyAny>,
        done: Py<PyAny>,
        prefix: String,
        width: usize,
        group: usize,
        reader: Py<RowReader>,
    ) -> PyResult<Bulk> {
        let client = self.require_client(py)?;
        let statements = bulk::Statements::Values {
            prefix,
            width,
            group: group.max(1),
        };
        let bulk = bulk::start_execute_many(
            py,
            self.shared.clone(),
            client,
            statements,
            Some(reader),
            ready,
            done,
        )?;
        self.shared.pump(py);
        Ok(bulk)
    }

    /// Start a binary `COPY <table> (<columns>) FROM STDIN`. `table` is already quoted;
    /// `columns` (unquoted) default to every column of `SELECT * FROM <table>`.
    #[pyo3(signature = (ready, done, table, reader, columns = None))]
    fn copy_in(
        &self,
        py: Python<'_>,
        ready: Py<PyAny>,
        done: Py<PyAny>,
        table: String,
        reader: Py<RowReader>,
        columns: Option<Vec<String>>,
    ) -> PyResult<Bulk> {
        let client = self.require_client(py)?;
        let bulk = bulk::start_copy_in(
            py,
            self.shared.clone(),
            client,
            table,
            columns,
            reader,
            ready,
            done,
        )?;
        self.shared.pump(py);
        Ok(bulk)
    }

    /// The caller of the operation whose result future is `future` gave up on it. If it is
    /// the only operation in flight, a server-side cancel begins (see `cancel.rs`): later
    /// operations wait until it is over, and the returned handle sends it once Python has
    /// connected its socket. `None`: nothing is sent.
    fn begin_cancel(&self, future: &Bound<'_, PyAny>) -> Option<Cancel> {
        cancel::begin(&self.shared, future)
    }

    /// Run the tasks woken from another thread and resolve what completed: the loop's
    /// `add_reader` callback for `fileno()`.
    fn drain(&self, py: Python<'_>) {
        self.shared.exec.rehome();
        self.shared.pump(py);
    }

    fn statement_cache_len(&self) -> usize {
        self.shared.cache.len()
    }

    /// Start queueing the notifications on `channels` (exact names) for a new listener, at
    /// most `max_queued` of them unread. Python sends the LISTEN.
    fn listen(
        &self,
        py: Python<'_>,
        channels: Vec<String>,
        max_queued: usize,
    ) -> PyResult<Listener> {
        self.require_client(py)?;
        Ok(listen::register(self.shared.clone(), channels, max_queued))
    }

    /// Whether a listener is open on the session (through this handle or any view of it).
    fn has_listeners(&self) -> bool {
        !self
            .shared
            .listeners
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty()
    }
}

impl Connection {
    fn view(&self, open: bool, refused: &'static str) -> Self {
        Self {
            shared: self.shared.clone(),
            gate: Some(Arc::new(Gate {
                open: AtomicBool::new(open),
                refused,
                outer: self.gate.clone(),
            })),
        }
    }

    /// Refuse (`InterfaceError`) unless every gate of this view is open.
    fn check_gates(&self, py: Python<'_>) -> PyResult<()> {
        let mut gate = self.gate.as_deref();
        while let Some(g) = gate {
            if !g.open.load(Ordering::Acquire) {
                return Err(py_err(py, "InterfaceError", g.refused));
            }
            gate = g.outer.as_deref();
        }
        Ok(())
    }

    fn require_client(&self, py: Python<'_>) -> PyResult<Arc<Client>> {
        if self.shared.inherited() {
            return Err(py_err(
                py,
                "InterfaceError",
                "the connection was opened by another process (this one was fork()ed from \
                 it, and shares its socket): open a new connection in this process",
            ));
        }
        // Without this, the operation would run, and only awaiting its future (bound to the
        // connection's loop) would fail: a write would commit while its caller sees an error.
        if !self.on_own_loop(py)? {
            return Err(py_err(py, "InterfaceError", OTHER_LOOP));
        }
        self.check_gates(py)?;
        self.shared
            .client()
            .ok_or_else(|| self.shared.closed_error().into_pyerr(py))
    }

    /// Whether the connection's event loop is the one running on this thread.
    fn on_own_loop(&self, py: Python<'_>) -> PyResult<bool> {
        let get = GET_RUNNING_LOOP.get_or_try_init(py, || {
            Ok::<_, PyErr>(py.import("asyncio")?.getattr("_get_running_loop")?.unbind())
        })?;
        Ok(get.bind(py).call0()?.is(&self.shared.event_loop))
    }

    fn submit(
        &self,
        future: Py<PyAny>,
        sql: &Bound<'_, PyString>,
        params: &Bound<'_, PyTuple>,
        op: Op,
        target: Target,
    ) -> PyResult<()> {
        let py = sql.py();
        let client = self.require_client(py)?;
        let sql = sql.to_str()?;
        let cached = self.shared.cache.get(sql);
        // Only SQL not prepared yet is scanned: a refused statement is never prepared.
        if cached.is_none() && copy_check::copies_with_client(sql) {
            return Err(py_err(py, "InterfaceError", copy_check::REFUSED));
        }
        // A prepared statement's parameter types decide what lists become (see `convert`).
        let types = cached
            .as_ref()
            .map(|stmt| (stmt.statement().params(), stmt.takes_json()));
        let params = params::from_py_tuple(params, types)?;
        let source = match cached {
            Some(stmt) => StmtSource::Cached(stmt),
            None => StmtSource::Sql(sql.to_owned()),
        };
        let shared = self.shared.clone();
        let stream = matches!(target, Target::Tuple | Target::Struct(_));
        let req = request(future, target);
        self.shared.spawn(async move {
            // Released after posting: see `bulk::copy_in_task` on why that order matters.
            let _gate = shared.gate.read().await;
            // Nothing is sent while a cancel is in progress (see `cancel.rs`).
            shared.cancels.settled().await;
            let _flight = shared.in_flight(&req);
            let outcome = shared
                .unless_dead(run(&shared, &req, stream, client, source, &params, op))
                .await
                .unwrap_or_else(Outcome::Failed);
            shared.post(req, outcome);
        });
        if !self.shared.defer_writes() {
            self.shared.pump(py);
        }
        Ok(())
    }
}

/// A cached statement the server no longer accepts: deallocated behind our back
/// (`DEALLOCATE ALL`, `DISCARD ALL`) or invalidated by DDL changing its result type.
/// Both errors are raised at Bind, before anything executes, so re-preparing is safe.
fn is_stale_statement(e: &xitca_postgres::Error) -> bool {
    e.downcast_ref::<DbError>().is_some_and(|db| {
        *db.code() == SqlState::INVALID_SQL_STATEMENT_NAME
            || (*db.code() == SqlState::FEATURE_NOT_SUPPORTED
                && db
                    .message()
                    .contains("cached plan must not change result type"))
    })
}

/// Parameters a cached statement can no longer take because their columns changed type
/// since it was prepared (`ALTER TABLE ... ALTER COLUMN ... TYPE`): the statement keeps
/// declaring the old types, so a value of the new type fails to encode here, before
/// anything is sent.
fn is_parameter_error(e: &xitca_postgres::Error) -> bool {
    e.downcast_ref::<ParamError>().is_some()
}

/// The server re-planned a cached statement against changed columns, its parameters still
/// typed as at prepare time, and found no operator or cast for them. Not retried: unlike
/// the errors above it may also come from executing the statement.
fn is_retyped_parameter(e: &xitca_postgres::Error) -> bool {
    e.downcast_ref::<DbError>().is_some_and(|db| {
        *db.code() == SqlState::UNDEFINED_FUNCTION || *db.code() == SqlState::DATATYPE_MISMATCH
    })
}

fn is_in_failed_transaction(e: &xitca_postgres::Error) -> bool {
    e.downcast_ref::<DbError>()
        .is_some_and(|db| *db.code() == SqlState::IN_FAILED_SQL_TRANSACTION)
}

async fn prepare(
    shared: &Shared,
    client: &Arc<Client>,
    sql: &str,
) -> Result<Arc<CachedStmt>, QueryError> {
    let prepared = Statement::named(sql, &[]).execute(&**client).await?.leak();
    Ok(shared.cache.insert(
        sql.to_owned(),
        Arc::new(CachedStmt::new(sql, prepared, client.clone())),
    ))
}

async fn run(
    shared: &Shared,
    req: &Arc<Request>,
    stream_chunks: bool,
    client: Arc<Client>,
    source: StmtSource,
    params: &Params,
    op: Op,
) -> Result<Outcome, QueryError> {
    // Whether `stmt` was prepared by an earlier query (so possibly before a schema change).
    let (mut stmt, mut cached) = match source {
        StmtSource::Cached(stmt) => (stmt, true),
        StmtSource::Sql(sql) => (prepare(shared, &client, &sql).await?, false),
    };
    let mut retried = false;
    loop {
        let mut delivered = false;
        match run_once(
            shared,
            req,
            stream_chunks,
            &client,
            &stmt,
            params,
            op,
            &mut delivered,
        )
        .await
        {
            Err(QueryError::Pg(e))
                if !retried
                    && !delivered
                    && (is_stale_statement(&e) || (cached && is_parameter_error(&e))) =>
            {
                retried = true;
                cached = false;
                shared.cache.evict(&stmt);
                match prepare(shared, &client, stmt.sql()).await {
                    Ok(fresh) => stmt = fresh,
                    // In a transaction block the stale-statement error has aborted the
                    // transaction, so re-preparing can only fail with 25P02 ("current
                    // transaction is aborted"): report the error that says why instead.
                    Err(QueryError::Pg(retry)) if is_in_failed_transaction(&retry) => {
                        return Err(QueryError::Pg(e));
                    }
                    Err(other) => return Err(other),
                }
            }
            Err(QueryError::Pg(e)) if cached && is_retyped_parameter(&e) => {
                // Prepared again on its next use, with its parameters' current types.
                shared.cache.evict(&stmt);
                return Err(QueryError::Pg(e));
            }
            outcome => return outcome,
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_once(
    shared: &Shared,
    req: &Arc<Request>,
    stream_chunks: bool,
    client: &Arc<Client>,
    stmt: &Arc<CachedStmt>,
    params: &Params,
    op: Op,
    delivered: &mut bool,
) -> Result<Outcome, QueryError> {
    let statement = stmt.statement();
    if params.values.len() != statement.params().len() {
        return Err(QueryError::Parameter(format!(
            "query expects {} parameter(s), got {}",
            statement.params().len(),
            params.values.len()
        )));
    }
    match op {
        Op::Execute => {
            let affected = statement.bind(indexed(params)).execute(&**client).await?;
            Ok(Outcome::Affected(affected))
        }
        Op::Fetch(shape) => {
            let ncols = statement.columns().len();
            let mut stream = statement.bind(indexed(params)).query(&**client).await?;
            let mut rows = shared.row_buffer(ncols);
            let mut seen = 0usize;
            // Always drain the stream: the protocol requires reading to ReadyForQuery.
            while let Some(row) = stream.try_next().await? {
                seen += 1;
                if shape == Shape::All || seen == 1 {
                    rows.push_row(&row)?;
                }
                if stream_chunks
                    && shape == Shape::All
                    && (rows.nrows() == CHUNK_ROWS || rows.len_bytes() >= CHUNK_BYTES)
                {
                    let chunk = std::mem::replace(&mut rows, shared.row_buffer(ncols));
                    *delivered = true;
                    shared.post(
                        req.clone(),
                        Outcome::Chunk {
                            stmt: stmt.clone(),
                            rows: chunk,
                        },
                    );
                }
            }
            match shape {
                Shape::One if seen == 0 => Err(QueryError::NoRows),
                Shape::One | Shape::OneOrNone if seen > 1 => Err(QueryError::TooManyRows),
                _ => Ok(Outcome::Rows {
                    stmt: stmt.clone(),
                    rows,
                    shape,
                }),
            }
        }
    }
}

/// Resolve one completion; returns the row buffer it is done with, for reuse.
fn resolve(py: Python<'_>, completion: Completion) -> Option<RowBuffer> {
    let Completion { request, outcome } = completion;
    let future = request.future.bind(py);
    let (result, rows) = match outcome {
        Outcome::Chunk { stmt, rows } => {
            // A cancelled awaiter (or a chunk that already failed) leaves a done future
            // behind: don't decode the rest of a large result for nobody.
            match future
                .call_method0(intern!(py, "done"))
                .and_then(|d| d.is_truthy())
            {
                Ok(false) => {}
                _ => return Some(rows),
            }
            match decode_chunk(py, &request, &stmt, &rows) {
                Ok(()) => return Some(rows),
                Err(e) => (Err(e), Some(rows)),
            }
        }
        Outcome::Rows { stmt, rows, shape } => (
            materialize_rows(py, &request, &stmt, &rows, shape),
            Some(rows),
        ),
        outcome => (materialize(py, &request, outcome), None),
    };
    // On a done future (a cancelled awaiter) these raise InvalidStateError, which is
    // ignored: nobody waits for the result. Checking `done()` first would cost a Python
    // call for every query instead of an exception for the rare cancelled one.
    let _ = match result {
        Ok(value) => future.call_method1(intern!(py, "set_result"), (value,)),
        Err(err) => future.call_method1(intern!(py, "set_exception"), (err.into_value(py),)),
    };
    rows
}

/// Decode a streamed chunk into the request's accumulator list.
fn decode_chunk(
    py: Python<'_>,
    request: &Request,
    stmt: &CachedStmt,
    rows: &RowBuffer,
) -> PyResult<()> {
    let decoded = decode_rows(py, &request.target, stmt, rows)?;
    let mut acc = request.acc.lock().unwrap_or_else(PoisonError::into_inner);
    match &*acc {
        Some(list) => {
            // list += decoded
            list.bind(py)
                .call_method1(intern!(py, "extend"), (decoded,))?;
        }
        None => *acc = Some(decoded.cast_into::<PyList>()?.unbind()),
    }
    Ok(())
}

/// Builds one Python object (tuple or Struct) per buffered row.
enum RowMaker<'a, 'py> {
    Struct(StructBuilder<'a, 'py>),
    Tuple {
        codecs: Arc<[decode::Codec]>,
        /// No json/jsonb column: rows can be left untracked by the cyclic GC.
        untrack: bool,
        cache: &'a decode::PyCache,
        columns: &'a [xitca_postgres::Column],
    },
}

impl<'a, 'py: 'a> RowMaker<'a, 'py> {
    fn new(
        py: Python<'py>,
        target: &'a Target,
        stmt: &'a CachedStmt,
        binding: &'a mut Option<Arc<crate::structs::Binding>>,
    ) -> PyResult<Self> {
        let columns = stmt.statement().columns();
        let cache = decode::cache(py)?;
        Ok(match target {
            Target::Struct(spec) => {
                let spec = spec.bind(py);
                // Bind (and type-check) even for empty results so mismatches surface early.
                let b = binding.insert(stmt.binding(py, spec)?);
                Self::Struct(StructBuilder::new(py, cache, spec.get(), b, columns))
            }
            _ => {
                let codecs = stmt
                    .codecs()
                    .map_err(|m| py_err(py, "UnsupportedTypeError", m))?;
                Self::Tuple {
                    untrack: scalar_columns(codecs.iter().copied()),
                    codecs,
                    cache,
                    columns,
                }
            }
        })
    }

    fn make(&mut self, py: Python<'py>, rows: &RowBuffer, r: usize) -> PyResult<Bound<'py, PyAny>> {
        match self {
            Self::Struct(builder) => builder.build(rows, r),
            Self::Tuple {
                codecs,
                untrack,
                cache,
                columns,
            } => tuple_row(py, cache, codecs, *untrack, columns, rows, r),
        }
    }
}

/// Every row of `rows` as a list of tuples or Structs.
fn decode_rows<'py>(
    py: Python<'py>,
    target: &Target,
    stmt: &CachedStmt,
    rows: &RowBuffer,
) -> PyResult<Bound<'py, PyAny>> {
    let mut binding = None;
    let mut maker = RowMaker::new(py, target, stmt, &mut binding)?;
    collect_list(py, rows, |r| maker.make(py, rows, r))
}

fn materialize<'py>(
    py: Python<'py>,
    request: &Request,
    outcome: Outcome,
) -> PyResult<Bound<'py, PyAny>> {
    match outcome {
        Outcome::Done | Outcome::Chunk { .. } => Ok(py.None().into_bound(py)),
        Outcome::Affected(n) => Ok(n.into_pyobject(py)?.into_any()),
        Outcome::Failed(e) => Err(e.into_pyerr(py)),
        Outcome::Rows { stmt, rows, shape } => materialize_rows(py, request, &stmt, &rows, shape),
    }
}

fn materialize_rows<'py>(
    py: Python<'py>,
    request: &Request,
    stmt: &CachedStmt,
    rows: &RowBuffer,
    shape: Shape,
) -> PyResult<Bound<'py, PyAny>> {
    match &request.target {
        Target::None => Ok(py.None().into_bound(py)),
        target @ (Target::Msgpack(fields) | Target::Json(fields, _)) => {
            let names: Vec<&str> = stmt
                .statement()
                .columns()
                .iter()
                .map(|c| c.name())
                .collect();
            // Even for an empty result, as direct construction's binding does.
            fields.check_distinct(py, &names)?;
            let single = shape != Shape::All;
            if single && rows.nrows() == 0 {
                return Ok(py.None().into_bound(py));
            }
            let codecs = stmt
                .codecs()
                .map_err(|m| py_err(py, "UnsupportedTypeError", m))?;
            // Per column: encode values in the form their field takes (see
            // `msgpack::encode_value`): json/jsonb as text, uuid as 16-byte bin.
            let field_form: Vec<bool> = names
                .iter()
                .zip(codecs.iter())
                .map(|(name, codec)| match codec {
                    decode::Codec::Json | decode::Codec::Jsonb => {
                        fields.text_columns.iter().any(|t| t == name)
                    }
                    decode::Codec::Uuid => fields.uuid_columns.iter().any(|t| t == name),
                    _ => false,
                })
                .collect();
            let encoded = match target {
                Target::Json(_, non_finite) => {
                    json::encode_rows(rows, &names, &codecs, &field_form, single, *non_finite)
                }
                _ => msgpack::encode_rows(rows, &names, &codecs, &field_form, single),
            }
            .map_err(|m| py_err(py, "DecodeError", m))?;
            Ok(PyBytes::new(py, &encoded).into_any())
        }
        target @ (Target::Tuple | Target::Struct(_)) => {
            if shape != Shape::All {
                // Single-row shapes: at most one row was buffered.
                let mut binding = None;
                let mut maker = RowMaker::new(py, target, stmt, &mut binding)?;
                return match rows.nrows() {
                    0 => Ok(py.None().into_bound(py)),
                    _ => maker.make(py, rows, 0),
                };
            }
            let decoded = decode_rows(py, target, stmt, rows)?;
            let acc = request
                .acc
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take();
            match acc {
                None => Ok(decoded),
                Some(list) => {
                    let list = list.into_bound(py);
                    list.call_method1(intern!(py, "extend"), (decoded,))?;
                    Ok(list.into_any())
                }
            }
        }
    }
}
