// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Embedded V8 pump. Isolate handles and promise resolvers stay on this thread;
//! native SDK work crosses bounded channels back to its owning invocation.
use super::*;
mod codec;
mod completion;
mod progress;
mod wake;
mod writes;
use anyhow::Context as _;
use progress::{Observation, Phase, Progress};
use std::{
    cell::RefCell,
    collections::HashMap,
    rc::Rc,
    sync::{Mutex, Once},
    time::Instant,
};
pub(super) use wake::Signals;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Interruption {
    RequestedShutdown,
    ExecutionBudget,
    RuntimeFailure,
}

#[derive(Default)]
struct WatchState {
    deadline: Option<Instant>,
    sleeping_until: Option<Instant>,
    done: bool,
    // The first observed cause survives deadline clearing and host teardown.
    interruption: Option<Interruption>,
    progress: Option<Progress>,
    observation: Option<Observation>,
}

impl WatchState {
    fn arm(&mut self, budget: Duration, phase: Phase, signals: &Signals) {
        let now = Instant::now();
        let end = now + budget;
        self.deadline = Some(end);
        // A stale earlier alarm is safe. The watchdog rechecks the current
        // deadline under this lock before it can interrupt a later turn.
        if self.sleeping_until.is_none_or(|alarm| end < alarm) {
            signals.watchdog.notify();
        }
        self.progress = Some(Progress::new(phase, now, progress::thread_cpu()));
    }

    fn phase(&mut self, phase: Phase) {
        if let Some(progress) = &mut self.progress {
            progress.phase(phase, Instant::now());
        }
    }

    fn clear(&mut self) {
        self.deadline = None;
        self.progress = None;
    }
}

fn budget_failure(watch: &Mutex<WatchState>) -> anyhow::Error {
    let observed = watch.lock().unwrap().observation;
    let error = anyhow::anyhow!("JavaScript engine turn exceeded execution budget");
    match observed {
        Some(observed) => error.context(observed.report(Instant::now(), progress::thread_cpu())),
        None => error,
    }
}

/// Only an interrupted V8 boundary can produce this private marker. Bootstrap
/// may join that requested stop without replacing the host's original result.
#[derive(Debug)]
pub(super) struct RequestedShutdown;

impl std::fmt::Display for RequestedShutdown {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("JavaScript interrupted by requested shutdown")
    }
}

impl std::error::Error for RequestedShutdown {}

fn v8_failure(
    scope: &v8::PinScope,
    watch: &Mutex<WatchState>,
    message: &'static str,
) -> anyhow::Error {
    if scope.is_execution_terminating() {
        // Drop the observation lock before formatting an error from its saved
        // snapshot. The original error remains the root cause.
        let interruption = watch.lock().unwrap().interruption;
        match interruption {
            Some(Interruption::RequestedShutdown) => return RequestedShutdown.into(),
            Some(Interruption::ExecutionBudget) => return budget_failure(watch),
            Some(Interruption::RuntimeFailure) => {
                return anyhow::anyhow!("JavaScript interrupted by runtime failure")
            }
            None => {}
        }
    }
    anyhow::anyhow!(message)
}

struct InvocationState {
    start: Start,
    retained: bool,
    activation: Option<u64>,
    promise: Option<v8::Global<v8::Promise>>,
    operations: usize,
    pending: usize,
    response: bool,
    response_pending: bool,
    mutation: bool,
    storage_pending: bool,
    wrote: bool,
}

struct Operation {
    completion: bool,
    invocation: u64,
    mutation: bool,
    resolver: v8::Global<v8::PromiseResolver>,
    cancellation: Option<cellule::sdk::web::AbortController>,
}

/// A private function created during checked admission can cancel only that
/// operation. An AbortSignal may invoke it from a different continuation.
fn cancel_operation(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue,
) {
    let Some(state) = scope.get_slot::<Shared>().cloned() else {
        return;
    };
    let Some(id) = args.data().number_value(scope) else {
        return;
    };
    let controller = {
        let state = state.borrow();
        state.operations.get(&(id as u64)).and_then(|operation| {
            state
                .invocations
                .get(&operation.invocation)
                .filter(|invocation| {
                    !state.runtime.closed.load(Ordering::Acquire)
                        && invocation.start.active.load(Ordering::Acquire)
                        && invocation.start.owner.load(Ordering::Acquire)
                })
                .and(operation.cancellation.clone())
        })
    };
    if let Some(controller) = controller {
        if controller.abort(None).is_err() {
            refuse(scope, "RuntimeFailed");
        }
    }
}

fn expire(scope: &mut v8::PinScope, operation: Operation) -> Result<()> {
    // Settle the same private reply shape as Node revocation. The facade turns
    // it into a typed rejection so application catch/finally blocks can run.
    // Already submitted work may have committed; cancellation cannot prove it
    // did not. Any new SDK call from cleanup is refused by invocation liveness.
    let id = v8::Number::new(scope, operation.invocation as f64);
    scope.set_continuation_preserved_embedder_data(id.into());
    let resolver = v8::Local::new(scope, &operation.resolver);
    let payload = v8::String::new(
        scope,
        r#"{"ok":false,"error":"ContextExpired","code":"ContextExpired","outcome":"unknown"}"#,
    )
    .context("JavaScript cancellation allocation failed")?;
    let undefined = v8::undefined(scope);
    let result = v8::Array::new_with_elements(scope, &[payload.into(), undefined.into()]);
    resolver.resolve(scope, result.into());
    Ok(())
}

struct State {
    runtime: Arc<Runtime>,
    invocations: HashMap<u64, InvocationState>,
    operations: HashMap<u64, Operation>,
    budgets: super::budgets::Budgets,
    objects: HashMap<u64, Life>,
}

// V8 callbacks share state only within the isolate thread. Never hold a borrow
// across application JavaScript, including property access or value conversion.
type Shared = Rc<RefCell<State>>;
#[path = "../v8_budgets.rs"]
mod budget_controls;

fn continuation(scope: &mut v8::PinScope) -> Option<(u64, Option<u64>, bool)> {
    let current = scope.get_continuation_preserved_embedder_data();
    if let Ok(number) = v8::Local::<v8::Number>::try_from(current) {
        return Some((number.value() as u64, None, false));
    }
    let frame = v8::Local::<v8::Array>::try_from(current).ok()?;
    let invocation = frame.get_index(scope, 0)?;
    let callback = frame.get_index(scope, 1)?;
    let synchronous = frame.get_index(scope, 2)?.is_true();
    Some((
        v8::Local::<v8::Number>::try_from(invocation).ok()?.value() as u64,
        Some(v8::Local::<v8::Number>::try_from(callback).ok()?.value() as u64),
        synchronous,
    ))
}

fn scoped_callback(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue,
) {
    let Some((invocation, _, _)) = continuation(scope) else {
        return refuse(scope, "ContextExpired");
    };
    let Ok(requested) = v8::Local::<v8::Number>::try_from(args.get(0)) else {
        return refuse(scope, "ContextMismatch");
    };
    if requested.value() != invocation as f64 {
        return refuse(scope, "ContextMismatch");
    }
    let Ok(callback_scope) = v8::Local::<v8::Number>::try_from(args.get(1)) else {
        return refuse(scope, "ValidationError");
    };
    let value = callback_scope.value();
    if !value.is_finite() || value < 1.0 || value.fract() != 0.0 || value > 9_007_199_254_740_991.0
    {
        return refuse(scope, "ValidationError");
    }
    let Ok(callback) = v8::Local::<v8::Function>::try_from(args.get(2)) else {
        return refuse(scope, "ValidationError");
    };
    let previous = scope.get_continuation_preserved_embedder_data();
    let invocation = v8::Number::new(scope, invocation as f64);
    let synchronous = v8::Boolean::new(scope, args.get(3).is_true());
    let frame = v8::Array::new_with_elements(
        scope,
        &[invocation.into(), callback_scope.into(), synchronous.into()],
    );
    scope.set_continuation_preserved_embedder_data(frame.into());
    let undefined = v8::undefined(scope);
    let result = callback.call(scope, undefined.into(), &[]);
    scope.set_continuation_preserved_embedder_data(previous);
    if let Some(result) = result {
        if synchronous.is_true() && result.is_promise() {
            if let Some(text) =
                v8::String::new(scope, "transactionSync callback must not return a Promise")
            {
                let error = v8::Exception::type_error(scope, text);
                scope.throw_exception(error);
            }
            return;
        }
        rv.set(result);
    }
}

fn refuse(scope: &v8::PinScope, message: &str) {
    if let Some(text) = v8::String::new(scope, message) {
        let exception = v8::Exception::error(scope, text);
        scope.throw_exception(exception);
    }
}

// Once submitted, an unavailable synchronous result cannot prove rollback.
fn unknown(scope: &v8::PinScope, rv: &mut v8::ReturnValue) {
    if let Some(payload) = v8::String::new(
        scope,
        r#"{"ok":false,"error":"ContextExpired","code":"ContextExpired","outcome":"unknown"}"#,
    ) {
        rv.set(payload.into());
    }
}

// A Workers Durable Object state lives across events, while its SDK authority
// does not. Reacquire only the current continuation's own native activation.
fn current_activation(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue,
) {
    let Some((invocation, callback_scope, _)) = continuation(scope) else {
        return refuse(scope, "ContextExpired");
    };
    let requested = if args.length() == 0 {
        None
    } else {
        let Ok(requested) = v8::Local::<v8::Number>::try_from(args.get(0)) else {
            return refuse(scope, "ContextMismatch");
        };
        Some(requested.value())
    };
    let Some(shared) = scope.get_slot::<Shared>().cloned() else {
        return;
    };
    let state = shared.borrow();
    let Some(active) = state.invocations.get(&invocation) else {
        return refuse(scope, "ContextExpired");
    };
    if state.runtime.closed.load(Ordering::Acquire)
        || !active.start.active.load(Ordering::Acquire)
        || !active.start.owner.load(Ordering::Acquire)
    {
        return refuse(scope, "ContextExpired");
    }
    if requested.is_some_and(|requested| active.activation.map(|id| id as f64) != Some(requested)) {
        return refuse(scope, "ContextMismatch");
    }
    if args.length() > 1 {
        let Ok(expected) = v8::Local::<v8::Number>::try_from(args.get(1)) else {
            return refuse(scope, "ContextMismatch");
        };
        if callback_scope.map(|id| id as f64) != Some(expected.value()) {
            return refuse(scope, "ContextMismatch");
        }
    }
    rv.set(v8::Number::new(scope, invocation as f64).into());
}

// Private continuation metadata for joining callback-owned void controls.
// This supplies no authority; every native operation still checks its scope.
fn current_callback(
    scope: &mut v8::PinScope,
    _args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue,
) {
    if let Some((_, Some(callback), _)) = continuation(scope) {
        rv.set(v8::Number::new(scope, callback as f64).into());
    } else {
        rv.set(v8::null(scope).into());
    }
}

fn operation(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue,
) {
    dispatch_operation(scope, args, &mut rv, false);
}

fn synchronous(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue,
) {
    dispatch_operation(scope, args, &mut rv, true);
}

fn dispatch_operation(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    rv: &mut v8::ReturnValue,
    synchronous: bool,
) {
    let Some(state) = scope.get_slot::<Shared>().cloned() else {
        return;
    };
    // Promise continuations carry their invocation ID. A facade saved by another
    // invocation must not borrow the currently executing call's authority.
    let Some((invocation, callback_scope, synchronous_callback)) = continuation(scope) else {
        return refuse(scope, "ContextExpired");
    };
    let Some(requested) = args.get(0).number_value(scope) else {
        return refuse(scope, "ContextMismatch");
    };
    if invocation as f64 != requested {
        return refuse(scope, "ContextMismatch");
    }
    if synchronous_callback && !synchronous {
        return refuse(scope, "UnsupportedOperation");
    }

    // Require primitive strings: no user conversion while native state is borrowed.
    let Ok(name) = v8::Local::<v8::String>::try_from(args.get(1)) else {
        return refuse(scope, "ValidationError");
    };
    let Ok(payload) = v8::Local::<v8::String>::try_from(args.get(2)) else {
        return refuse(scope, "ValidationError");
    };
    let limit = state.borrow().runtime.options.max_value_bytes;
    let payload_bytes = payload.utf8_length(scope);
    if name.length() > 64 || payload_bytes > limit {
        return refuse(scope, "ValueLimit");
    }
    let name = name.to_rust_string_lossy(scope);
    if synchronous && !supports_synchronous(&name) {
        return refuse(scope, "UnsupportedOperation");
    }
    let shared = state.clone();
    let body = match super::binary::view(scope, args.get(3), limit) {
        Ok(body) => body,
        Err(_) => return refuse(scope, "ValidationError"),
    };
    if (name == "cell.call") != body.is_some() {
        return refuse(scope, "ValidationError");
    }
    let mut state = state.borrow_mut();
    let runtime = state.runtime.clone();
    let budget = if !args.get(4).is_undefined() {
        if name != "cell.call" || !args.get(4).is_number() {
            return refuse(scope, "ContextMismatch");
        }
        let Some(id) = args.get(4).number_value(scope).filter(|id| {
            id.is_finite() && *id > 0.0 && id.fract() == 0.0 && *id <= 9_007_199_254_740_991.0
        }) else {
            return refuse(scope, "ContextMismatch");
        };
        match state.budgets.get(invocation, id as u64) {
            Ok(budget) => Some(budget),
            Err(error) => return refuse(scope, error),
        }
    } else {
        None
    };
    let Some(active) = state.invocations.get_mut(&invocation) else {
        return refuse(scope, "ContextExpired");
    };
    if runtime.closed.load(Ordering::Acquire)
        || !active.start.active.load(Ordering::Acquire)
        || !active.start.owner.load(Ordering::Acquire)
    {
        return refuse(scope, "ContextExpired");
    }
    if name == "$check" {
        return;
    }
    if name == "$rpc_budget" {
        drop(state);
        return budget_controls::begin(scope, invocation, *rv);
    }

    let mutation = requires_mutation_slot(&name);
    let completion = name == "workers.lifetime.response";
    // Exactly one publication can use the reserved completion slot even when
    // ordinary SDK work has exhausted its pending or total-operation budget.
    if (completion && active.response)
        || (!completion
            && (active.pending - usize::from(active.response_pending)
                >= runtime.options.max_pending_operations
                || active.operations >= runtime.options.max_operations))
    {
        return refuse(scope, "OperationLimit");
    }
    if mutation && active.mutation {
        return refuse(scope, "ConcurrentMutation");
    }

    let Some(size) = payload_bytes.checked_add(body.as_ref().map_or(0, |view| view.byte_length()))
    else {
        return refuse(scope, "ValueLimit");
    };
    if size > limit {
        return refuse(scope, "ValueLimit");
    }
    let Ok(bytes) = runtime.reserve(size) else {
        return refuse(scope, "BridgeLimit");
    };
    // Check liveness, operation admission and byte capacity before materializing
    // either owned payload. The view is private/fixed and no JS runs here.
    let payload = payload.to_rust_string_lossy(scope);
    let body = match super::binary::copy_view(body) {
        Ok(body) => body,
        Err(_) => return refuse(scope, "ValidationError"),
    };
    #[cfg(test)]
    runtime
        .attachment_copied
        .fetch_add(body.as_ref().map_or(0, Vec::len) as u64, Ordering::Relaxed);
    let Ok(id) = runtime.id() else {
        return refuse(scope, "OperationLimit");
    };
    let Some(resolver) = v8::PromiseResolver::new(scope) else {
        return refuse(scope, "RuntimeFailed");
    };
    let (synchronous_sender, synchronous_reply) = if synchronous {
        let (sender, receiver) = channel::channel(1);
        (Some(sender), Some(receiver))
    } else {
        (None, None)
    };
    let cancellation =
        super::supports_operation_cancellation(&name).then(cellule::sdk::web::AbortController::new);
    let cancel = if cancellation.is_some() {
        let data = v8::Number::new(scope, id as f64);
        let Some(cancel) = v8::Function::builder(cancel_operation)
            .data(data.into())
            .build(scope)
        else {
            return refuse(scope, "RuntimeFailed");
        };
        Some(cancel)
    } else {
        None
    };
    // The host can revoke these atomics while copies or resolver allocation run.
    // Retain the post-copy authority check before publishing any native work.
    if runtime.closed.load(Ordering::Acquire)
        || !active.start.active.load(Ordering::Acquire)
        || !active.start.owner.load(Ordering::Acquire)
    {
        return refuse(scope, "ContextExpired");
    }
    let storage = matches!(name.as_str(), "storage.sql" | "storage.apply");
    if active
        .start
        .sender
        .try_send(Event::Operation {
            id,
            name,
            payload,
            callback_scope,
            blocking: synchronous,
            synchronous: synchronous_sender,
            body,
            signal: cancellation.as_ref().map(|controller| controller.signal()),
            budget,
            _bytes: bytes,
        })
        .is_err()
    {
        return refuse(scope, "OperationLimit");
    }

    if completion {
        active.response = true;
        active.response_pending = true;
    } else {
        active.operations += 1;
    }
    active.pending += 1;
    active.mutation |= mutation;
    active.storage_pending |= storage && !synchronous;
    if let Some(mut receive) = synchronous_reply {
        let life = active.start.active.clone();
        let owner = active.start.owner.clone();
        // Release isolate state before blocking; no runtime thread touches cell
        // storage. The host future still owns all SDK authority and effects.
        drop(state);
        let until = Instant::now() + runtime.options.turn_timeout;
        // Register for both delivery and sender drop. Revocation and shutdown
        // signal the same waiter even if the host still holds its reply slot.
        let signal = &runtime.signals.as_ref().unwrap().synchronous;
        let waker = std::task::Waker::from(signal.clone());
        let mut context = std::task::Context::from_waker(&waker);
        let reply = loop {
            if runtime.closed.load(Ordering::Acquire)
                || !life.load(Ordering::Acquire)
                || !owner.load(Ordering::Acquire)
                || Instant::now() >= until
            {
                life.store(false, Ordering::Release);
                return unknown(scope, rv);
            }
            match receive.poll_recv(&mut context) {
                std::task::Poll::Ready(Some(reply)) => break reply,
                std::task::Poll::Pending => signal.wait(Some(until)),
                std::task::Poll::Ready(None) => {
                    life.store(false, Ordering::Release);
                    return unknown(scope, rv);
                }
            }
        };
        if reply.invocation != invocation || reply.id != id {
            runtime.close();
            return unknown(scope, rv);
        }
        if !life.load(Ordering::Acquire) || !owner.load(Ordering::Acquire) {
            life.store(false, Ordering::Release);
            return unknown(scope, rv);
        }
        {
            let mut state = shared.borrow_mut();
            if let Some(active) = state.invocations.get_mut(&invocation) {
                active.pending -= 1;
                if mutation {
                    active.mutation = false;
                }
            }
        }
        let Some(payload) = v8::String::new(scope, &reply.payload) else {
            runtime.close();
            return unknown(scope, rv);
        };
        rv.set(payload.into());
        return;
    }
    let promise = resolver.get_promise(scope);
    state.operations.insert(
        id,
        Operation {
            completion,
            invocation,
            mutation,
            resolver: v8::Global::new(scope, resolver),
            cancellation,
        },
    );
    if let Some(cancel) = cancel {
        let admitted = v8::Array::new_with_elements(scope, &[promise.into(), cancel.into()]);
        rv.set(admitted.into());
    } else {
        rv.set(promise.into());
    }
}

fn startup_failure(
    scope: &v8::PinScope,
    watch: &Mutex<WatchState>,
    phase: &'static str,
    action: &'static str,
) -> anyhow::Error {
    let failure = v8_failure(scope, watch, "JavaScript startup script failed");
    if failure.is::<RequestedShutdown>() {
        return failure;
    }
    // Fixed host labels and the private watchdog cause only. Never format a
    // caught exception, source text, path or an application-controlled property.
    anyhow::anyhow!("JavaScript startup {phase} {action} failed: {failure}")
}

fn script<'s>(
    scope: &v8::PinScope<'s, '_>,
    source: &str,
    watch: &Mutex<WatchState>,
    phase: &'static str,
) -> Result<v8::Local<'s, v8::Value>> {
    let code = v8::String::new(scope, source)
        .ok_or_else(|| startup_failure(scope, watch, phase, "allocation"))?;
    let script = v8::Script::compile(scope, code, None)
        .ok_or_else(|| startup_failure(scope, watch, phase, "compilation"))?;
    script
        .run(scope)
        .ok_or_else(|| startup_failure(scope, watch, phase, "execution"))
}

fn function<'s>(
    scope: &v8::PinScope<'s, '_>,
    value: v8::Local<v8::Object>,
    name: &str,
) -> Result<v8::Local<'s, v8::Function>> {
    let key = v8::String::new(scope, name).context("JavaScript key allocation failed")?;
    value
        .get(scope, key.into())
        .and_then(|v| v8::Local::<v8::Function>::try_from(v).ok())
        .context("JavaScript runtime function missing")
}

pub(super) fn run(
    runtime: Arc<Runtime>,
    source: Source,
    starts: mpsc::Receiver<Start>,
    replies: mpsc::Receiver<Reply>,
    ready: mpsc::SyncSender<Result<()>>,
) -> Result<()> {
    static INIT: Once = Once::new();
    INIT.call_once(|| {
        v8::V8::initialize_platform(v8::new_default_platform(0, false).make_shared());
        v8::V8::initialize();
    });
    let mut isolate =
        v8::Isolate::new(v8::CreateParams::default().heap_limits(0, runtime.options.heap_bytes));
    isolate.set_microtasks_policy(v8::MicrotasksPolicy::Explicit);
    let handle = isolate.thread_safe_handle();
    // The watchdog holds this mutex only while observing/terminating the isolate;
    // clearing it synchronizes against termination of a subsequent idle turn.
    let watch = Arc::new(Mutex::new(WatchState::default()));
    let signals = runtime.signals.as_ref().unwrap();
    let watch_state = watch.clone();
    let watchdog_runtime = runtime.clone();
    let watchdog = std::thread::spawn(move || {
        let signal = &watchdog_runtime.signals.as_ref().unwrap().watchdog;
        let mut alarm = None;
        loop {
            signal.wait(alarm);
            let mut state = watch_state.lock().unwrap();
            if state.done {
                break;
            }
            alarm = state.deadline;
            state.sleeping_until = alarm;
            let Some(end) = alarm else { continue };
            // Expiry wins if both conditions are observed together. A host
            // shutdown cannot hide an already expired startup or turn budget.
            let now = Instant::now();
            let cause = if now >= end {
                Interruption::ExecutionBudget
            } else if watchdog_runtime.closed.load(Ordering::Acquire) {
                if watchdog_runtime.shutdown_requested() {
                    Interruption::RequestedShutdown
                } else {
                    Interruption::RuntimeFailure
                }
            } else {
                continue;
            };
            if state.interruption.is_none() && cause == Interruption::ExecutionBudget {
                state.observation = state.progress.map(|progress| progress.observe(now));
            }
            state.interruption.get_or_insert(cause);
            if cause == Interruption::ExecutionBudget {
                // Record failure before V8 unwinds; a later host return cannot
                // relabel an observed budget expiry as requested shutdown.
                watchdog_runtime.record_stop(StopReason::Failure);
            }
            handle.terminate_execution();
            watchdog_runtime.close();
            break;
        }
    });

    // Always stop/join the watchdog before dropping its isolate, including errors.
    struct Watchdog<'a> {
        state: &'a Mutex<WatchState>,
        signal: &'a wake::Signal,
        thread: Option<std::thread::JoinHandle<()>>,
    }

    impl Drop for Watchdog<'_> {
        fn drop(&mut self) {
            self.state.lock().unwrap().done = true;
            self.signal.notify();
            if let Some(thread) = self.thread.take() {
                let _ = thread.join();
            }
        }
    }
    let _watchdog = Watchdog {
        state: &watch,
        signal: &signals.watchdog,
        thread: Some(watchdog),
    };
    let state = Rc::new(RefCell::new(State {
        runtime: runtime.clone(),
        invocations: HashMap::new(),
        operations: HashMap::new(),
        budgets: super::budgets::Budgets::default(),
        objects: HashMap::new(),
    }));
    isolate.set_slot(state.clone());
    watch
        .lock()
        .unwrap()
        .arm(runtime.options.startup_timeout, Phase::Startup, signals);
    v8::scope!(let scope, &mut isolate);
    let context = v8::Context::new(scope, Default::default());
    let scope = &mut v8::ContextScope::new(scope, context);
    let scope = std::pin::pin!(v8::TryCatch::new(scope));
    let scope = &mut scope.init();
    super::encoding::install(
        scope,
        runtime.options.max_value_bytes,
        runtime.options.max_text_decoders,
    )?;
    let host =
        v8::Function::new(scope, operation).context("JavaScript bridge initialization failed")?;
    let synchronous = v8::Function::new(scope, synchronous)
        .context("JavaScript synchronous bridge initialization failed")?;
    let current = v8::Function::new(scope, current_activation)
        .context("JavaScript activation bridge initialization failed")?;
    let encode = v8::Function::new(scope, codec::encode)
        .context("JavaScript clone encoder initialization failed")?;
    let decode = v8::Function::new(scope, codec::decode)
        .context("JavaScript clone decoder initialization failed")?;
    let scoped = v8::Function::new(scope, scoped_callback)
        .context("JavaScript callback scope initialization failed")?;
    let current_callback = v8::Function::new(scope, current_callback)
        .context("JavaScript callback metadata initialization failed")?;
    let factory = script(scope, include_str!("../runner.js"), &watch, "runner")?;
    let factory = v8::Local::<v8::Function>::try_from(factory)?;
    let delegates = script(scope, include_str!("../delegates.js"), &watch, "delegates")?;
    let rpc_streams = script(
        scope,
        include_str!("../rpc_streams.js"),
        &watch,
        "stream readers",
    )?;
    let rpc_writables = script(
        scope,
        include_str!("../rpc_writable.js"),
        &watch,
        "stream writers",
    )?;
    let rpc_inputs = script(
        scope,
        include_str!("../rpc_inputs.js"),
        &watch,
        "request inputs",
    )?;
    let rpc_messages = script(
        scope,
        include_str!("../rpc_messages.js"),
        &watch,
        "message events",
    )?;
    let rpc_requests = script(
        scope,
        include_str!("../rpc_requests.js"),
        &watch,
        "request events",
    )?;
    let undefined = v8::undefined(scope);
    // Capture pristine builtins before application initialization can change them.
    let factory = factory
        .call(
            scope,
            undefined.into(),
            &[
                host.into(),
                synchronous.into(),
                current.into(),
                encode.into(),
                decode.into(),
                scoped.into(),
                undefined.into(),
                delegates,
                rpc_streams,
                rpc_writables,
                rpc_inputs,
                rpc_messages,
                rpc_requests,
                current_callback.into(),
            ],
        )
        .context("JavaScript facade initialization failed")?;
    let factory = v8::Local::<v8::Function>::try_from(factory)?;
    script(scope, &source.code, &watch, "application")?;
    let app = script(scope, "CelluleApp", &watch, "application export")?;
    let descriptor = v8::String::new(scope, &source.descriptor().to_string())
        .context("JavaScript descriptor failed")?;
    let maximum = v8::Number::new(scope, runtime.options.max_objects as f64);
    let lifetime_limit = v8::Number::new(scope, runtime.options.max_batch_operations as f64);
    let runner = factory
        .call(
            scope,
            undefined.into(),
            &[
                app,
                descriptor.into(),
                maximum.into(),
                lifetime_limit.into(),
            ],
        )
        .context("JavaScript registrations are invalid")?;
    let runner = v8::Local::<v8::Object>::try_from(runner)?;
    let dispatch = v8::Global::new(scope, function(scope, runner, "dispatch")?);
    let retire = v8::Global::new(scope, function(scope, runner, "retire")?);
    let cancel = v8::Global::new(scope, function(scope, runner, "cancel")?);
    let background = v8::Global::new(scope, function(scope, runner, "background")?);
    watch.lock().unwrap().clear();
    // Run an initial checkpoint for jobs queued during application startup.
    let mut checkpoint = true;
    let _ = ready.send(Ok(()));
    let mut writes = writes::Writes::default();
    let mut flush_at = None;
    let mut finished = Vec::new();
    loop {
        if !checkpoint {
            signals.turn.wait(flush_at);
        }
        if runtime.closed.load(Ordering::Acquire) {
            break;
        }
        // A producer can notify while the previous pass is already draining
        // its queue. Only enter V8 for real work. Claim revocation *before*
        // scanning invocations so a concurrent revoke still gets another pass.
        let revoked = signals.take_revocation();
        // Don't cache an empty reply iterator across the admission probe.
        // A sibling's SQL reply can arrive while setting up this turn.
        let first_reply = replies.try_recv().ok();
        let mut ready_starts = starts.try_iter().peekable();
        if !checkpoint && !revoked && first_reply.is_none() && ready_starts.peek().is_none() {
            // A write timer only publishes completed native events. It needs
            // neither an isolate checkpoint nor a fresh JS execution budget.
            if let Some(deadline) = flush_at {
                let now = Instant::now();
                if now >= deadline {
                    flush_at = writes.flush(&state.borrow().invocations, now);
                }
            }
            continue;
        }
        #[cfg(test)]
        signals.turns.fetch_add(1, Ordering::Relaxed);
        // One fresh handle scope per pump iteration: no retained transient handles.
        let parent: &mut v8::PinScope = scope;
        v8::scope!(let turn, parent);
        // One budget covers the entire pump pass, including all admitted calls
        // and the microtask checkpoint below. It is not a per-handler I/O timeout.
        watch
            .lock()
            .unwrap()
            .arm(runtime.options.turn_timeout, Phase::Replies, signals);
        // Service replies before admission. Never wait for one invocation to finish.
        for reply in first_reply
            .into_iter()
            .chain(replies.try_iter())
            .take(runtime.options.max_invocations * runtime.options.max_pending_operations)
        {
            let operation = state.borrow_mut().operations.remove(&reply.id);
            if let Some(operation) = operation {
                if operation.invocation != reply.invocation {
                    anyhow::bail!("JavaScript reply identity mismatch")
                }
                let live = {
                    let mut state = state.borrow_mut();
                    state
                        .invocations
                        .get_mut(&reply.invocation)
                        .is_some_and(|inv| {
                            inv.pending -= 1;
                            if operation.completion {
                                inv.response_pending = false;
                            }
                            if operation.mutation {
                                inv.mutation = false;
                                inv.storage_pending = false;
                                inv.wrote |= reply.wrote;
                            }
                            inv.start.active.load(Ordering::Acquire)
                                && inv.start.owner.load(Ordering::Acquire)
                        })
                };
                if live {
                    let id = v8::Number::new(turn, reply.invocation as f64);
                    turn.set_continuation_preserved_embedder_data(id.into());
                    let resolver = v8::Local::new(turn, &operation.resolver);
                    let payload = v8::String::new(turn, &reply.payload)
                        .context("JavaScript reply allocation failed")?;
                    // Only binary replies need a second slot. Resolve ordinary
                    // SDK operations directly with their JSON string.
                    if let Some(body) = reply.body {
                        let body = super::binary::value(turn, Some(body))?;
                        let result = v8::Array::new_with_elements(turn, &[payload.into(), body]);
                        resolver.resolve(turn, result.into());
                    } else {
                        resolver.resolve(turn, payload.into());
                    }
                } else {
                    expire(turn, operation)?;
                }
            }
        }

        watch.lock().unwrap().phase(Phase::Admission);
        for mut start in ready_starts.take(runtime.options.max_invocations) {
            if !start.active.load(Ordering::Acquire) || !start.owner.load(Ordering::Acquire) {
                continue;
            }
            if let Some(object) = start.payload.object {
                let mut state = state.borrow_mut();
                if !state.objects.contains_key(&object)
                    && state.objects.len() >= runtime.options.max_objects
                {
                    start.active.store(false, Ordering::Release);
                    let _ = start.sender.try_send(Event::Complete {
                        payload: "null".into(),
                        body: None,
                        failed: true,
                        _bytes: start
                            ._completion
                            .take()
                            .context("V8 completion reservation missing")?,
                    });
                    continue;
                }
                state.objects.insert(object, start.owner.clone());
            }
            let id = start.id;
            let value = v8::String::new(turn, start.payload.encoded())
                .context("JavaScript invocation allocation failed")?;
            let body = super::binary::value(turn, start.body.take())?;
            state.borrow_mut().invocations.insert(
                id,
                InvocationState {
                    retained: source.workers_lifetimes && !start.payload.rpc,
                    activation: start.payload.object,
                    start,
                    promise: None,
                    operations: 0,
                    pending: 0,
                    response: false,
                    response_pending: false,
                    mutation: false,
                    storage_pending: false,
                    wrote: false,
                },
            );
            let token = v8::Number::new(turn, id as f64);
            turn.set_continuation_preserved_embedder_data(token.into());
            let dispatch = v8::Local::new(turn, &dispatch);
            let result = dispatch
                .call(turn, undefined.into(), &[token.into(), value.into(), body])
                .ok_or_else(|| v8_failure(turn, &watch, "JavaScript dispatch failed"))?;
            let promise = v8::Local::<v8::Promise>::try_from(result)?;
            state.borrow_mut().invocations.get_mut(&id).unwrap().promise =
                Some(v8::Global::new(turn, promise));
        }

        // Clear ambient authority; queued continuations restore their own IDs.
        turn.set_continuation_preserved_embedder_data(undefined.into());
        watch.lock().unwrap().phase(Phase::Microtasks);
        turn.perform_microtask_checkpoint();
        if turn.is_execution_terminating() {
            return Err(v8_failure(
                turn,
                &watch,
                "JavaScript microtask checkpoint interrupted",
            ));
        }

        watch.lock().unwrap().phase(Phase::Completion);
        let mut backgrounds = HashMap::new();
        if source.workers_lifetimes {
            // Drop the RefCell borrow before calling JS, including its private
            // query: user-modified builtins must never reenter borrowed state.
            // Only a settled dispatcher without outstanding operations can
            // finish on this pass. Pending jobs are queried again after their
            // next checkpoint, including jobs registered by derived promises.
            let ids: Vec<_> = state
                .borrow()
                .invocations
                .iter()
                .filter(|(_, inv)| inv.retained && inv.pending == 0)
                .filter_map(|(&id, inv)| {
                    let promise = v8::Local::new(turn, inv.promise.as_ref()?);
                    (promise.state() != v8::PromiseState::Pending).then_some(id)
                })
                .collect();
            turn.set_continuation_preserved_embedder_data(undefined.into());
            for id in ids {
                let background = v8::Local::new(turn, &background);
                let token = v8::Number::new(turn, id as f64);
                #[cfg(test)]
                signals.background_queries.fetch_add(1, Ordering::Relaxed);
                let result = background
                    .call(turn, undefined.into(), &[token.into()])
                    .ok_or_else(|| {
                        v8_failure(turn, &watch, "JavaScript background state query failed")
                    })?;
                let status = v8::Local::<v8::Number>::try_from(result)?.value();
                ensure!(
                    matches!(status, 0.0 | 1.0 | 2.0),
                    "invalid JavaScript background state"
                );
                backgrounds.insert(id, status);
            }
        }
        finished.clear();
        for (&id, invocation) in &state.borrow().invocations {
            if !invocation.start.active.load(Ordering::Acquire)
                || !invocation.start.owner.load(Ordering::Acquire)
            {
                finished.push(id);
                continue;
            }
            let promise = v8::Local::new(
                turn,
                invocation
                    .promise
                    .as_ref()
                    .context("JavaScript invocation promise missing")?,
            );
            let status = promise.state();
            if status == v8::PromiseState::Pending {
                continue;
            }
            // A Workers dispatcher can resolve before a derived continuation
            // registers more native I/O. Complete only after this full V8
            // checkpoint has no owned jobs or unresolved operations.
            if invocation.retained
                && (invocation.pending != 0 || backgrounds.get(&id) == Some(&0.0))
            {
                continue;
            }
            let rejected = status == v8::PromiseState::Rejected;
            let unsettled = invocation.pending != 0 || state.borrow().budgets.has(id);
            let failed = rejected || unsettled || backgrounds.get(&id) == Some(&2.0);
            invocation.start.active.store(false, Ordering::Release);
            let result = promise.result(turn);
            let outcome = if rejected && !unsettled {
                completion::Outcome::Rejected(result)
            } else if failed {
                completion::Outcome::Failed
            } else {
                completion::Outcome::Resolved(result)
            };
            let reservation = invocation
                .start
                ._completion
                .take()
                .context("V8 completion reservation missing")?;
            // Both the mailbox slot and its small error payload are reserved
            // independently of capacity held by ordinary operations.
            let completed = completion::event(turn, &runtime, outcome, reservation);
            writes.complete(invocation, completed);
            finished.push(id);
        }
        watch.lock().unwrap().phase(Phase::Cancellation);
        // Only Workers dispatch installs a JS lifetime. Native revocation
        // and abandoned operation cleanup still run for every invocation.
        if source.workers_lifetimes && !finished.is_empty() {
            let cancel = v8::Local::new(turn, &cancel);
            for id in &finished {
                let id = v8::Number::new(turn, *id as f64);
                cancel
                    .call(turn, undefined.into(), &[id.into()])
                    .ok_or_else(|| {
                        v8_failure(turn, &watch, "JavaScript lifetime cancellation failed")
                    })?;
            }
        }
        let abandoned = {
            let mut state = state.borrow_mut();
            let mut pending = false;
            for id in &finished {
                if let Some(invocation) = state.invocations.remove(id) {
                    pending |= invocation.pending != 0;
                }
                state.budgets.retire(*id);
            }
            if pending {
                // All remaining operations belong to either a live invocation
                // or one just removed. Check the live map once per operation.
                let State {
                    invocations,
                    operations,
                    ..
                } = &mut *state;
                operations
                    .extract_if(|_, operation| !invocations.contains_key(&operation.invocation))
                    .map(|(_, operation)| operation)
                    .collect::<Vec<_>>()
            } else {
                Vec::new()
            }
        };
        flush_at = writes.flush(&state.borrow().invocations, Instant::now());
        // Dropping a PromiseResolver leaves awaiters suspended forever. Remove
        // native authority first, then settle every abandoned operation. Its
        // continuations run at the next bounded microtask checkpoint, including
        // cleanup that awaits a separate application promise before resuming.
        checkpoint = !abandoned.is_empty() || (source.workers_lifetimes && !finished.is_empty());
        for operation in abandoned {
            expire(turn, operation)?;
        }

        watch.lock().unwrap().phase(Phase::Retirement);
        // Activation owners are invalidated through Runtime::revoke.
        // Ordinary turns need not walk every resident object.
        if revoked {
            let retired: Vec<_> = state
                .borrow()
                .objects
                .iter()
                .filter(|(_, life)| !life.load(Ordering::Acquire))
                .map(|(&id, _)| id)
                .collect();
            for id in retired {
                state.borrow_mut().objects.remove(&id);
                writes.retire(id);
                let id = v8::Number::new(turn, id as f64);
                let retire = v8::Local::new(turn, &retire);
                retire
                    .call(turn, undefined.into(), &[id.into()])
                    .ok_or_else(|| {
                        v8_failure(turn, &watch, "JavaScript object retirement failed")
                    })?;
            }
        }
        watch.lock().unwrap().clear();
    }
    let expired = watch.lock().unwrap().interruption == Some(Interruption::ExecutionBudget);
    if expired {
        return Err(budget_failure(&watch));
    }
    if scope.is_execution_terminating() {
        return Err(v8_failure(scope, &watch, "JavaScript runtime terminated"));
    }
    Ok(())
}
