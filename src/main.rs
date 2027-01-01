//! Finite passive recorder. Linking belongs to the session owner.
#![forbid(unsafe_code)]
use anyhow::{Result, ensure};
use pipewire as pw;
use pw::{
    filter::{FilterFlags, FilterPortFlags, FilterPortRc, FilterRc},
    properties::properties,
    spa::{param::ParamType, utils::Direction},
};
use record_stream::{Observation, Profile, Route};
use rustix::time::{ClockId, clock_gettime};
use std::{
    env, fs,
    io::Read,
    path::Path,
    sync::{
        Arc,
        atomic::{
            AtomicBool,
            Ordering::{Acquire, Release},
        },
    },
    time::{Duration, Instant},
};
use vortex::{
    VortexSessionDefault,
    io::{
        runtime::BlockingRuntime, runtime::current::CurrentThreadRuntime,
        session::RuntimeSessionExt,
    },
    session::VortexSession,
};

struct Input {
    port: FilterPortRc,
    route: Route,
    ready: AtomicBool,
    failed: Arc<AtomicBool>,
}

fn run(observation: &mut Observation, remote: &str, duration: Option<Duration>) -> Result<()> {
    pw::init();
    let mainloop = pw::main_loop::MainLoopRc::new(None)?;
    let context = pw::context::ContextRc::new(&mainloop, None)?;
    let core = context.connect_rc(Some(properties! { *pw::keys::REMOTE_NAME => remote }))?;
    let failed = Arc::new(AtomicBool::new(false));
    let connection_error = failed.clone();
    let _core_listener = core
        .add_listener_local()
        .error(move |_, _, _, msg| {
            eprintln!("PipeWireAO: {msg}");
            connection_error.store(true, Release);
        })
        .register();
    let mut listeners = Vec::new();
    for feed in observation.feeds() {
        let name = format!("record.{}", feed.route().name);
        let filter = FilterRc::new(
            core.clone(),
            &name,
            properties! {
                *pw::keys::NODE_NAME => name.as_str(),
                *pw::keys::NODE_PASSIVE => "true",
                *pw::keys::MEDIA_CLASS => "Stream/Input/Application",
            },
        )?;
        let params = feed.route().parameters()?;
        let port = filter.add_port(
            Direction::Input,
            FilterPortFlags::MAP_BUFFERS,
            properties! { *pw::keys::PORT_NAME => "input" },
            &mut params.pods(),
        )?;
        let input = Input {
            port,
            route: feed.route().clone(),
            ready: AtomicBool::new(false),
            failed: failed.clone(),
        };
        let listener = filter
            .add_local_listener_with_user_data(input)
            .state_changed(|_, input, _, state| {
                if let pw::filter::FilterState::Error(ref msg) = state {
                    eprintln!("filter error {msg}");
                    input.failed.store(true, Release);
                }
            })
            .param_changed(|_, input, port, id, pod| {
                if id != ParamType::Format.as_raw() || port.is_none() {
                    return;
                }
                let ready = pod.is_some_and(|p| input.route.matches(p));
                input.ready.store(ready, Release);
                if pod.is_some() && !ready {
                    eprintln!("unexpected format {}", input.route.name);
                    input.failed.store(true, Release);
                }
            })
            .process(move |_, input, _| {
                let Some(mut buffer) = input.port.dequeue_buffer() else {
                    return;
                };
                let now = clock_gettime(ClockId::Monotonic);
                let ns = now.tv_sec * 1_000_000_000 + now.tv_nsec;
                if !input.ready.load(Acquire) || feed.capture(ns, &mut buffer).is_err() {
                    input.failed.store(true, Release);
                }
            })
            .register()?;
        // The default callback runs on this process's loop, outside the RTC.
        filter.connect(FilterFlags::empty(), &mut [])?;
        listeners.push(listener);
    }
    let start = Instant::now();
    let (tx, rx) = std::sync::mpsc::channel();
    if duration.is_none() {
        std::thread::spawn(move || {
            let mut command = [0; 5];
            let _ =
                tx.send(std::io::stdin().read_exact(&mut command).is_ok() && &command == b"stop\n");
        });
    }
    while duration.is_none_or(|d| start.elapsed() < d) {
        if let Ok(stop) = rx.try_recv() {
            ensure!(stop, "controller closed without stop");
            break;
        }
        let timeout = duration.map_or(Duration::from_millis(50), |d| {
            d.saturating_sub(start.elapsed())
                .min(Duration::from_millis(50))
        });
        let result = mainloop
            .loop_()
            .iterate(pw::loop_::Timeout::Finite(timeout));
        ensure!(
            result >= 0 && !failed.load(Acquire),
            "capture or negotiation failed"
        );
    }
    drop(listeners);
    Ok(())
}

const USAGE: &str = "Usage: record-stream PROFILE.json NEW_RUN SOCKET DURATION_MS|stdin
       record-stream --check PROFILE.json
       record-stream --help | --version

Create a new run on the named PipeWireAO socket. Link sources externally.
Use a positive duration in milliseconds or send a line containing stop on stdin.
--check validates the profile without opening the socket or creating a run.";

fn load_profile(path: &str) -> Result<Profile> {
    ensure!(
        fs::metadata(path)?.len() <= 1024 * 1024,
        "profile too large"
    );
    Ok(serde_json::from_slice(&fs::read(path)?)?)
}

fn main() -> Result<()> {
    let args: Vec<_> = env::args().skip(1).collect();
    let (profile, root, remote, millis) = match args.as_slice() {
        [flag] if flag == "--help" || flag == "-h" => {
            println!("{USAGE}");
            return Ok(());
        }
        [flag] if flag == "--version" => {
            println!("record-stream {}", env!("CARGO_PKG_VERSION"));
            return Ok(());
        }
        [flag, path] if flag == "--check" => {
            let profile = load_profile(path)?;
            profile.validate()?;
            println!("Valid profile with {} feeds", profile.feeds.len());
            return Ok(());
        }
        [profile, root, remote, millis] => (profile, root, remote, millis),
        _ => anyhow::bail!("{USAGE}"),
    };
    let duration = if millis == "stdin" {
        None
    } else {
        Some(Duration::from_millis(millis.parse()?))
    };
    ensure!(
        duration.is_none_or(|d| !d.is_zero()) && !remote.is_empty(),
        "expected duration and socket name"
    );
    let profile = load_profile(profile)?;
    let runtime = CurrentThreadRuntime::new();
    let session = VortexSession::default().with_handle(runtime.handle());
    let mut observation = Observation::open(&session, Path::new(root), profile)?;
    run(&mut observation, remote, duration)?;
    let report = observation.finish()?;
    println!("{}", serde_json::to_string(&report)?);
    ensure!(
        report
            .iter()
            .all(|r| r.accepted > 0 && r.full == 0 && r.invalid == 0),
        "empty feed or lost offers, inspect stop.json"
    );
    Ok(())
}
