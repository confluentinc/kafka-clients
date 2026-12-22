// Copyright 2025 Confluent Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Process-global pool of gRPC backends used by the multilanguage
//! integration tests.
//!
//! Mirrors the existing [`cluster_pool`](super::cluster_pool) pattern:
//! the first test that needs the python or c backend starts it; subsequent
//! tests share it via a `OnceCell`. An `atexit` hook forcibly stops the
//! backends on process exit because Rust does not run destructors for
//! `LazyLock` statics.
//!
//! A backend is the binding's gRPC server run as a child process, bound to an
//! ephemeral port on `127.0.0.1` that it reports on startup, so parallel test
//! runs do not collide. It connects to the brokers on the addresses the `__rust`
//! arm uses, and tests the host platform's build of the binding.
//!
//! See `design/history/MILESTONE-6/DESIGN-multilanguage-tests.md` for
//! the full architecture.

use std::collections::{HashMap, VecDeque};
use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, LazyLock, Mutex, Once, mpsc};
use std::time::Duration;

use tokio::sync::OnceCell;
use tonic::transport::{Channel, Endpoint};

/// Retries for [`BackendHandle::channel`]'s connect: the shared backend is
/// already up, so a failure is almost always transient.
const CONNECT_ATTEMPTS: u32 = 5;
const CONNECT_RETRY_BACKOFF: Duration = Duration::from_millis(300);

/// How long a native backend may take to print its "listening" line. Covers the
/// Python interpreter importing grpcio and the extension module on a cold start.
const NATIVE_START_TIMEOUT: Duration = Duration::from_secs(60);

/// Lines of a backend's output kept for failure messages.
const NATIVE_OUTPUT_LINES: usize = 200;

/// The backends reached over gRPC. The Rust client needs none: tests
/// instantiate it directly.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum BackendKind {
    Python,
    /// The asyncio Python clients (`AsyncKafkaProducer`, `AsyncKafkaConsumer`, ...).
    PythonAsync,
    C,
    /// The .NET binding's synchronous clients.
    Dotnet,
    /// The .NET binding's asynchronous clients (`AsyncKafkaConsumer`, ...).
    DotnetAsync,
    /// The Node.js binding (`javascript/grpc-server/grpc_server.js`). Serves
    /// `ProducerService`, `ConsumerService` and `AdminService`, every RPC of each.
    Js,
}

impl BackendKind {
    fn label(self) -> &'static str {
        match self {
            BackendKind::Python => "python",
            BackendKind::PythonAsync => "python_async",
            BackendKind::C => "c",
            BackendKind::Dotnet => "dotnet",
            BackendKind::DotnetAsync => "dotnet_async",
            BackendKind::Js => "javascript",
        }
    }

    /// The command that runs this backend's server natively, and the make
    /// target that builds what it needs.
    ///
    /// Python runs the checked-in server script with the venv interpreter
    /// (`MULTILANG_PYTHON` overrides it); the generated gRPC stubs live under
    /// `target/grpc-native/python` and are put on `PYTHONPATH`. C runs the
    /// server binary built by CMake (`MULTILANG_C_GRPC_SERVER` overrides it).
    /// .NET runs the server assembly with the `dotnet` host resolved through
    /// `PATH` (`MULTILANG_DOTNET` overrides it); the assembly is the net10.0
    /// build under `target/grpc-native/dotnet`, with the native library beside
    /// it (`MULTILANG_DOTNET_GRPC_SERVER` overrides it). A server that is not a
    /// `.dll` is a Native AOT executable, which runs without the host. Both .NET
    /// kinds run the same server, and `CONSUMER_FLAVOR` is set explicitly to
    /// pick the sync or async servicers, so a value inherited from the test
    /// process cannot change the flavor.
    /// JavaScript runs the checked-in `javascript/grpc-server/grpc_server.js` with `node`
    /// (`MULTILANG_NODE` overrides it) against the addon built in
    /// `javascript/native/build/Release` and the library compiled into
    /// `javascript/dist` (both `make -C javascript build`); the gRPC packages
    /// (`@grpc/grpc-js`, `@grpc/proto-loader`) are the devDependencies `npm ci`
    /// installs in `javascript/node_modules`, which Node finds by walking up
    /// from the server's directory. The server loads the `.proto` files at runtime
    /// from `GRPC_PROTO_DIR`.
    fn native_command(self) -> (Command, &'static str) {
        let root = Path::new(env!("CARGO_MANIFEST_DIR"));
        match self {
            BackendKind::Python | BackendKind::PythonAsync => {
                let python = std::env::var_os("MULTILANG_PYTHON")
                    .map(PathBuf::from)
                    .unwrap_or_else(|| root.join("../venv/bin/python"));
                let script = match self {
                    BackendKind::Python => "grpc_server.py",
                    _ => "grpc_server_async.py",
                };
                let stubs = root.join("target/grpc-native/python");
                require_native_artifact(self, &python, "-C python grpc-native");
                require_native_artifact(self, &stubs.join("admin_service_pb2.py"), "-C python grpc-native");

                let mut python_path = vec![stubs];
                if let Some(existing) = std::env::var_os("PYTHONPATH") {
                    python_path.extend(std::env::split_paths(&existing));
                }
                let python_path = std::env::join_paths(python_path).expect("a Python path");
                let mut command = Command::new(python);
                command.arg(root.join("../python").join(script)).env("PYTHONPATH", python_path);
                (command, "-C python grpc-native")
            },
            BackendKind::C => {
                let server = std::env::var_os("MULTILANG_C_GRPC_SERVER")
                    .map(PathBuf::from)
                    .unwrap_or_else(|| root.join("target/grpc-native/c/kafka_grpc_server"));
                require_native_artifact(self, &server, "-C c grpc-native");
                (Command::new(server), "-C c grpc-native")
            },
            BackendKind::Dotnet | BackendKind::DotnetAsync => {
                let server = std::env::var_os("MULTILANG_DOTNET_GRPC_SERVER")
                    .map(PathBuf::from)
                    .unwrap_or_else(|| root.join("target/grpc-native/dotnet/Confluent.Kafka.GrpcServer.dll"));
                let is_assembly = server.extension().is_some_and(|extension| extension == "dll");
                let make_target = if is_assembly {
                    "-C dotnet grpc-native"
                } else {
                    "-C dotnet grpc-native-aot"
                };
                require_native_artifact(self, &server, make_target);
                let flavor = match self {
                    BackendKind::DotnetAsync => "async",
                    _ => "sync",
                };
                let mut command = if is_assembly {
                    let dotnet = std::env::var_os("MULTILANG_DOTNET")
                        .map(PathBuf::from)
                        .unwrap_or_else(|| PathBuf::from("dotnet"));
                    let mut command = Command::new(dotnet);
                    command.arg(server);
                    command
                } else {
                    Command::new(server)
                };
                command.env("CONSUMER_FLAVOR", flavor);
                (command, make_target)
            },
            BackendKind::Js => {
                const TARGET: &str = "build-grpc-native-javascript";
                let node = std::env::var_os("MULTILANG_NODE")
                    .map(PathBuf::from)
                    .unwrap_or_else(|| PathBuf::from("node"));
                let javascript = root.join("../javascript");
                require_native_artifact(self, &node, TARGET);
                require_native_artifact(
                    self,
                    &javascript.join("native/build/Release/confluent-kafka-javascript.node"),
                    TARGET,
                );
                require_native_artifact(self, &javascript.join("dist/producer/index.js"), TARGET);
                // What grpc_server.js loads: Node resolves `require` by walking
                // up from the server's directory (javascript/grpc-server) to
                // javascript/node_modules, before any NODE_PATH.
                for package in ["@grpc/grpc-js", "@grpc/proto-loader"] {
                    let path = javascript.join("node_modules").join(package);
                    assert!(
                        path.exists(),
                        "{} native gRPC backend: {} does not exist. Run `npm ci` in javascript/.",
                        self.label(),
                        path.display(),
                    );
                }

                let mut command = Command::new(node);
                command
                    .arg(javascript.join("grpc-server/grpc_server.js"))
                    .env("GRPC_PROTO_DIR", root.join("multilanguage-test-server/proto"));
                (command, TARGET)
            },
        }
    }
}

/// Panics with a build hint when a native backend's artifact is missing, rather
/// than letting the spawn fail with an unexplained "No such file or directory".
///
/// A bare command name with no path separator (e.g. `MULTILANG_PYTHON=python3`)
/// is not checked: [`Command`] resolves it through `PATH`, and a missing
/// command still fails at spawn with the build hint.
fn require_native_artifact(kind: BackendKind, path: &Path, make_target: &str) {
    let is_bare_command = path.components().count() == 1 && !path.is_absolute();
    assert!(
        is_bare_command || path.exists(),
        "{} native gRPC backend: {} does not exist. Build it with `make {make_target}`.",
        kind.label(),
        path.display(),
    );
}

/// Handle to a running gRPC backend. Dropping it stops the backend. Handles held
/// by the `LazyLock` pool are never dropped, so the atexit hook below stops those.
pub struct BackendHandle {
    process: NativeProcess,
    /// `http://127.0.0.1:<port>`.
    endpoint: String,
}

/// A backend server running as a child process of the test binary.
struct NativeProcess {
    child: Mutex<Child>,
    /// The last [`NATIVE_OUTPUT_LINES`] lines of the server's stdout and
    /// stderr, for failure messages.
    output: Arc<Mutex<VecDeque<String>>>,
}

impl NativeProcess {
    /// Kill the server and reap it. Idempotent: a second call finds it
    /// already exited.
    fn terminate(&self) {
        let mut child = self.child.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let _ = child.kill();
        let _ = child.wait();
    }

    /// Exit status (if it has exited) plus the captured output.
    fn describe(&self) -> String {
        let status = match self.child.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).try_wait() {
            Ok(Some(status)) => format!("exited: {status}"),
            Ok(None) => "still running".to_string(),
            Err(e) => format!("<could not query process: {e}>"),
        };
        let output = self.output.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let lines: Vec<&str> = output.iter().map(String::as_str).collect();
        format!("process {status}\n{}", lines.join("\n"))
    }
}

impl Drop for NativeProcess {
    fn drop(&mut self) {
        self.terminate();
    }
}

impl BackendHandle {
    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    /// Build a tonic [`Channel`] pointing at this backend. Channels are
    /// cheap to clone (they share the underlying connection pool), so
    /// callers should clone rather than rebuild.
    pub async fn channel(&self) -> Channel {
        self.connect(Some(Duration::from_secs(30))).await
    }

    /// Like [`Self::channel`], but with no per-request timeout, for calls that
    /// may legitimately outlast 30 s:
    /// - the long-lived server-streaming calls of the chaos harness's
    ///   `ChaosWorkloadService`: a workload's stream stays open for the whole
    ///   run, and may go quiet for longer than 30 s while the brokers are down
    ///   (a server sends the response headers only with its first event);
    /// - the producer's blocking RPCs (`MultilanguageProducer`) and the
    ///   consumer's calls that wait on the broker (`MultilanguageConsumer`),
    ///   which set a deadline of their own, derived from the client's config.
    pub async fn untimed_channel(&self) -> Channel {
        self.connect(None).await
    }

    async fn connect(&self, request_timeout: Option<Duration>) -> Channel {
        let mut endpoint = Endpoint::from_shared(self.endpoint.clone())
            .expect("backend endpoint is always a valid URI")
            .connect_timeout(Duration::from_secs(10));
        if let Some(timeout) = request_timeout {
            endpoint = endpoint.timeout(timeout);
        }

        // Retry transient transport errors; a genuinely dead backend just
        // exhausts the attempts and still panics with its logs.
        let mut last_err = None;
        for attempt in 1..=CONNECT_ATTEMPTS {
            match endpoint.connect().await {
                Ok(channel) => return channel,
                Err(e) => {
                    last_err = Some(e);
                    if attempt < CONNECT_ATTEMPTS {
                        tokio::time::sleep(CONNECT_RETRY_BACKOFF).await;
                    }
                },
            }
        }
        panic!(
            "failed to connect to {} backend after {CONNECT_ATTEMPTS} attempts: {}\n{}",
            self.endpoint,
            last_err.expect("loop records an error before exiting"),
            self.logs()
        );
    }

    /// The backend's recent output, for a failure message.
    fn logs(&self) -> String {
        format!(
            "--- backend output (last {NATIVE_OUTPUT_LINES} lines) ---\n{}",
            self.process.describe()
        )
    }
}

type BackendCell = Arc<OnceCell<Arc<BackendHandle>>>;

static BACKEND_POOL: LazyLock<Mutex<HashMap<BackendKind, BackendCell>>> = LazyLock::new(|| Mutex::new(HashMap::new()));

static CLEANUP_REGISTERED: Once = Once::new();

/// Get or start the requested backend, returning a shared handle.
///
/// The first caller starts it and the others share it, whichever cluster they
/// test: a backend creates its clients per call. It is stopped at process exit
/// by the atexit hook below.
pub async fn get_or_start(kind: BackendKind) -> Arc<BackendHandle> {
    register_cleanup_hook();

    let cell = {
        let mut pool = BACKEND_POOL.lock().expect("backend pool lock poisoned");
        Arc::clone(pool.entry(kind).or_default())
    };

    cell.get_or_init(|| async move {
        // Waiting for the "listening" line blocks, so keep it off the runtime's
        // worker threads.
        let handle = tokio::task::spawn_blocking(move || start_native(kind))
            .await
            .unwrap_or_else(|e| std::panic::resume_unwind(e.into_panic()));
        Arc::new(handle)
    })
    .await
    .clone()
}

/// Start `kind`'s server as a child process on `127.0.0.1`, and wait for its
/// "listening" line.
///
/// The server is started with `GRPC_PORT=0`, so the OS assigns a free port at
/// bind time and no other process can claim it first. The server reports the
/// port it bound as the last `:`-separated field of the "listening" line
/// (`... listening on 127.0.0.1:<port>`), which becomes the endpoint. Stdout
/// and stderr are drained for the lifetime of the process, so the server never
/// blocks on a full pipe.
fn start_native(kind: BackendKind) -> BackendHandle {
    let (mut command, make_target) = kind.native_command();
    let mut child = command
        .env("GRPC_HOST", "127.0.0.1")
        .env("GRPC_PORT", "0")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap_or_else(|e| {
            panic!(
                "failed to spawn {} native gRPC backend: {e}\nBuild it with `make {make_target}`.",
                kind.label()
            )
        });

    let output = Arc::new(Mutex::new(VecDeque::with_capacity(NATIVE_OUTPUT_LINES)));
    let (ready_tx, ready_rx) = mpsc::channel();
    let stdout = child.stdout.take().expect("stdout is piped");
    let stderr = child.stderr.take().expect("stderr is piped");
    drain_output(stdout, Arc::clone(&output), None);
    drain_output(stderr, Arc::clone(&output), Some(ready_tx));

    let process = NativeProcess { child: Mutex::new(child), output };
    let listening_line = match ready_rx.recv_timeout(NATIVE_START_TIMEOUT) {
        Ok(line) => line,
        // Disconnected: stderr reached EOF before "listening", meaning the
        // server exited. Timeout: the server is still starting or has hung.
        // Both are treated as fatal.
        Err(e) => {
            let reason = match e {
                mpsc::RecvTimeoutError::Timeout => format!("did not start within {NATIVE_START_TIMEOUT:?}"),
                mpsc::RecvTimeoutError::Disconnected => "exited before it was listening".to_string(),
            };
            // Allow the drain threads time to capture the final output lines.
            std::thread::sleep(Duration::from_millis(200));
            let details = process.describe();
            process.terminate();
            panic!("{} native gRPC backend {reason}\n{details}", kind.label());
        },
    };
    let Some(port) = parse_listening_port(&listening_line) else {
        let details = process.describe();
        process.terminate();
        panic!(
            "{} native gRPC backend: no bound port in its listening line `{listening_line}` \
             (expected `listening on <host>:<port>`)\n{details}",
            kind.label()
        );
    };

    BackendHandle { process, endpoint: format!("http://127.0.0.1:{port}") }
}

/// The port a native server reports in its "listening" line: the last
/// `:`-separated field, which must be a non-zero `u16`.
fn parse_listening_port(line: &str) -> Option<u16> {
    let port: u16 = line.rsplit(':').next()?.trim().parse().ok()?;
    (port != 0).then_some(port)
}

/// Copy `stream`'s lines into `output`, keeping the last [`NATIVE_OUTPUT_LINES`],
/// until the stream reaches EOF or fails to read. Lines that are not valid UTF-8
/// are kept lossily rather than ending the drain, which would leave the server to
/// block on a full pipe. With `ready`, sends it the first "listening on" line
/// that carries a bound port, so an unrelated line that merely mentions
/// "listening" cannot be taken as the readiness signal.
fn drain_output(
    stream: impl Read + Send + 'static,
    output: Arc<Mutex<VecDeque<String>>>,
    ready: Option<mpsc::Sender<String>>,
) {
    std::thread::spawn(move || {
        let mut ready = ready;
        let mut reader = BufReader::new(stream);
        let mut buf = Vec::new();
        loop {
            buf.clear();
            match reader.read_until(b'\n', &mut buf) {
                Ok(0) | Err(_) => break,
                Ok(_) => {},
            }
            let line = String::from_utf8_lossy(&buf).trim_end_matches(['\r', '\n']).to_string();
            if line.contains("listening on ")
                && parse_listening_port(&line).is_some()
                && let Some(ready) = ready.take()
            {
                let _ = ready.send(line.clone());
            }
            let mut output = output.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            if output.len() == NATIVE_OUTPUT_LINES {
                output.pop_front();
            }
            output.push_back(line);
        }
    });
}

/// Stop every backend of the pool when the process exits: `LazyLock` statics
/// never run their `Drop`.
fn register_cleanup_hook() {
    CLEANUP_REGISTERED.call_once(|| {
        unsafe extern "C" {
            safe fn atexit(callback: extern "C" fn()) -> std::os::raw::c_int;
        }

        extern "C" fn cleanup_backends() {
            let pool = BACKEND_POOL.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            for handle in pool.values().filter_map(|cell| cell.get()) {
                handle.process.terminate();
            }
        }

        atexit(cleanup_backends);
    });
}
