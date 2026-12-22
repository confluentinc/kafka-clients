// Copyright 2026 Confluent Inc.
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

//! The Kafka test server (`tools/kafka-test-server`): one Java process that runs
//! every cluster of a test process, reached over gRPC.
//!
//! [`KafkaTestServer::get`] starts it on first use and keeps it for the life of
//! the test process. The server exits, closing its clusters, when its standard
//! input closes, so it goes away with the test process however that ends.
//! `KAFKA_TEST_SERVER_ADDRESS` (`host:port`) makes the tests use a server that
//! already runs instead. Such a server keeps the clusters still in the pool when
//! the test process ends, and the mocks of a test process that was killed, so
//! restart it from time to time.
//!
//! The calls run on a runtime of their own. Each `#[tokio::test]` has a runtime
//! that ends with it, and a channel shared by all of them would end with the
//! first one; and a `Drop` that destroys a cluster may have no runtime at all.

use std::collections::HashMap;
use std::fs::File;
use std::future::Future;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::OnceLock;
use std::time::Duration;

use multilanguage_test_server::kafka_test_server as proto;
use proto::kafka_tool_service_client::KafkaToolServiceClient;
use tokio::runtime::Runtime;
use tonic::transport::{Channel, Endpoint};
use tonic::{Response, Status};

/// Address of a running server to use instead of starting one.
const ADDRESS_ENV: &str = "KAFKA_TEST_SERVER_ADDRESS";

/// What the server prints, followed by its address, once it accepts calls.
const LISTENING_PREFIX: &str = "Kafka test server listening on ";

/// The largest reply accepted: a tool's whole output comes back in one message.
const MAX_MESSAGE_BYTES: usize = 512 * 1024 * 1024;

static SERVER: OnceLock<KafkaTestServer> = OnceLock::new();

/// The connection to the test server, and the server process when this test
/// process started it.
pub struct KafkaTestServer {
    channel: Channel,
    runtime: Runtime,
    /// Never waited for: dropping its standard input, which happens when the
    /// test process ends, stops the server.
    _process: Option<Child>,
}

/// What a tool run by the server returned.
#[derive(Debug)]
pub struct ToolOutput {
    pub exit_code: i32,
    pub stdout: String,
    pub stderr: String,
}

impl KafkaTestServer {
    /// Returns the server of this test process, starting it on the first call.
    ///
    /// # Panics
    ///
    /// When the server is not built, or does not start.
    pub fn get() -> &'static Self {
        SERVER.get_or_init(|| {
            let (address, process) = match std::env::var(ADDRESS_ENV) {
                Ok(address) if !address.is_empty() => (address, None),
                _ => {
                    let (address, process) = start_server();
                    (address, Some(process))
                },
            };
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .thread_name("kafka-test-server-client")
                .enable_all()
                .build()
                .expect("the runtime of the test server's client");
            let channel = {
                let _guard = runtime.enter();
                Endpoint::from_shared(format!("http://{address}"))
                    .unwrap_or_else(|e| panic!("invalid test server address '{address}': {e}"))
                    .connect_lazy()
            };
            Self { channel, runtime, _process: process }
        })
    }

    /// Runs `call` with the server's channel and returns its reply, or the
    /// server's error message.
    pub async fn call<T, F>(&self, call: impl FnOnce(Channel) -> F) -> Result<T, String>
    where
        T: Send + 'static,
        F: Future<Output = Result<Response<T>, Status>> + Send + 'static,
    {
        let reply = self.runtime.spawn(call(self.channel.clone())).await;
        unwrap_reply(reply.map_err(|e| e.to_string())?)
    }

    /// As [`call`](Self::call), blocking the thread: for a `Drop`, which cannot
    /// await and may run with or without a runtime.
    pub fn call_blocking<T, F>(&self, call: impl FnOnce(Channel) -> F) -> Result<T, String>
    where
        T: Send + 'static,
        F: Future<Output = Result<Response<T>, Status>> + Send + 'static,
    {
        let (sender, receiver) = std::sync::mpsc::sync_channel(1);
        let reply = call(self.channel.clone());
        self.runtime.spawn(async move {
            // The receiver is this function, which waits for the reply.
            let _ = sender.send(reply.await);
        });
        unwrap_reply(receiver.recv().map_err(|e| e.to_string())?)
    }

    /// Runs the Kafka tool `main_class` in a JVM of its own, with
    /// the server's class path, and waits for it. `files` are written to the
    /// tool's working directory before it starts.
    ///
    /// # Panics
    ///
    /// When the server cannot run the tool. A tool that fails is not an error:
    /// its exit code says so.
    pub async fn run_tool(
        &self,
        main_class: &str,
        args: &[&str],
        stdin: Vec<u8>,
        files: HashMap<String, Vec<u8>>,
        timeout: Duration,
    ) -> ToolOutput {
        let request = proto::RunToolRequest {
            main_class: main_class.to_string(),
            args: args.iter().map(ToString::to_string).collect(),
            stdin,
            files,
            timeout_ms: i64::try_from(timeout.as_millis()).expect("a tool timeout in i64 ms"),
        };
        let result = self
            .call(|channel| async move {
                KafkaToolServiceClient::new(channel)
                    .max_decoding_message_size(MAX_MESSAGE_BYTES)
                    .run_tool(request)
                    .await
            })
            .await
            .unwrap_or_else(|e| panic!("the test server could not run {main_class}: {e}"));
        ToolOutput {
            exit_code: result.exit_code,
            stdout: String::from_utf8_lossy(&result.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&result.stderr).into_owned(),
        }
    }
}

fn unwrap_reply<T>(reply: Result<Response<T>, Status>) -> Result<T, String> {
    reply.map(Response::into_inner).map_err(|status| status.message().to_string())
}

/// Where Gradle's `installDist` puts the server.
pub fn install_dir() -> PathBuf {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../tools/kafka-test-server/build/install/kafka-test-server");
    assert!(
        dir.join("lib").is_dir(),
        "the Kafka test server is not built: run `make test-server` in the repository root ({} is missing)",
        dir.display()
    );
    dir
}

/// Where the clusters keep their data. Under `target`, on a disk: the system's
/// temporary directory can be a small one in memory.
pub fn data_dir() -> PathBuf {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("target/kafka-test-server");
    std::fs::create_dir_all(&dir).unwrap_or_else(|e| panic!("could not create {}: {e}", dir.display()));
    dir
}

/// The `(major, minor)` Apache Kafka release of the clusters, from the client
/// library installed with the server. A component that does not parse counts as 0.
pub fn kafka_release() -> (u32, u32) {
    static RELEASE: OnceLock<(u32, u32)> = OnceLock::new();
    *RELEASE.get_or_init(|| {
        let lib = install_dir().join("lib");
        let version = std::fs::read_dir(&lib)
            .unwrap_or_else(|e| panic!("could not list {}: {e}", lib.display()))
            .filter_map(|entry| entry.ok()?.file_name().into_string().ok())
            .find_map(|name| {
                let version = name.strip_prefix("kafka-clients-")?.strip_suffix(".jar")?.to_string();
                // Not the jar of a classifier, such as `-test-fixtures`.
                (!version.contains("-test")).then_some(version)
            })
            .unwrap_or_else(|| panic!("no kafka-clients jar in {}", lib.display()));
        let mut parts = version.split(['.', '-']).map(|part| part.parse::<u32>().unwrap_or(0));
        (parts.next().unwrap_or(0), parts.next().unwrap_or(0))
    })
}

/// The Java launcher: `$JAVA_HOME`'s, else the one on the `PATH`.
pub fn java() -> PathBuf {
    match std::env::var_os("JAVA_HOME") {
        Some(home) if !home.is_empty() => Path::new(&home).join("bin").join("java"),
        _ => PathBuf::from("java"),
    }
}

/// Starts the server and returns its address once it accepts calls.
fn start_server() -> (String, Child) {
    let install = install_dir();
    let data = data_dir();
    let test_binary = std::env::current_exe().expect("the path of the test binary");
    let log = data
        .join(test_binary.file_name().expect("a test binary name"))
        .with_extension("log");
    let log_file = File::create(&log).unwrap_or_else(|e| panic!("could not create {}: {e}", log.display()));

    let mut process = Command::new(java())
        .arg(format!("@{}", install.join("server.args").display()))
        .arg("-cp")
        .arg(install.join("lib").join("*"))
        .arg("io.confluent.kafka.testserver.TestServer")
        .arg("--data-dir")
        .arg(&data)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(log_file)
        .spawn()
        .unwrap_or_else(|e| panic!("could not start the Kafka test server with {}: {e}", java().display()));

    let mut stdout = BufReader::new(process.stdout.take().expect("the server's standard output"));
    let mut line = String::new();
    let address = loop {
        line.clear();
        if stdout.read_line(&mut line).expect("read the server's standard output") == 0 {
            let status = process.wait().expect("wait for the Kafka test server");
            panic!("the Kafka test server did not start ({status}), see {}", log.display());
        }
        if let Some(address) = line.trim_end().strip_prefix(LISTENING_PREFIX) {
            break address.to_string();
        }
    };
    // Nothing else is expected there, but a full pipe would block the server.
    std::thread::spawn(move || std::io::copy(&mut stdout, &mut std::io::sink()));
    (address, process)
}
