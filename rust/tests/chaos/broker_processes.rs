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

//! The brokers of a chaos run: one `kafka.Kafka` process per node.
//!
//! The other tests share one Java process, the Kafka test server, but a chaos
//! run has to `SIGKILL` a broker, which takes a process of its own. The brokers
//! run from the jars installed with the test server, so there is one Kafka
//! version to build. They have no Java counterpart (DoD #7).
//!
//! Every node is a broker and a controller, numbered from 1. All its files are
//! in the cluster's directory, whose unique path is on the command line of each
//! process: `cargo xtask chaos-matrix` finds the brokers of a killed run by it.

use std::fs::File;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use confluent_kafka::common::Uuid;
use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, KeyPair, SanType};

use super::common::cluster_config::ClusterConfig;
use super::common::kafka_cluster::{SASL_PASSWORD, SASL_USERNAME};
use super::common::kafka_test_server::{install_dir, java};
use super::config::SecurityProtocol;

/// What a broker logs once it serves its clients.
const STARTED_LINE: &str = "Kafka Server started";

/// How long the first start of the brokers may take.
const START_TIMEOUT: Duration = Duration::from_secs(90);

/// How long a killed process may take to be gone.
const KILL_TIMEOUT: Duration = Duration::from_secs(10);

/// Ports come from below the usual ephemeral ranges, so that no outgoing
/// connection takes the port of a broker that is down.
const PORTS: std::ops::Range<u16> = 20_000..32_768;

/// The client listeners, in the order of [`BrokerProcess::ports`].
const LISTENERS: [SecurityProtocol; 4] = [
    SecurityProtocol::Plaintext,
    SecurityProtocol::Ssl,
    SecurityProtocol::SaslPlaintext,
    SecurityProtocol::SaslSsl,
];

/// One broker and the files it keeps across its restarts.
struct BrokerProcess {
    node_id: u16,
    ports: [u16; LISTENERS.len()],
    controller_port: u16,
    dir: PathBuf,
    /// The process of the last start, or `None` before the first.
    process: Mutex<Option<Child>>,
    /// How many times the broker was started; each start has its own log file.
    starts: AtomicU32,
}

/// A running cluster of [`BrokerProcess`]es.
pub struct BrokerProcesses {
    dir: PathBuf,
    ca_cert_pem: String,
    brokers: Vec<BrokerProcess>,
    /// Set by [`tear_down`](Self::tear_down): no broker may start again.
    torn_down: AtomicBool,
}

impl BrokerProcesses {
    /// Lays out the cluster's files. Nothing runs before [`start`](Self::start),
    /// so the caller can arrange its removal first.
    pub fn create(config: &ClusterConfig) -> Arc<Self> {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join(format!("chaos-cluster-{:08x}", rand::random::<u32>()));
        std::fs::create_dir_all(&dir).unwrap_or_else(|e| panic!("could not create {}: {e}", dir.display()));

        let certificates = Certificates::generate();
        // Held together until every port is chosen, so that none is chosen twice.
        let mut reserved = Vec::new();
        let brokers: Vec<_> = (1..=config.brokers)
            .map(|node_id| BrokerProcess {
                node_id,
                ports: std::array::from_fn(|_| reserve_port(&mut reserved)),
                controller_port: reserve_port(&mut reserved),
                dir: dir.join(format!("broker-{node_id}")),
                process: Mutex::new(None),
                starts: AtomicU32::new(0),
            })
            .collect();
        let voters: Vec<_> = brokers
            .iter()
            .map(|broker| format!("{}@localhost:{}", broker.node_id, broker.controller_port))
            .collect();
        for broker in &brokers {
            broker.write_properties(config, &voters.join(","), &certificates);
        }
        Arc::new(Self {
            dir,
            ca_cert_pem: certificates.ca_pem,
            brokers,
            torn_down: AtomicBool::new(false),
        })
    }

    /// Formats the brokers' storage, starts them and waits until they serve.
    ///
    /// # Panics
    ///
    /// When a broker does not start.
    pub async fn start(self: &Arc<Self>) {
        let cluster_id = Uuid::random_uuid().to_string();
        let this = self.clone();
        tokio::task::spawn_blocking(move || this.format(&cluster_id))
            .await
            .expect("format the brokers' storage");
        for broker in &self.brokers {
            self.start_broker(broker.node_id);
        }
        for broker in &self.brokers {
            assert!(
                self.wait_started(broker.node_id, START_TIMEOUT).await,
                "broker {} did not start within {START_TIMEOUT:?}; the end of its log:\n{}",
                broker.node_id,
                broker.log_tail()
            );
        }
    }

    /// Runs Kafka's storage tool for every broker at once.
    fn format(&self, cluster_id: &str) {
        let tools: Vec<_> = self
            .brokers
            .iter()
            .map(|broker| {
                let log = broker.dir.join("format.log");
                let output = File::create(&log).expect("create the format log");
                let tool = kafka_command("kafka.tools.StorageTool", &["-Xmx256m"])
                    .args(["format", "--cluster-id", cluster_id, "--config"])
                    .arg(broker.properties())
                    .stdout(output.try_clone().expect("share the format log"))
                    .stderr(output)
                    .spawn()
                    .unwrap_or_else(|e| panic!("could not run {}: {e}", java().display()));
                (tool, log)
            })
            .collect();
        for (mut tool, log) in tools {
            let status = tool.wait().expect("wait for the storage tool");
            assert!(
                status.success(),
                "the storage tool failed ({status}):\n{}",
                std::fs::read_to_string(&log).unwrap_or_default()
            );
        }
    }

    /// The addresses of all brokers for `protocol`, comma-separated.
    pub fn bootstrap_servers(&self, protocol: SecurityProtocol) -> String {
        let listener = LISTENERS.iter().position(|p| *p == protocol).expect("a client listener");
        let addresses: Vec<_> = self
            .brokers
            .iter()
            .map(|broker| format!("localhost:{}", broker.ports[listener]))
            .collect();
        addresses.join(",")
    }

    /// The CA certificate that signed the brokers' certificate, in PEM form.
    pub fn ca_cert_pem(&self) -> &str {
        &self.ca_cert_pem
    }

    /// The cluster's directory.
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    fn broker(&self, node_id: u16) -> &BrokerProcess {
        self.brokers
            .iter()
            .find(|broker| broker.node_id == node_id)
            .unwrap_or_else(|| panic!("node_id {node_id} out of range 1..={}", self.brokers.len()))
    }

    /// Starts a broker that is not running. Does nothing once the cluster is
    /// torn down: the scenario can still be running then.
    pub fn start_broker(&self, node_id: u16) {
        let broker = self.broker(node_id);
        let mut process = broker.process();
        // Read under the lock `tear_down` kills the process under.
        if self.torn_down.load(Ordering::SeqCst) {
            return;
        }
        if let Some(running) = process.as_mut() {
            let exited = running.try_wait().expect("the state of a broker process");
            assert!(exited.is_some(), "broker {node_id} is already running");
        }
        broker.starts.fetch_add(1, Ordering::SeqCst);
        *process = Some(broker.spawn());
    }

    fn is_running(&self, node_id: u16) -> bool {
        self.broker(node_id).exit_status().is_none()
    }

    /// Kills the broker with `SIGKILL` and waits until it is gone.
    pub async fn kill(&self, node_id: u16) {
        let broker = self.broker(node_id);
        broker.kill();
        let status = broker.wait_exit(KILL_TIMEOUT).await;
        assert!(status.is_some(), "broker {node_id} still runs {KILL_TIMEOUT:?} after SIGKILL");
    }

    /// Asks the broker to shut down (`SIGTERM`) and returns its exit status, or
    /// `None` if it did not exit within `grace` and was killed.
    pub async fn terminate(&self, node_id: u16, grace: Duration) -> Option<ExitStatus> {
        let broker = self.broker(node_id);
        broker.terminate();
        let status = broker.wait_exit(grace).await;
        if status.is_none() {
            self.kill(node_id).await;
        }
        status
    }

    /// Waits until the process of the broker's last start has logged that it
    /// serves. Returns `false` on timeout, or as soon as the process has exited.
    pub async fn wait_started(&self, node_id: u16, timeout: Duration) -> bool {
        let broker = self.broker(node_id);
        let deadline = Instant::now() + timeout;
        loop {
            // Before the log is read: a process that ended has written it all.
            let running = self.is_running(node_id);
            if broker.log_text().contains(STARTED_LINE) {
                return true;
            }
            if !running || Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Kills the brokers and deletes their files (best effort). Blocks for at
    /// most [`KILL_TIMEOUT`] per broker; works from any thread, more than once.
    pub fn tear_down(&self) {
        self.torn_down.store(true, Ordering::SeqCst);
        for broker in &self.brokers {
            broker.kill();
        }
        for broker in &self.brokers {
            let deadline = Instant::now() + KILL_TIMEOUT;
            while broker.exit_status().is_none() && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(20));
            }
        }
        if let Err(e) = std::fs::remove_dir_all(&self.dir)
            && e.kind() != std::io::ErrorKind::NotFound
        {
            eprintln!("chaos: WARN could not delete {}: {e}", self.dir.display());
        }
    }
}

impl BrokerProcess {
    fn process(&self) -> MutexGuard<'_, Option<Child>> {
        self.process.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn properties(&self) -> PathBuf {
        self.dir.join("server.properties")
    }

    /// The log of the last start.
    fn log(&self) -> PathBuf {
        self.dir.join(format!("server-{}.log", self.starts.load(Ordering::SeqCst)))
    }

    fn log_text(&self) -> String {
        std::fs::read(self.log())
            .map(|bytes| String::from_utf8_lossy(&bytes).into_owned())
            .unwrap_or_default()
    }

    fn log_tail(&self) -> String {
        let log = self.log_text();
        let lines: Vec<_> = log.lines().collect();
        lines[lines.len().saturating_sub(40)..].join("\n")
    }

    fn write_properties(&self, config: &ClusterConfig, voters: &str, certificates: &Certificates) {
        std::fs::create_dir_all(&self.dir).expect("create a broker's directory");
        let keystore = self.dir.join("keystore.pem");
        let truststore = self.dir.join("truststore.pem");
        std::fs::write(&keystore, &certificates.broker_pem).expect("write the broker's keystore");
        std::fs::write(&truststore, &certificates.ca_pem).expect("write the broker's truststore");

        let client_listeners: Vec<_> = LISTENERS
            .iter()
            .zip(self.ports)
            .map(|(protocol, port)| format!("{}://localhost:{port}", protocol.config_value()))
            .collect();
        let client_listeners = client_listeners.join(",");
        let jaas = format!(
            "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"{SASL_USERNAME}\" \
             password=\"{SASL_PASSWORD}\" user_{SASL_USERNAME}=\"{SASL_PASSWORD}\";"
        );
        let mut properties: Vec<(&str, String)> = vec![
            ("process.roles", "broker,controller".into()),
            ("node.id", self.node_id.to_string()),
            ("controller.quorum.voters", voters.into()),
            ("controller.listener.names", "CONTROLLER".into()),
            (
                "listeners",
                format!("{client_listeners},CONTROLLER://localhost:{}", self.controller_port),
            ),
            ("advertised.listeners", client_listeners),
            (
                "listener.security.protocol.map",
                "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,SSL:SSL,SASL_PLAINTEXT:SASL_PLAINTEXT,SASL_SSL:SASL_SSL"
                    .into(),
            ),
            ("inter.broker.listener.name", "PLAINTEXT".into()),
            ("log.dirs", self.dir.join("data").display().to_string()),
            ("log.retention.ms", "-1".into()),
            ("ssl.keystore.type", "PEM".into()),
            ("ssl.keystore.location", keystore.display().to_string()),
            ("ssl.truststore.type", "PEM".into()),
            ("ssl.truststore.location", truststore.display().to_string()),
            ("sasl.enabled.mechanisms", "PLAIN".into()),
            ("listener.name.sasl_plaintext.plain.sasl.jaas.config", jaas.clone()),
            ("listener.name.sasl_ssl.plain.sasl.jaas.config", jaas),
        ];
        // Last, as the last value of a repeated property is the one that counts.
        properties.extend(
            config
                .server_properties
                .iter()
                .map(|(key, value)| (key.as_str(), value.clone())),
        );
        let text: String = properties
            .iter()
            // A backslash starts an escape in a properties file.
            .map(|(key, value)| format!("{key}={}\n", value.replace('\\', "\\\\")))
            .collect();
        std::fs::write(self.properties(), text).expect("write a broker's server.properties");
    }

    fn spawn(&self) -> Child {
        let log = self.log();
        let output = File::create(&log).unwrap_or_else(|e| panic!("could not create {}: {e}", log.display()));
        let mut command = kafka_command(
            "kafka.Kafka",
            &["-Xms256m", "-Xmx512m", "-XX:+UseG1GC", "-Dtestserver.log.level=INFO"],
        );
        command
            .arg(self.properties())
            .stdout(output.try_clone().expect("share the broker's log"))
            .stderr(output);
        // A Ctrl-C at the terminal goes to every process of the harness's
        // group. The brokers must outlive it: the harness ends the run in order.
        #[cfg(unix)]
        std::os::unix::process::CommandExt::process_group(&mut command, 0);
        command
            .spawn()
            .unwrap_or_else(|e| panic!("could not start a broker with {}: {e}", java().display()))
    }

    /// The exit status of a process that ended, or `None` while it runs. A
    /// broker that was never started counts as ended.
    fn exit_status(&self) -> Option<ExitStatus> {
        match self.process().as_mut() {
            Some(process) => process.try_wait().expect("the state of a broker process"),
            None => Some(ExitStatus::default()),
        }
    }

    async fn wait_exit(&self, timeout: Duration) -> Option<ExitStatus> {
        let deadline = Instant::now() + timeout;
        loop {
            let status = self.exit_status();
            if status.is_some() || Instant::now() >= deadline {
                return status;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    fn kill(&self) {
        if let Some(process) = self.process().as_mut() {
            // Not an error when the process has ended already.
            process.kill().expect("kill a broker process");
        }
    }

    /// Sends `SIGTERM`, for which the standard library has no call.
    fn terminate(&self) {
        let mut process = self.process();
        let process = process.as_mut().expect("a broker that was started");
        // Not after it ended: its pid could belong to another process.
        if process.try_wait().expect("the state of a broker process").is_none() {
            let status = Command::new("kill")
                .args(["-TERM", &process.id().to_string()])
                .status()
                .expect("run kill");
            assert!(status.success(), "could not send SIGTERM to broker {}", self.node_id);
        }
    }
}

/// A Java command for `main_class` with the test server's class path.
fn kafka_command(main_class: &str, jvm_options: &[&str]) -> Command {
    let mut command = Command::new(java());
    command
        .args(jvm_options)
        .arg("-cp")
        .arg(install_dir().join("lib").join("*"))
        .arg(main_class)
        .stdin(Stdio::null());
    command
}

/// Picks a free port, and keeps it bound in `reserved`.
fn reserve_port(reserved: &mut Vec<TcpListener>) -> u16 {
    for _ in 0..1000 {
        let port = rand::random_range(PORTS);
        if let Ok(listener) = TcpListener::bind(("127.0.0.1", port)) {
            reserved.push(listener);
            return port;
        }
    }
    panic!("no free port in {PORTS:?}");
}

/// A CA and the certificate it signed for `localhost`, which all brokers share.
struct Certificates {
    ca_pem: String,
    /// The private key, then the certificate: Kafka's PEM keystore.
    broker_pem: String,
}

impl Certificates {
    fn generate() -> Self {
        let mut ca_params = CertificateParams::default();
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        ca_params.distinguished_name.push(DnType::CommonName, "Test CA");
        let ca_key = KeyPair::generate().expect("generate the CA key");
        let ca = ca_params.self_signed(&ca_key).expect("sign the CA certificate");

        let mut params = CertificateParams::default();
        params.is_ca = IsCa::ExplicitNoCa;
        params.distinguished_name.push(DnType::CommonName, "Test Broker");
        params.subject_alt_names = vec![
            SanType::DnsName("localhost".try_into().expect("a DNS name")),
            SanType::IpAddress(std::net::Ipv4Addr::LOCALHOST.into()),
        ];
        let key = KeyPair::generate().expect("generate the broker key");
        let certificate = params.signed_by(&key, &ca, &ca_key).expect("sign the broker certificate");
        Self {
            ca_pem: ca.pem(),
            broker_pem: format!("{}{}", key.serialize_pem(), certificate.pem()),
        }
    }
}
