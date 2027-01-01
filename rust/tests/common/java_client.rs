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

//! Logs in to a test cluster with Apache Kafka's Java client: the reference for
//! what a broker accepts, whatever this client supports itself.

use std::collections::HashMap;
use std::time::Duration;

use super::kafka_test_server::KafkaTestServer;

/// What the tool prints before the cluster's id.
const CLUSTER_ID_PREFIX: &str = "Cluster ID: ";

/// Logs in with Java's client and the client settings `config`, and returns the
/// id of the cluster it reached, or everything it printed when it could not.
///
/// # Panics
///
/// When `config` has no `bootstrap.servers`, or the test server cannot run the
/// tool.
pub async fn java_cluster_id(config: &HashMap<String, String>) -> Result<String, String> {
    let file = "client.properties";
    let properties: String = config
        .iter()
        .map(|(key, value)| format!("{key}={}\n", escape_property(value)))
        .collect();
    let output = KafkaTestServer::get()
        .run_tool(
            "org.apache.kafka.tools.ClusterTool",
            &[
                "cluster-id",
                "--bootstrap-server",
                &config["bootstrap.servers"],
                "--command-config",
                file,
            ],
            Vec::new(),
            HashMap::from([(file.to_string(), properties.into_bytes())]),
            // Java's client gives up after 60 s, and then says why.
            Duration::from_secs(90),
        )
        .await;
    let id = output.stdout.lines().find_map(|line| line.strip_prefix(CLUSTER_ID_PREFIX));
    match id {
        Some(id) if output.exit_code == 0 => Ok(id.to_string()),
        _ => Err(format!("{}{}", output.stdout, output.stderr)),
    }
}

/// `value` as Java's `Properties.load(InputStream)` reads it back: that reads
/// ISO-8859-1, takes `\` as an escape and drops leading spaces.
fn escape_property(value: &str) -> String {
    value
        .encode_utf16()
        .map(|unit| match u8::try_from(unit) {
            Ok(b'\\') => r"\\".to_string(),
            Ok(ascii @ b'!'..=b'~') => char::from(ascii).to_string(),
            _ => format!("\\u{unit:04X}"),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_escape_property() {
        assert_eq!(escape_property(r#"a="b",c:#!;"#), r#"a="b",c:#!;"#);
        assert_eq!(escape_property(r"a\nb"), r"a\\nb");
        assert_eq!(escape_property(" a\r\n\tb"), r"\u0020a\u000D\u000A\u0009b");
        assert_eq!(escape_property("é€😀"), r"\u00E9\u20AC\uD83D\uDE00");
    }
}
