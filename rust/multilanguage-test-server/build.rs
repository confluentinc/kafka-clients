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

// Generates Rust client + server stubs from proto/producer_service.proto.
// Uses a vendored protoc binary so the build is self-contained — no
// system protoc requirement on contributor or CI machines.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let protoc = protoc_bin_vendored::protoc_bin_path()?;
    // Tonic-build forwards PROTOC to prost-build.
    // SAFETY: build.rs is single-threaded.
    unsafe {
        std::env::set_var("PROTOC", protoc);
    }

    tonic_build::configure().build_client(true).build_server(true).compile_protos(
        &[
            "proto/producer_service.proto",
            "proto/consumer_service.proto",
            "proto/admin_service.proto",
            "proto/chaos_service.proto",
        ],
        &["proto"],
    )?;

    println!("cargo:rerun-if-changed=proto/producer_service.proto");
    println!("cargo:rerun-if-changed=proto/consumer_service.proto");
    println!("cargo:rerun-if-changed=proto/admin_service.proto");
    println!("cargo:rerun-if-changed=proto/chaos_service.proto");

    // Client stubs for the MockInjector agent's gRPC service, which the
    // integration-test broker image runs inside every Kafka node
    // (`tools/mockinjector`). The proto lives with the agent; only the client
    // side is needed here.
    const MOCK_INJECTOR_PROTO_DIR: &str = "../../tools/mockinjector/src/main/proto";
    let mock_injector_proto = format!("{MOCK_INJECTOR_PROTO_DIR}/mock_injector.proto");
    tonic_build::configure()
        .build_client(true)
        .build_server(false)
        .compile_protos(&[mock_injector_proto.as_str()], &[MOCK_INJECTOR_PROTO_DIR])?;
    println!("cargo:rerun-if-changed={mock_injector_proto}");
    Ok(())
}
