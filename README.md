<!--
  Copyright 2026 Aiven Oy

  Licensed under the Apache License, Version 2.0 (the "License");
  you may not use this file except in compliance with the License.
  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
-->

# Aiven Kafka Connect Protobuf converter

[![Main push checks](https://github.com/Aiven-Open/aiven-kafka-connect-protobuf-converter/actions/workflows/Merge_check.yml/badge.svg)](https://github.com/Aiven-Open/aiven-kafka-connect-protobuf-converter/actions/workflows/Merge_check.yml)

A Kafka Connect `Converter` for Protobuf that uses [Karapace Schema Registry](https://www.karapace.io/)
to register and resolve schemas. It writes Protobuf records in the schema-registry wire format.
API-compatible registries may also work, but Karapace is the tested and supported reference for this project.

## Compatibility

- Karapace Schema Registry: reference registry, covered by the test suite and Aiven support.

This converter is designed for Karapace and aligns in part with the behavior of other Protobuf converters, but it is not a drop-in replacement and full compatibility is not guaranteed.

Complete documentation can be found on our documentation site: [https://aiven-open.github.io/aiven-kafka-connect-protobuf-converter/](https://aiven-open.github.io/aiven-kafka-connect-protobuf-converter/)

Status: initial version supporting a minimal use case (see Scope and roadmap
below). With JDK 17 or newer installed, run `./mvnw -B clean package` to build
the JAR and execute the mock-registry test suite. The Maven Wrapper downloads
Maven on first use; a separate Maven installation is not required.

## Scope and roadmap

Supported in the initial version:

- Connect-generated `.proto` schemas via `ProtobufData`;
- `TopicNameStrategy` (default), `RecordNameStrategy`, and `TopicRecordNameStrategy`;
- top-level and nested message indexes;
- basic auth and schema lookup/registration;
- reading schemas with direct and transitive registry references, including
  Protobuf well-known imports.

Not yet implemented:

- registration of referenced schemas when writing Connect data;
- all Confluent-specific logical-type conventions for generated classes;

The code is structured so these can be added without replacing the registry
facade or the wire-format layer.

Opt-in tests against Karapace 4.1.0 are available via
`mvn -Pkarapace-integration verify`. See the contributing documentation for
Podman setup.

## For contributors

Please read our [contributing documentation](https://aiven-open.github.io/aiven-kafka-connect-protobuf-converter/contributing.html).
