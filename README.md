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

Complete documentation can be found on our documentation site: [https://aiven-open.github.io/aiven-kafka-connect-protobuf-converter/](https://aiven-open.github.io/aiven-kafka-connect-protobuf-converter/)

## Compatibility

This converter is designed and tested for [Karapace Schema Registry](https://www.karapace.io/).
Using it with API-compatible registries may also work, but there is no guarantee of support.

It aligns in part with the behavior of other Protobuf converters, but it is not a drop-in replacement.
Therefore, migrations from/to this converter might require configuration changes and thorough testing.

## Building

With JDK 17 or newer installed, run `./mvnw -B clean package` to build the JAR
and execute the test suite.

## Scope and roadmap

This is an initial version supporting a minimal use case.

Supported in the initial version:

- Connect-generated `.proto` schemas via `ProtobufData`;
- `TopicNameStrategy` (default), `RecordNameStrategy`, and `TopicRecordNameStrategy`;
- top-level and nested message indexes;
- basic auth and schema lookup/registration;
- reading schemas with direct and transitive registry references, including
  Protobuf well-known imports;
- `google.protobuf.Timestamp` fields as the Connect `Timestamp` logical type, and wrapper
  messages (`StringValue`, `Int64Value`, ...) as primitives, both as records and as fields;
- Reader: `google.type.Date`, `google.type.TimeOfDay` and `confluent.type.Decimal` fields as the Connect
  `Date`, `Time` and `Decimal` logical types.

Not yet implemented:

- registration of referenced schemas when writing Connect data;
- Writer: `Date`, `Time` and `Decimal` logical types.

## For contributors

Please read our [contributing documentation](https://aiven-open.github.io/aiven-kafka-connect-protobuf-converter/contributing.html).
