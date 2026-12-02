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

A Kafka Connect `Converter` for Protobuf that talks to [Karapace](https://www.karapace.io/) through the
Karapace Schema Registry REST API and writes the Protobuf wire format used by Karapace.
Karapace is the only supported registry.

Status: initial version supporting a minimal use case (see Scope and roadmap
below). The project targets Java 17; run `mvn clean package` (or `mvn clean
test`) to build the JAR and execute the mock-registry test suite.

## Kafka Connect plugin bundle

`mvn clean package` also creates a deployable plugin archive:

```
target/aiven-kafka-connect-protobuf-converter-0.1.0-SNAPSHOT.zip
```

## Wire format

Every non-null record is written as:

```
0x00 | 4-byte schema id (big endian) | message indexes | Protobuf payload
```

Message indexes are zig-zag varints: first the number of indexes, then one
varint per index. The first index selects a top-level message in the schema;
further indexes walk nested messages. An empty index array means "first
top-level message". The converter writes an explicit `0` index for that case
and reads both forms.

The converter deliberately does not write any Apicurio-specific Kafka headers
or type references; those would not be understood by Karapace clients.

## Configuration

The converter class is:

```
io.aiven.kafka.connect.protobuf.ProtobufConverter
```

| Key | Required | Default | Description |
| --- | --- | --- | --- |
| `schema.registry.url` | yes | – | Comma-separated Karapace Schema Registry URLs |
| `basic.auth.credentials.source` | no | – | Credential source; use `USER_INFO` for basic auth |
| `basic.auth.user.info` | no | – | `username:password` for `USER_INFO` |
| `auto.register.schemas` | no | `true` | Register on write; when `false`, look up the schema instead |

Keys can be supplied unprefixed or with the normal Connect converter prefix.
The prefixed form wins when both are present. Example:

```json
{
  "value.converter": "io.aiven.kafka.connect.protobuf.ProtobufConverter",
  "value.converter.schema.registry.url": "http://karapace:8081",
  "value.converter.basic.auth.credentials.source": "USER_INFO",
  "value.converter.basic.auth.user.info": "user:password"
}
```

Subjects follow `TopicNameStrategy`: `<topic>-key` and `<topic>-value`.
Unqualified Connect schema names are given a `.Value` or `.Key` suffix before
Protobuf generation, so a value schema named `students` produces package
`students` and message `Value`. Names that already contain a dot, such as
`com.example.User`, are left unchanged. Client properties such as timeouts,
proxy, and auth settings are forwarded to the REST client.

## Design

The implementation uses Apicurio's Apache-2.0 Protobuf serde and mapping code,
but never calls an Apicurio registry:

- `ProtobufConverter` – Kafka Connect `Converter` entry point.
- `ConverterConfig` – normalises plain and `key.converter.` / `value.converter.`
  settings and forces the wire-format options required by Karapace.
- `KarapaceRegistryClient` – thin adapter over Confluent's Apache-2.0
  `RestService` (`POST /subjects/.../versions`, `POST /subjects/...`,
  `GET /schemas/ids/{id}`).
- `KarapaceSchemaResolver` – Apicurio `SchemaResolver` that registers/looks up
  schemas by subject and resolves schemas by global id, with caches.
- `KarapaceProtobufSerde` – subclasses Apicurio's Protobuf serializer and
  deserializer to replace Apicurio's type-reference preamble with the message
  indexes used by Karapace.
- `MessageIndexes` – reads/writes the varint index array and selects a
  descriptor from it.
- `ProtobufData` (Apicurio) – maps Connect `Struct`/`Schema` values to and from
  `DynamicMessage`.

Apicurio's HTTP adapters (Vert.x/Netty) and unused Avro/JSON converter jars are
excluded from the dependency tree. Only the Apache-2.0 Confluent
`kafka-schema-registry-client` is used; no Confluent Community License
converter, serializer, or Protobuf provider is on the classpath.

## Tests

`src/test/java/.../ProtobufConverterTest.java` uses an in-JVM
`MockWebServer` that implements the small subset of the Karapace Schema Registry
REST API used here. It verifies:

- magic byte, schema id and message indexes;
- hand-written wire-format payloads with an omitted index array;
- Connect `Struct` round-trip including optional fields;
- `-key` / `-value` subject naming;
- prefixed basic-auth credentials reaching the HTTP request;
- `auto.register.schemas=false` using schema lookup;
- tombstones, empty payloads and bad magic bytes;
- missing URL validation.

The suite runs entirely in-JVM; no external registry is required.

## Scope and roadmap

Supported in the initial version:

- Connect-generated `.proto` schemas via `ProtobufData`;
- `TopicNameStrategy`;
- top-level and nested message indexes;
- basic auth and schema lookup/registration.

Not yet implemented:

- `RecordNameStrategy` and `TopicRecordNameStrategy`;
- schema references/imports end-to-end;
- all Confluent-specific logical-type conventions for generated classes;
- opt-in Karapace integration tests.

The code is structured so these can be added without replacing the registry
facade or the wire-format layer.

## Rules for contributors

- **Clean room.** Do not read, copy or port Confluent's converter or
  serializer source (Confluent Community License). Work from public docs of
  the wire format and the Schema Registry REST API only.
- Code informed by Apicurio Registry (Apache 2.0) keeps its licence header
  and is listed in `NOTICE`.
