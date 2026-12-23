/*
 * Copyright 2026 Aiven Oy
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.aiven.kafka.connect.protobuf;

import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Message;
import io.apicurio.registry.serde.kafka.KafkaDeserializer;
import io.apicurio.registry.serde.kafka.KafkaSerializer;
import io.apicurio.registry.utils.converter.protobuf.ProtobufData;
import io.apicurio.registry.utils.protobuf.schema.ProtobufSchema;
import java.io.Closeable;
import java.io.IOException;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.storage.Converter;

/**
 * Kafka Connect converter for Protobuf using the Karapace Schema Registry API.
 *
 * <p>The value written to Kafka follows the Protobuf wire format used by Karapace: {@code 0x00 |
 * 4-byte schema id | message indexes | protobuf payload}.
 */
public class ProtobufConverter implements Converter, Closeable {

  private final ProtobufData protobufData = new ProtobufData();
  private final Map<Schema, CanonicalSchema> canonicalSchemas = new ConcurrentHashMap<>();
  private final Map<Descriptor, Schema> readSchemas = new ConcurrentHashMap<>();

  private KafkaSerializer<ProtobufSchema, Message> serializer;
  private KafkaDeserializer<ProtobufSchema, Message> deserializer;
  private KarapaceSchemaResolver schemaResolver;

  /**
   * Creates a converter instance; Kafka Connect instantiates converters through this constructor.
   * Call {@link #configure(Map, boolean)} before converting data.
   */
  public ProtobufConverter() {}

  @Override
  public void configure(Map<String, ?> configs, boolean isKey) {
    close();

    final ConverterConfig config = ConverterConfig.of(configs, isKey);
    final KarapaceRegistryClient client = new KarapaceRegistryClient(config);
    schemaResolver =
        new KarapaceSchemaResolver(
            client, config.autoRegisterSchemas(), config.subjectNameStrategy());
    serializer = KarapaceProtobufSerde.serializer(schemaResolver);
    deserializer = KarapaceProtobufSerde.deserializer(schemaResolver);

    // KafkaSerializer/BaseSerde may add keys to this map, so give each side its own copy.
    serializer.configure(new java.util.HashMap<>(config.serdeConfigs()), isKey);
    deserializer.configure(new java.util.HashMap<>(config.serdeConfigs()), isKey);
  }

  @Override
  public byte[] fromConnectData(String topic, Schema schema, Object value) {
    if (value == null) {
      return null;
    }
    if (serializer == null) {
      throw new ConnectException("Converter has not been configured");
    }
    if (schema == null) {
      throw new DataException("The Protobuf converter requires a schema");
    }
    final Message message;
    if (schema.type() == Schema.Type.STRUCT) {
      final CanonicalSchema canonical = canonicalSchema(schema);
      message =
          protobufData.fromConnectData(
              canonical.schema(),
              canonical.hasTimestamp()
                  ? LogicalTypes.wireValue(schema, canonical.schema(), value)
                  : value);
    } else {
      message = LogicalTypes.wrap(schema, value);
    }
    return message == null ? null : serializer.serialize(topic, message);
  }

  @Override
  public byte[] fromConnectData(String topic, Headers headers, Schema schema, Object value) {
    // The Protobuf wire format used by Karapace does not use Kafka headers. Deliberately ignore
    // them so that
    // Apicurio's header handler does not add Apicurio-specific message-type metadata.
    return fromConnectData(topic, schema, value);
  }

  @Override
  public SchemaAndValue toConnectData(String topic, byte[] value) {
    if (value == null || value.length == 0) {
      return SchemaAndValue.NULL;
    }
    if (deserializer == null) {
      throw new ConnectException("Converter has not been configured");
    }
    final Message message = deserializer.deserialize(topic, value);
    return message == null
        ? SchemaAndValue.NULL
        : LogicalTypes.toConnect(message, protobufData.toConnectData(message), readSchemas);
  }

  @Override
  public SchemaAndValue toConnectData(String topic, Headers headers, byte[] value) {
    return toConnectData(topic, value);
  }

  /** Returns the public configuration definition for this converter. */
  public org.apache.kafka.common.config.ConfigDef config() {
    return ConverterConfig.configDef();
  }

  /**
   * Rewrites the Connect schema name into the internal form used to preserve standard Protobuf
   * naming.
   *
   * <p>The internal marker is removed again before the schema is registered with Karapace; see
   * {@link StandardSchemaNaming}. Rewritten schemas are cached by the original schema so the same
   * canonical schema object is reused for every record; otherwise Apicurio's own schema cache would
   * grow per record.
   */
  private CanonicalSchema canonicalSchema(Schema schema) {
    return canonicalSchemas.computeIfAbsent(
        schema,
        key -> {
          LogicalTypes.checkSupported(key);
          return new CanonicalSchema(
              StandardSchemaNaming.canonicalSchema(LogicalTypes.wireSchema(key)),
              LogicalTypes.hasTimestamp(key));
        });
  }

  /** A rewritten schema, and whether values must be converted to match it. */
  private record CanonicalSchema(Schema schema, boolean hasTimestamp) {}

  @Override
  public void close() {
    try {
      if (serializer != null) {
        serializer.close();
      }
      if (deserializer != null) {
        deserializer.close();
      }
      // Serde close normally closes the shared resolver. Close it explicitly as well so a
      // partially configured converter cannot leak the registry client.
      if (schemaResolver != null) {
        schemaResolver.close();
      }
    } catch (IOException e) {
      throw new ConnectException("Failed to close the schema registry client", e);
    } finally {
      serializer = null;
      deserializer = null;
      schemaResolver = null;
      canonicalSchemas.clear();
      readSchemas.clear();
    }
  }
}
