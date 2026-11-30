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

import com.google.protobuf.Message;
import io.apicurio.registry.serde.kafka.KafkaDeserializer;
import io.apicurio.registry.serde.kafka.KafkaSerializer;
import io.apicurio.registry.utils.converter.protobuf.ProtobufData;
import io.apicurio.registry.utils.protobuf.schema.ProtobufSchema;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.storage.Converter;

import java.io.Closeable;
import java.io.IOException;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Kafka Connect converter for Protobuf using the Karapace Schema Registry API.
 *
 * <p>The value written to Kafka follows the Protobuf wire format used by Karapace:
 * {@code 0x00 | 4-byte schema id | message indexes | protobuf payload}.
 */
public class ProtobufConverter implements Converter, Closeable {

    /**
     * Namespace used when the Connect schema has no name at all.
     */
    private static final String DEFAULT_NAMESPACE = "Connect";

    private final ProtobufData protobufData = new ProtobufData();
    private final Map<Schema, Schema> canonicalSchemas = new ConcurrentHashMap<>();

    private KafkaSerializer<ProtobufSchema, Message> serializer;
    private KafkaDeserializer<ProtobufSchema, Message> deserializer;
    private KarapaceSchemaResolver schemaResolver;
    private boolean isKey;

    @Override
    public void configure(Map<String, ?> configs, boolean isKey) {
        close();

        this.isKey = isKey;

        final ConverterConfig config = ConverterConfig.of(configs, isKey);
        final KarapaceRegistryClient client = new KarapaceRegistryClient(config);
        schemaResolver = new KarapaceSchemaResolver(client, config.autoRegisterSchemas());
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
        final Schema canonicalSchema = canonicalSchema(schema);
        final Message message = protobufData.fromConnectData(canonicalSchema, value);
        return message == null ? null : serializer.serialize(topic, message);
    }

    @Override
    public byte[] fromConnectData(String topic, Headers headers, Schema schema, Object value) {
        // The Protobuf wire format used by Karapace does not use Kafka headers. Deliberately ignore them so that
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
        return message == null ? SchemaAndValue.NULL : protobufData.toConnectData(message);
    }

    @Override
    public SchemaAndValue toConnectData(String topic, Headers headers, byte[] value) {
        return toConnectData(topic, value);
    }

    /**
     * Gives an unqualified Connect schema name a Protobuf namespace derived from the record side.
     *
     * <p>Apicurio maps an unqualified Connect schema name to its internal default package and
     * message. That name is neither stable nor specific to this converter, so the schema is
     * rewritten as {@code <name>.Value} or {@code <name>.Key}. Names that already contain a dot
     * are left unchanged because they already carry an upstream namespace. A blank name uses
     * {@code Connect} as the namespace.
     *
     * <p>Rewritten schemas are cached by the original schema so the same canonical schema object
     * is reused for every record; otherwise Apicurio's own schema cache would grow per record.
     */
    private Schema canonicalSchema(Schema schema) {
        if (schema == null || schema.type() != Schema.Type.STRUCT) {
            return schema;
        }
        final String name = schema.name();
        if (name != null && name.indexOf('.') >= 0) {
            return schema;
        }

        final boolean key = isKey;
        return canonicalSchemas.computeIfAbsent(schema, original -> {
            final String namespace = name == null || name.isBlank() ? DEFAULT_NAMESPACE : name;
            final SchemaBuilder builder = SchemaBuilder.struct()
                    .name(namespace + (key ? ".Key" : ".Value"));
            if (original.isOptional()) {
                builder.optional();
            }
            if (original.version() != null) {
                builder.version(original.version());
            }
            if (original.doc() != null) {
                builder.doc(original.doc());
            }
            if (original.parameters() != null) {
                builder.parameters(original.parameters());
            }
            for (Field field : original.fields()) {
                builder.field(field.name(), field.schema());
            }
            return builder.build();
        });
    }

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
        }
    }
}
