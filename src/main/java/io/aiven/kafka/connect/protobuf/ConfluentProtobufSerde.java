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
 *
 * Design informed by Apicurio Registry 3.3.6 (Apache-2.0); see NOTICE.
 */
package io.aiven.kafka.connect.protobuf;

import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Message;
import io.apicurio.registry.resolver.ParsedSchema;
import io.apicurio.registry.resolver.SchemaResolver;
import io.apicurio.registry.serde.kafka.KafkaDeserializer;
import io.apicurio.registry.serde.kafka.KafkaSerializer;
import io.apicurio.registry.serde.protobuf.ProtobufDeserializer;
import io.apicurio.registry.serde.protobuf.ProtobufSerializer;
import io.apicurio.registry.serde.utils.ByteBufferInputStream;
import io.apicurio.registry.utils.protobuf.schema.ProtobufSchema;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.List;

/**
 * Apicurio serde classes adjusted to write/read the Confluent Protobuf wire format.
 *
 * <p>Apicurio's defaults add a length-delimited type reference between the schema id and the
 * payload, and its deserializer needs that reference or a Kafka header to select a message type.
 * Confluent (and therefore Karapace) clients instead use the message indexes array. These
 * subclasses keep Apicurio's registry/cache plumbing but replace that small part of the payload.
 */
final class ConfluentProtobufSerde {

    private ConfluentProtobufSerde() {
    }

    static KafkaSerializer<ProtobufSchema, Message> serializer(
            SchemaResolver<ProtobufSchema, Message> schemaResolver) {
        return new ConfluentKafkaSerializer(schemaResolver);
    }

    static KafkaDeserializer<ProtobufSchema, Message> deserializer(
            SchemaResolver<ProtobufSchema, Message> schemaResolver) {
        return new ConfluentKafkaDeserializer(schemaResolver);
    }

    private static final class ConfluentKafkaSerializer extends KafkaSerializer<ProtobufSchema, Message> {
        private ConfluentKafkaSerializer(SchemaResolver<ProtobufSchema, Message> schemaResolver) {
            super(new ConfluentSerializer(schemaResolver));
        }
    }

    private static final class ConfluentKafkaDeserializer extends KafkaDeserializer<ProtobufSchema, Message> {
        private ConfluentKafkaDeserializer(SchemaResolver<ProtobufSchema, Message> schemaResolver) {
            super(new ConfluentDeserializer(schemaResolver));
        }
    }

    private static final class ConfluentSerializer extends ProtobufSerializer<Message> {
        private ConfluentSerializer(SchemaResolver<ProtobufSchema, Message> schemaResolver) {
            super(schemaResolver);
        }

        /**
         * DynamicMessage instances all share the same Java class, so Apicurio's class-based cache
         * key would incorrectly reuse the first schema seen for a topic. The resolver has its own
         * cache keyed by subject and schema content.
         */
        @Override
        protected Object getSchemaCacheKey(Message data) {
            return null;
        }

        @Override
        public void serializeData(ParsedSchema<ProtobufSchema> schema, Message data, OutputStream out)
                throws IOException {
            MessageIndexes.write(MessageIndexes.fromDescriptor(data.getDescriptorForType()), out);
            data.writeTo(out);
        }
    }

    private static final class ConfluentDeserializer extends ProtobufDeserializer<Message> {
        private ConfluentDeserializer(SchemaResolver<ProtobufSchema, Message> schemaResolver) {
            super(schemaResolver);
        }

        @Override
        protected Message readData(ParsedSchema<ProtobufSchema> schema, ByteBuffer buffer,
                                   int start, int length) {
            final ByteBuffer slice = buffer.duplicate();
            slice.position(start);
            slice.limit(start + length);
            final InputStream in = new ByteBufferInputStream(slice);
            try {
                final List<Integer> indexes = MessageIndexes.read(in);
                final Descriptor descriptor = MessageIndexes.select(
                        schema.getParsedSchema().getFileDescriptor(), indexes);
                return DynamicMessage.parseFrom(descriptor, in);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }
}
