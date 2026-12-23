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
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Apicurio serde classes adjusted to write/read the Protobuf wire format used by Karapace.
 *
 * <p>Apicurio's defaults add a length-delimited type reference between the schema id and the
 * payload, and its deserializer needs that reference or a Kafka header to select a message type.
 * Karapace clients instead use the message indexes array. These subclasses keep Apicurio's
 * registry/cache plumbing but replace that small part of the payload.
 */
final class KarapaceProtobufSerde {

  private KarapaceProtobufSerde() {}

  static KafkaSerializer<ProtobufSchema, Message> serializer(
      SchemaResolver<ProtobufSchema, Message> schemaResolver) {
    return new KarapaceKafkaSerializer(schemaResolver);
  }

  static KafkaDeserializer<ProtobufSchema, Message> deserializer(
      SchemaResolver<ProtobufSchema, Message> schemaResolver) {
    return new KarapaceKafkaDeserializer(schemaResolver);
  }

  private static final class KarapaceKafkaSerializer
      extends KafkaSerializer<ProtobufSchema, Message> {
    private KarapaceKafkaSerializer(SchemaResolver<ProtobufSchema, Message> schemaResolver) {
      super(new KarapaceSerializer(schemaResolver));
    }
  }

  private static final class KarapaceKafkaDeserializer
      extends KafkaDeserializer<ProtobufSchema, Message> {
    private KarapaceKafkaDeserializer(SchemaResolver<ProtobufSchema, Message> schemaResolver) {
      super(new KarapaceDeserializer(schemaResolver));
    }
  }

  private static final class KarapaceSerializer extends ProtobufSerializer<Message> {
    private KarapaceSerializer(SchemaResolver<ProtobufSchema, Message> schemaResolver) {
      super(schemaResolver);
    }

    private final Map<Descriptor, byte[]> encodedIndexes = new ConcurrentHashMap<>();

    /**
     * DynamicMessage instances all share the same Java class, so Apicurio's class-based cache key
     * would incorrectly reuse the first schema seen for a topic. The message descriptor is used
     * instead: it uses identity equality, and the converter hands out one descriptor instance per
     * schema. A hit skips regenerating and normalizing the schema text for every record, which the
     * resolver would otherwise do before reaching its own cache keyed by subject and schema
     * content.
     */
    @Override
    protected Object getSchemaCacheKey(Message data) {
      return data.getDescriptorForType();
    }

    @Override
    public void serializeData(ParsedSchema<ProtobufSchema> schema, Message data, OutputStream out)
        throws IOException {
      final Descriptor descriptor = data.getDescriptorForType();
      out.write(encodedIndexes.computeIfAbsent(descriptor, KarapaceSerializer::encodeIndexes));
      data.writeTo(out);
    }

    private static byte[] encodeIndexes(Descriptor descriptor) {
      final List<Integer> indexes = MessageIndexes.fromDescriptor(descriptor);
      if (indexes.size() == 1) {
        indexes.set(0, LogicalTypes.registeredIndex(descriptor, indexes.get(0)));
      }
      final ByteArrayOutputStream buffer = new ByteArrayOutputStream();
      try {
        MessageIndexes.write(indexes, buffer);
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
      return buffer.toByteArray();
    }
  }

  private static final class KarapaceDeserializer extends ProtobufDeserializer<Message> {
    private KarapaceDeserializer(SchemaResolver<ProtobufSchema, Message> schemaResolver) {
      super(schemaResolver);
    }

    @Override
    protected Message readData(
        ParsedSchema<ProtobufSchema> schema, ByteBuffer buffer, int start, int length) {
      final ByteBuffer slice = buffer.duplicate();
      slice.position(start);
      slice.limit(start + length);
      final InputStream in = new ByteBufferInputStream(slice);
      try {
        final List<Integer> indexes = MessageIndexes.read(in);
        final Descriptor descriptor =
            MessageIndexes.select(schema.getParsedSchema().getFileDescriptor(), indexes);
        return DynamicMessage.parseFrom(descriptor, in);
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }
  }
}
