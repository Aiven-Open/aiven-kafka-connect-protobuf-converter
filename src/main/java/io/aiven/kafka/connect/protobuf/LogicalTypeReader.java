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

import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Message;
import com.google.protobuf.WrappersProto;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.data.Timestamp;
import org.apache.kafka.connect.errors.DataException;

/** The read side of {@link LogicalTypes}: what Apicurio decoded to Connect schemas and values. */
final class LogicalTypeReader {

  private static final String KEY = "key";
  private static final java.util.Set<String> WRAPPER_NAMES =
      java.util.Set.of(
          "DoubleValue",
          "FloatValue",
          "Int64Value",
          "UInt64Value",
          "Int32Value",
          "UInt32Value",
          "BoolValue",
          "StringValue",
          "BytesValue");

  private LogicalTypeReader() {}

  /**
   * Converts what Apicurio produced for {@code message} into the Connect form described above.
   * Apicurio builds a new schema for every message, so the converted schema is looked up in {@code
   * readSchemas} by the decoded one to hand out the same instance for every record of a schema.
   */
  static SchemaAndValue toConnect(
      Message message, SchemaAndValue decoded, Map<Schema, Schema> readSchemas) {
    if (decoded.value() == null) {
      return decoded;
    }
    final Descriptor descriptor = message.getDescriptorForType();
    if (isWrapper(descriptor)) {
      return unwrap(message, descriptor);
    }
    if (isTimestampStruct(decoded.schema()) || !hasLogicalStruct(decoded.schema())) {
      return decoded;
    }
    final Schema schema =
        readSchemas.computeIfAbsent(decoded.schema(), LogicalTypeReader::readSchema);
    return new SchemaAndValue(
        schema, readValue(schema, decoded.schema(), decoded.value(), message));
  }

  private static boolean isWrapper(Descriptor descriptor) {
    return LogicalTypes.WRAPPER_PACKAGE.equals(descriptor.getFile().getPackage())
        && descriptor.getContainingType() == null
        && WRAPPER_NAMES.contains(descriptor.getName())
        && descriptor.getFields().size() == 1
        && LogicalTypes.VALUE.equals(descriptor.getFields().get(0).getName())
        && !descriptor.getFields().get(0).isRepeated()
        && descriptor.getFields().get(0).getType()
            == wrapperValueField(descriptor.getName()).getType();
  }

  /** The {@code value} field of the standard wrapper message with this name. */
  private static FieldDescriptor wrapperValueField(String name) {
    return WrappersProto.getDescriptor()
        .findMessageTypeByName(name)
        .findFieldByName(LogicalTypes.VALUE);
  }

  private static Schema.Type connectType(FieldDescriptor field) {
    return switch (field.getJavaType()) {
      case INT -> Schema.Type.INT32;
      case LONG -> Schema.Type.INT64;
      case FLOAT -> Schema.Type.FLOAT32;
      case DOUBLE -> Schema.Type.FLOAT64;
      case BOOLEAN -> Schema.Type.BOOLEAN;
      case STRING -> Schema.Type.STRING;
      default -> Schema.Type.BYTES;
    };
  }

  private static SchemaAndValue unwrap(Message message, Descriptor descriptor) {
    final Object value = message.getField(descriptor.findFieldByName(LogicalTypes.VALUE));
    return switch (descriptor.getName()) {
      case "DoubleValue" -> new SchemaAndValue(Schema.FLOAT64_SCHEMA, value);
      case "FloatValue" -> new SchemaAndValue(Schema.FLOAT32_SCHEMA, value);
      case "Int64Value", "UInt64Value" -> new SchemaAndValue(Schema.INT64_SCHEMA, value);
      case "Int32Value" -> new SchemaAndValue(Schema.INT32_SCHEMA, value);
      case "UInt32Value" ->
          new SchemaAndValue(Schema.INT64_SCHEMA, Integer.toUnsignedLong((Integer) value));
      case "BoolValue" -> new SchemaAndValue(Schema.BOOLEAN_SCHEMA, value);
      case "StringValue" -> new SchemaAndValue(Schema.STRING_SCHEMA, value);
      case "BytesValue" ->
          new SchemaAndValue(
              Schema.BYTES_SCHEMA, ByteBuffer.wrap(((ByteString) value).toByteArray()));
      default -> throw new DataException("Unsupported wrapper type " + descriptor.getFullName());
    };
  }

  private static boolean isTimestampStruct(Schema schema) {
    return schema.type() == Schema.Type.STRUCT && LogicalTypes.TIMESTAMP_TYPE.equals(schema.name());
  }

  private static boolean isWrapperStruct(Schema schema) {
    return schema.type() == Schema.Type.STRUCT
        && schema.name() != null
        && schema.name().startsWith(LogicalTypes.WRAPPER_PACKAGE + ".")
        && WRAPPER_NAMES.contains(
            schema.name().substring(LogicalTypes.WRAPPER_PACKAGE.length() + 1))
        && schema.fields().size() == 1
        && LogicalTypes.VALUE.equals(schema.fields().get(0).name())
        && schema.fields().get(0).schema().type()
            == connectType(
                wrapperValueField(
                    schema.name().substring(LogicalTypes.WRAPPER_PACKAGE.length() + 1)));
  }

  /** A struct that is read as a Connect Timestamp or as a primitive. */
  private static boolean isLogicalStruct(Schema schema) {
    return isTimestampStruct(schema) || isWrapperStruct(schema);
  }

  private static boolean hasLogicalStruct(Schema schema) {
    if (isLogicalStruct(schema)) {
      return true;
    }
    return switch (schema.type()) {
      case STRUCT -> schema.fields().stream().anyMatch(f -> hasLogicalStruct(f.schema()));
      case ARRAY -> hasLogicalStruct(schema.valueSchema());
      case MAP -> hasLogicalStruct(schema.valueSchema());
      default -> false;
    };
  }

  private static Schema wrapperPrimitive(Schema wrapper) {
    final String name = wrapper.name().substring(LogicalTypes.WRAPPER_PACKAGE.length() + 1);
    return switch (name) {
      case "DoubleValue" -> SchemaBuilder.float64().optional().build();
      case "FloatValue" -> SchemaBuilder.float32().optional().build();
      case "Int64Value", "UInt64Value", "UInt32Value" -> SchemaBuilder.int64().optional().build();
      case "Int32Value" -> SchemaBuilder.int32().optional().build();
      case "BoolValue" -> SchemaBuilder.bool().optional().build();
      case "StringValue" -> SchemaBuilder.string().optional().build();
      default -> SchemaBuilder.bytes().optional().build();
    };
  }

  private static Object wrapperPrimitiveValue(Schema wrapper, Struct source) {
    final Object value = source.get(LogicalTypes.VALUE);
    return switch (wrapper.name().substring(LogicalTypes.WRAPPER_PACKAGE.length() + 1)) {
      case "UInt32Value" -> Integer.toUnsignedLong((Integer) value);
      case "BytesValue" -> value instanceof byte[] bytes ? ByteBuffer.wrap(bytes) : value;
      default -> value;
    };
  }

  private static Schema readSchema(Schema schema) {
    if (!hasLogicalStruct(schema)) {
      return schema;
    }
    if (isTimestampStruct(schema)) {
      return Timestamp.builder().optional().build();
    }
    if (isWrapperStruct(schema)) {
      return wrapperPrimitive(schema);
    }
    final SchemaBuilder builder =
        switch (schema.type()) {
          case STRUCT -> {
            final SchemaBuilder struct = SchemaBuilder.struct();
            LogicalTypes.copyMetadata(schema, struct);
            for (Field field : schema.fields()) {
              struct.field(field.name(), readSchema(field.schema()));
            }
            yield struct;
          }
          case ARRAY -> SchemaBuilder.array(readSchema(schema.valueSchema()));
          case MAP -> SchemaBuilder.map(schema.keySchema(), readSchema(schema.valueSchema()));
          default -> throw new DataException("Unexpected schema type " + schema.type());
        };
    if (schema.isOptional()) {
      builder.optional();
    }
    return builder.build();
  }

  /**
   * Converts a value of {@code original} into a value of {@code target}. {@code proto} is the
   * Protobuf value it was read from; it tells whether a message field was set.
   */
  private static Object readValue(Schema target, Schema original, Object value, Object proto) {
    if (value == null || !hasLogicalStruct(original)) {
      return value;
    }
    switch (original.type()) {
      case STRUCT:
        final Struct source = (Struct) value;
        if (isWrapperStruct(original)) {
          return wrapperPrimitiveValue(original, source);
        }
        if (isTimestampStruct(original)) {
          final long seconds = source.getInt64("seconds");
          final int nanos = source.getInt32("nanos");
          return Timestamp.toLogical(
              target,
              Math.addExact(
                  Math.multiplyExact(seconds, LogicalTypes.MILLIS_PER_SECOND),
                  nanos / LogicalTypes.NANOS_PER_MILLI));
        }
        return readStruct(target, original, source, (Message) proto);
      case ARRAY:
        final List<Object> items = unwrapItems(proto);
        final List<Object> list = new ArrayList<>();
        int index = 0;
        for (Object item : (List<?>) value) {
          list.add(
              readValue(target.valueSchema(), original.valueSchema(), item, items.get(index++)));
        }
        return list;
      case MAP:
        // An entry without a value is read as the default value, not null: the epoch for a
        // Timestamp, an empty string for a StringValue.
        final Iterator<Message> entries = lastEntries((List<?>) proto).iterator();
        final Map<Object, Object> map = new LinkedHashMap<>();
        for (Map.Entry<?, ?> entry : ((Map<?, ?>) value).entrySet()) {
          final Message message = entries.next();
          final FieldDescriptor valueField =
              message.getDescriptorForType().findFieldByName(LogicalTypes.VALUE);
          map.put(
              entry.getKey(),
              readValue(
                  target.valueSchema(),
                  original.valueSchema(),
                  entry.getValue(),
                  message.getField(valueField)));
        }
        return map;
      default:
        return value;
    }
  }

  /**
   * The map entries of the wire message with one entry per key: the last one, as Protobuf requires
   * when a key is repeated, at the position of the first one, which is the order of the map that
   * Apicurio built from them.
   */
  private static Collection<Message> lastEntries(List<?> entries) {
    final Map<Object, Message> byKey = new LinkedHashMap<>();
    for (Object item : entries) {
      final Message entry = (Message) item;
      byKey.put(entry.getField(entry.getDescriptorForType().findFieldByName(KEY)), entry);
    }
    return byKey.values();
  }

  @SuppressWarnings("unchecked")
  private static List<Object> unwrapItems(Object proto) {
    if (proto instanceof Message wrapper) {
      return (List<Object>)
          wrapper.getField(wrapper.getDescriptorForType().findFieldByName("items"));
    }
    return (List<Object>) proto;
  }

  private static Struct readStruct(Schema target, Schema original, Struct source, Message message) {
    final Map<String, FieldDescriptor> protoFields = new HashMap<>();
    for (FieldDescriptor field : message.getDescriptorForType().getFields()) {
      protoFields.put(connectName(field), field);
    }
    final Struct result = new Struct(target);
    for (Field field : original.fields()) {
      final Object fieldValue = source.getWithoutDefault(field.name());
      if (fieldValue == null) {
        continue;
      }
      final FieldDescriptor protoField = protoFields.get(field.name());
      Object proto = null;
      if (protoField != null) {
        if (!protoField.isRepeated()
            && protoField.getJavaType() == FieldDescriptor.JavaType.MESSAGE
            && isLogicalStruct(field.schema())
            && !message.hasField(protoField)) {
          continue;
        }
        proto = message.getField(protoField);
      }
      result.put(
          field.name(),
          readValue(target.field(field.name()).schema(), field.schema(), fieldValue, proto));
    }
    return result;
  }

  /** The Connect field name Apicurio stores in {@code json_name} when it differs from the name. */
  private static String connectName(FieldDescriptor field) {
    String jsonName = field.toProto().getJsonName();
    if (jsonName.startsWith("__int8:")) {
      jsonName = jsonName.substring("__int8:".length());
    } else if (jsonName.startsWith("__int16:")) {
      jsonName = jsonName.substring("__int16:".length());
    }
    return jsonName.startsWith("__raw:") ? jsonName.substring("__raw:".length()) : field.getName();
  }
}
