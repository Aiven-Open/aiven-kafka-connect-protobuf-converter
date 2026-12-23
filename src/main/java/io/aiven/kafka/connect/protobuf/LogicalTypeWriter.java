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
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.DescriptorValidationException;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Message;
import com.google.protobuf.WrappersProto;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.data.Timestamp;
import org.apache.kafka.connect.errors.DataException;

/** The write side of {@link LogicalTypes}: Connect schemas and values to Protobuf. */
final class LogicalTypeWriter {

  static final String MARKER_SECONDS = "__timestamp_seconds";
  static final String MARKER_NANOS = "__timestamp_nanos";

  private static final String WRAPPER_FILE = "google/protobuf/wrappers.proto";
  private static final java.util.Set<String> WRITER_UNSUPPORTED_LOGICAL_TYPES =
      java.util.Set.of(
          org.apache.kafka.connect.data.Date.LOGICAL_NAME,
          org.apache.kafka.connect.data.Time.LOGICAL_NAME,
          org.apache.kafka.connect.data.Decimal.LOGICAL_NAME);

  private static final Map<String, Descriptor> WRAPPERS = new ConcurrentHashMap<>();

  private LogicalTypeWriter() {}

  /** Returns true for the generated message that stands for a Connect Timestamp. */
  static boolean isTimestampMarker(DescriptorProto message) {
    return message.getFieldCount() == 2
        && MARKER_SECONDS.equals(message.getField(0).getName())
        && MARKER_NANOS.equals(message.getField(1).getName());
  }

  /**
   * Returns the index of {@code descriptor} in the registered schema, which no longer contains the
   * marker messages that precede it in the generated one.
   */
  static int registeredIndex(Descriptor descriptor, int index) {
    final List<Descriptor> messages = descriptor.getFile().getMessageTypes();
    int removed = 0;
    for (int i = 0; i < index; i++) {
      if (isTimestampMarker(messages.get(i).toProto())) {
        removed++;
      }
    }
    return index - removed;
  }

  /**
   * Fails with the path of the first field whose schema is a Connect logical type that the writer
   * does not support ({@code Date}, {@code Time} or {@code Decimal}), also as a list item or a map
   * key or value. Apicurio's {@code ProtobufData} would otherwise fail with an error that names
   * neither. It also rejects a struct that looks like the marker of a Timestamp, which would
   * otherwise be registered as a {@code google.protobuf.Timestamp}.
   */
  static void checkSupported(Schema schema) {
    checkSupported(schema, "");
  }

  /**
   * Returns true for a struct that {@link #isTimestampMarker} would take for a generated marker.
   * The markers are only created by {@link #wireSchema}, so rejecting such a user struct up front
   * is what makes the detection unambiguous: the names and types are all that survive into the
   * generated descriptor, where a name or parameter on the struct is lost.
   */
  private static boolean isMarkerShape(Schema schema) {
    final List<Field> fields = schema.fields();
    return fields.size() == 2
        && MARKER_SECONDS.equals(fields.get(0).name())
        && MARKER_NANOS.equals(fields.get(1).name());
  }

  private static void checkSupported(Schema schema, String path) {
    if (schema == null) {
      return;
    }
    if (schema.name() != null && WRITER_UNSUPPORTED_LOGICAL_TYPES.contains(schema.name())) {
      throw new DataException(
          "Writing logical type "
              + schema.name()
              + " is not supported "
              + (path.isEmpty() ? "as the record itself" : "in field '" + path + "'")
              + (path.isEmpty() ? "; use a struct" : ""));
    }
    switch (schema.type()) {
      case STRUCT -> {
        if (isMarkerShape(schema)) {
          throw new DataException(
              "Unsupported struct with only the fields "
                  + MARKER_SECONDS
                  + " and "
                  + MARKER_NANOS
                  + (path.isEmpty() ? " as the record itself" : " in field '" + path + "'")
                  + ": these names are reserved for Timestamp");
        }
        for (Field field : schema.fields()) {
          checkSupported(field.schema(), path.isEmpty() ? field.name() : path + "." + field.name());
        }
      }
      case ARRAY -> checkSupported(schema.valueSchema(), path + "[]");
      case MAP -> {
        checkSupported(schema.keySchema(), path + "{key}");
        checkSupported(schema.valueSchema(), path + "{value}");
      }
      default -> {}
    }
  }

  /** Returns true if the schema contains a Connect Timestamp anywhere. */
  static boolean hasTimestamp(Schema schema) {
    if (schema == null) {
      return false;
    }
    if (Timestamp.LOGICAL_NAME.equals(schema.name())) {
      return true;
    }
    return switch (schema.type()) {
      case STRUCT -> schema.fields().stream().anyMatch(f -> hasTimestamp(f.schema()));
      case ARRAY -> hasTimestamp(schema.valueSchema());
      case MAP -> hasTimestamp(schema.keySchema()) || hasTimestamp(schema.valueSchema());
      default -> false;
    };
  }

  /** Replaces every Connect Timestamp in the schema by a marker struct. */
  static Schema wireSchema(Schema schema) {
    if (!hasTimestamp(schema)) {
      return schema;
    }
    if (Timestamp.LOGICAL_NAME.equals(schema.name())) {
      final SchemaBuilder marker =
          SchemaBuilder.struct()
              .field(MARKER_SECONDS, Schema.INT64_SCHEMA)
              .field(MARKER_NANOS, Schema.INT32_SCHEMA);
      return schema.isOptional() ? marker.optional().build() : marker.build();
    }
    final SchemaBuilder builder =
        switch (schema.type()) {
          case STRUCT -> {
            final SchemaBuilder struct = SchemaBuilder.struct();
            LogicalTypes.copyMetadata(schema, struct);
            for (Field field : schema.fields()) {
              struct.field(field.name(), wireSchema(field.schema()));
            }
            yield struct;
          }
          case ARRAY -> SchemaBuilder.array(wireSchema(schema.valueSchema()));
          case MAP ->
              SchemaBuilder.map(wireSchema(schema.keySchema()), wireSchema(schema.valueSchema()));
          default -> throw new DataException("Unexpected schema type " + schema.type());
        };
    if (schema.isOptional()) {
      builder.optional();
    }
    return builder.build();
  }

  /**
   * Converts a value of {@code original} into the value of {@code wire}, the schema returned by
   * {@link #wireSchema} (possibly with a different root name).
   */
  static Object wireValue(Schema original, Schema wire, Object value) {
    if (value == null) {
      return null;
    }
    if (Timestamp.LOGICAL_NAME.equals(original.name())) {
      if (!(value instanceof Date date)) {
        throw new DataException(
            "Invalid type for Timestamp, expected Date but was " + value.getClass());
      }
      final long millis = Timestamp.fromLogical(original, date);
      return new Struct(wire)
          .put(MARKER_SECONDS, Math.floorDiv(millis, LogicalTypes.MILLIS_PER_SECOND))
          .put(
              MARKER_NANOS,
              (int) Math.floorMod(millis, LogicalTypes.MILLIS_PER_SECOND)
                  * LogicalTypes.NANOS_PER_MILLI);
    }
    if (!hasTimestamp(original)) {
      return value;
    }
    switch (original.type()) {
      case STRUCT:
        final Struct source = (Struct) value;
        final Struct result = new Struct(wire);
        for (Field field : original.fields()) {
          result.put(
              field.name(),
              wireValue(field.schema(), wire.field(field.name()).schema(), source.get(field)));
        }
        return result;
      case ARRAY:
        final List<Object> list = new ArrayList<>();
        for (Object item : (List<?>) value) {
          list.add(wireValue(original.valueSchema(), wire.valueSchema(), item));
        }
        return list;
      case MAP:
        final Map<Object, Object> map = new LinkedHashMap<>();
        for (Map.Entry<?, ?> entry : ((Map<?, ?>) value).entrySet()) {
          map.put(
              wireValue(original.keySchema(), wire.keySchema(), entry.getKey()),
              wireValue(original.valueSchema(), wire.valueSchema(), entry.getValue()));
        }
        return map;
      default:
        return value;
    }
  }

  /**
   * Returns the wrapper message for a record whose Connect schema is a primitive. {@code INT8} and
   * {@code INT16} are written as an {@code Int32Value}, which cannot carry the narrower type, so
   * they are read back as {@code INT32}; fields of a struct keep theirs. A root schema with the
   * name of a Connect logical type that the writer does not support is rejected, as the value would
   * not match its primitive type; any other name is ignored.
   */
  static Message wrap(Schema schema, Object value) {
    if (Timestamp.LOGICAL_NAME.equals(schema.name())) {
      throw new DataException(
          "A Timestamp is only supported as a field of a struct, not as the record itself");
    }
    checkSupported(schema);
    final String name =
        switch (schema.type()) {
          case INT8, INT16, INT32 -> "Int32Value";
          case INT64 -> "Int64Value";
          case FLOAT32 -> "FloatValue";
          case FLOAT64 -> "DoubleValue";
          case BOOLEAN -> "BoolValue";
          case STRING -> "StringValue";
          case BYTES -> "BytesValue";
          default ->
              throw new DataException(
                  "Unsupported root schema of type "
                      + schema.type()
                      + "; use a struct or a primitive");
        };
    final Descriptor descriptor =
        WRAPPERS.computeIfAbsent(name, LogicalTypeWriter::wrapperDescriptor);
    final FieldDescriptor field = descriptor.findFieldByName(LogicalTypes.VALUE);
    try {
      final Object converted =
          switch (schema.type()) {
            case INT8, INT16, INT32 -> ((Number) value).intValue();
            case INT64 -> ((Number) value).longValue();
            case FLOAT32 -> ((Number) value).floatValue();
            case FLOAT64 -> ((Number) value).doubleValue();
            case BOOLEAN -> (Boolean) value;
            case STRING -> (String) value;
            default ->
                value instanceof ByteBuffer buffer
                    ? ByteString.copyFrom(buffer.duplicate())
                    : ByteString.copyFrom((byte[]) value);
          };
      return DynamicMessage.newBuilder(descriptor).setField(field, converted).build();
    } catch (ClassCastException e) {
      throw new DataException("Invalid type for " + schema.type() + ": " + value.getClass());
    }
  }

  /** A schema holding only the given wrapper, as other Protobuf converters register it. */
  private static Descriptor wrapperDescriptor(String name) {
    final Descriptor wrapper = WrappersProto.getDescriptor().findMessageTypeByName(name);
    final FileDescriptorProto file =
        FileDescriptorProto.newBuilder()
            .setName(WRAPPER_FILE)
            .setPackage(LogicalTypes.WRAPPER_PACKAGE)
            .setSyntax("proto3")
            .addMessageType(wrapper.toProto())
            .build();
    try {
      return FileDescriptor.buildFrom(file, new FileDescriptor[0]).findMessageTypeByName(name);
    } catch (DescriptorValidationException e) {
      throw new IllegalStateException(e);
    }
  }
}
