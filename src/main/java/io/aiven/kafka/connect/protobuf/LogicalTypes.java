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

import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Message;
import java.util.Map;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.data.SchemaBuilder;

/**
 * Maps common logical types from Google wrapper to and from Connect types, following other Protobuf
 * converters with their default settings:
 *
 * <ul>
 *   <li>a {@code google.protobuf.Timestamp} field is a Connect {@code Timestamp} (optional, null
 *       when the field is not set), and a Connect {@code Timestamp} is written as a {@code
 *       google.protobuf.Timestamp};
 *   <li>a record whose message is a wrapper type ({@code StringValue}, {@code Int64Value}, ...) is
 *       a bare Connect primitive, and a record with a primitive schema is written as the matching
 *       wrapper message;
 *   <li>wrapper types used as fields of another message (also as list items and map values) are
 *       optional Connect primitives, {@code null} when the field is not set, and a record that is
 *       itself a Timestamp is read as a struct with {@code seconds} and {@code nanos};
 *   <li>a {@code google.type.Date} field is a Connect {@code Date} (midnight UTC), a {@code
 *       google.type.TimeOfDay} field is a Connect {@code Time} (milliseconds, the nanoseconds below
 *       are dropped), and a {@code confluent.type.Decimal} field is a Connect {@code Decimal}; all
 *       optional and {@code null} when the field is not set. A {@code Date} or {@code TimeOfDay}
 *       that is not valid, such as month 13 or a field that is not set, fails with a {@code
 *       DataException}. The scale and the precision of a {@code Decimal} schema come from the
 *       {@code scale} and {@code precision} parameters of the {@code (confluent.field_meta)} option
 *       of the field, and are 0 and unset without it, also for the value of a map, which cannot
 *       have the option. The scale of a value is always the one it was written with. These three
 *       are read, but writing them is not supported, see {@link LogicalTypeWriter#checkSupported};
 *   <li>{@code UInt32Value} is read as {@code INT64}, so every value fits. {@code UInt64Value} is
 *       read as {@code INT64} too, so a value above {@code Long.MAX_VALUE} is read as a negative
 *       number, the same as a plain {@code uint64} field.
 * </ul>
 *
 * <p>Apicurio's {@code ProtobufData} only knows structs and primitives, so on writes a Timestamp is
 * first turned into a marker struct that {@link StandardSchemaNaming} replaces with the real
 * well-known type in the registered schema; on reads the structs it produces are converted
 * afterwards.
 *
 * <p>The writes are in {@link LogicalTypeWriter} and the reads in {@link LogicalTypeReader}; this
 * class holds what they share and is the entry point for the rest of the converter.
 */
final class LogicalTypes {

  static final String TIMESTAMP_TYPE = "google.protobuf.Timestamp";
  static final String TIMESTAMP_FILE = "google/protobuf/timestamp.proto";

  static final String WRAPPER_PACKAGE = "google.protobuf";
  static final String VALUE = "value";
  static final long MILLIS_PER_SECOND = 1_000L;
  static final int NANOS_PER_MILLI = 1_000_000;

  private LogicalTypes() {}

  /** See {@link LogicalTypeWriter#isTimestampMarker}. */
  static boolean isTimestampMarker(DescriptorProto message) {
    return LogicalTypeWriter.isTimestampMarker(message);
  }

  /** See {@link LogicalTypeWriter#registeredIndex}. */
  static int registeredIndex(Descriptor descriptor, int index) {
    return LogicalTypeWriter.registeredIndex(descriptor, index);
  }

  /** See {@link LogicalTypeWriter#checkSupported}. */
  static void checkSupported(Schema schema) {
    LogicalTypeWriter.checkSupported(schema);
  }

  /** See {@link LogicalTypeWriter#hasTimestamp}. */
  static boolean hasTimestamp(Schema schema) {
    return LogicalTypeWriter.hasTimestamp(schema);
  }

  /** See {@link LogicalTypeWriter#wireSchema}. */
  static Schema wireSchema(Schema schema) {
    return LogicalTypeWriter.wireSchema(schema);
  }

  /** See {@link LogicalTypeWriter#wireValue}. */
  static Object wireValue(Schema original, Schema wire, Object value) {
    return LogicalTypeWriter.wireValue(original, wire, value);
  }

  /** See {@link LogicalTypeWriter#wrap}. */
  static Message wrap(Schema schema, Object value) {
    return LogicalTypeWriter.wrap(schema, value);
  }

  /** See {@link LogicalTypeReader#toConnect}. */
  static SchemaAndValue toConnect(
      Message message, SchemaAndValue decoded, Map<Descriptor, Schema> readSchemas) {
    return LogicalTypeReader.toConnect(message, decoded, readSchemas);
  }

  /**
   * Copies the properties of a struct schema that do not depend on its fields. The name is the one
   * that matters: it becomes the message name on writes and the struct name on reads. The default
   * value is left out on purpose: it is bound to the original field types, so the builder rejects
   * it once a field is rewritten, and Protobuf has no place for it.
   */
  static void copyMetadata(Schema from, SchemaBuilder to) {
    if (from.name() != null) {
      to.name(from.name());
    }
    if (from.version() != null) {
      to.version(from.version());
    }
    if (from.doc() != null) {
      to.doc(from.doc());
    }
    if (from.parameters() != null) {
      to.parameters(from.parameters());
    }
  }
}
