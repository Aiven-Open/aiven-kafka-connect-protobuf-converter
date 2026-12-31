/*
 * Copyright 2026 Aiven Oy
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.aiven.kafka.connect.protobuf;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.squareup.wire.schema.internal.parser.MessageElement;
import com.squareup.wire.schema.internal.parser.OptionElement;
import com.squareup.wire.schema.internal.parser.ProtoFileElement;
import com.squareup.wire.schema.internal.parser.ProtoParser;
import com.squareup.wire.schema.internal.parser.TypeElement;
import io.apicurio.registry.utils.protobuf.schema.FileDescriptorUtils;
import org.junit.jupiter.api.Test;

class SchemaTextAdapterTest {

  @Test
  void marksNestedKeyValueMessageUsedByRepeatedFieldAsMapEntry() {
    final MessageElement outer =
        outer(
            """
            syntax = "proto3";

            message Outer {
              repeated ScoresEntry scores = 1;

              message ScoresEntry {
                string key = 1;
                int32 value = 2;
              }
            }
            """);

    assertTrue(isMapEntry(nested(outer, "ScoresEntry")));
  }

  @Test
  void keepsNestedKeyValueMessageThatIsNotRepeated() {
    final MessageElement outer =
        outer(
            """
            syntax = "proto3";

            message Outer {
              ScoresEntry scores = 1;

              message ScoresEntry {
                string key = 1;
                int32 value = 2;
              }
            }
            """);

    assertFalse(isMapEntry(nested(outer, "ScoresEntry")));
  }

  @Test
  void keepsMessageWithMatchingSimpleNameThatIsDeclaredElsewhere() {
    final MessageElement outer =
        outer(
            """
            syntax = "proto3";

            message Outer {
              repeated other.ScoresEntry scores = 1;

              message ScoresEntry {
                string key = 1;
                int32 value = 2;
              }
            }
            """);

    assertFalse(isMapEntry(nested(outer, "ScoresEntry")));
  }

  @Test
  void restoresInt8FromFieldMetadataAndRemovesTheOption() {
    final MessageElement outer =
        outer(
            """
            syntax = "proto3";

            message Outer {
              int32 small = 1 [(confluent.field_meta) = {
                params: [
                  {
                    key: "connect.type",
                    value: "int8"
                  }
                ]
              }];
            }
            """);

    assertEquals("__int8:small", outer.getFields().get(0).getJsonName());
    assertTrue(outer.getFields().get(0).getOptions().isEmpty());
  }

  @Test
  void keepsTheScaleAndPrecisionOfADecimalInTheJsonNameAndRemovesTheOption() {
    final MessageElement outer =
        outer(
            """
            syntax = "proto3";

            message Outer {
              confluent.type.Decimal price = 1 [(confluent.field_meta) = {
                params: [
                  { key: "precision", value: "10" },
                  { key: "scale", value: "2" }
                ]
              }];
              confluent.type.Decimal plain = 2 [(confluent.field_meta) = {
                params: [ { key: "doc", value: "none" } ]
              }];
            }
            """);

    assertEquals("__decimal:2:10:price", outer.getFields().get(0).getJsonName());
    assertTrue(outer.getFields().get(0).getOptions().isEmpty());
    assertEquals(null, outer.getFields().get(1).getJsonName());
  }

  private static MessageElement outer(String schemaText) {
    final ProtoFileElement file =
        SchemaTextAdapter.adapt(
            ProtoParser.Companion.parse(FileDescriptorUtils.DEFAULT_LOCATION, schemaText));
    return (MessageElement) file.getTypes().get(0);
  }

  private static MessageElement nested(MessageElement outer, String name) {
    for (TypeElement type : outer.getNestedTypes()) {
      if (type.getName().equals(name)) {
        return (MessageElement) type;
      }
    }
    throw new AssertionError("No nested message " + name);
  }

  private static boolean isMapEntry(MessageElement message) {
    return message.getOptions().stream().anyMatch(SchemaTextAdapterTest::isMapEntryOption);
  }

  private static boolean isMapEntryOption(OptionElement option) {
    return "map_entry".equals(option.getName()) && "true".equals(option.getValue());
  }
}
