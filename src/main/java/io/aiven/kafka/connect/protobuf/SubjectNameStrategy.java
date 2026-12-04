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

import org.apache.kafka.connect.errors.ConnectException;

/**
 * Subject naming strategies supported by the converter.
 *
 * <p>Constant names are the values accepted by {@code key.subject.name.strategy} and {@code
 * value.subject.name.strategy}, and are validated by {@link
 * io.aiven.commons.kafka.config.validator.EnumValidator}.
 */
public enum SubjectNameStrategy {
  /** Names subjects {@code <topic>-key} and {@code <topic>-value}. */
  TopicNameStrategy {
    @Override
    String subject(String topic, boolean isKey, String recordName) {
      return topic + (isKey ? "-key" : "-value");
    }
  },
  /** Names subjects after the record name, for example {@code com.example.User}. */
  RecordNameStrategy {
    @Override
    String subject(String topic, boolean isKey, String recordName) {
      return requireRecordName(recordName);
    }
  },
  /** Names subjects {@code <topic>-<record name>}, for example {@code users-com.example.User}. */
  TopicRecordNameStrategy {
    @Override
    String subject(String topic, boolean isKey, String recordName) {
      return topic + "-" + requireRecordName(recordName);
    }
  };

  abstract String subject(String topic, boolean isKey, String recordName);

  private static String requireRecordName(String recordName) {
    if (recordName == null || recordName.isBlank()) {
      throw new ConnectException("RecordNameStrategy requires a named record schema");
    }
    return recordName;
  }
}
