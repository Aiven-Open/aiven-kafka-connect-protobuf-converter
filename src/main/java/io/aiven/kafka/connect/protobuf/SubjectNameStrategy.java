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

import java.util.Arrays;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.errors.ConnectException;

/** Subject naming strategies supported by the converter. */
enum SubjectNameStrategy {
  TOPIC_NAME("TopicNameStrategy") {
    @Override
    String subject(String topic, boolean isKey, String recordName) {
      return topic + (isKey ? "-key" : "-value");
    }
  },
  RECORD_NAME("RecordNameStrategy") {
    @Override
    String subject(String topic, boolean isKey, String recordName) {
      return requireRecordName(recordName);
    }
  },
  TOPIC_RECORD_NAME("TopicRecordNameStrategy") {
    @Override
    String subject(String topic, boolean isKey, String recordName) {
      return topic + "-" + requireRecordName(recordName);
    }
  };

  private final String configName;

  SubjectNameStrategy(String configName) {
    this.configName = configName;
  }

  String configName() {
    return configName;
  }

  abstract String subject(String topic, boolean isKey, String recordName);

  static SubjectNameStrategy fromConfig(String configName) {
    return Arrays.stream(values())
        .filter(strategy -> strategy.configName.equals(configName))
        .findFirst()
        .orElseThrow(
            () ->
                new ConfigException(
                    "Unknown subject name strategy '"
                        + configName
                        + "'; expected one of "
                        + Arrays.toString(configNames())));
  }

  static String[] configNames() {
    return Arrays.stream(values()).map(SubjectNameStrategy::configName).toArray(String[]::new);
  }

  private static String requireRecordName(String recordName) {
    if (recordName == null || recordName.isBlank()) {
      throw new ConnectException("RecordNameStrategy requires a named record schema");
    }
    return recordName;
  }
}
