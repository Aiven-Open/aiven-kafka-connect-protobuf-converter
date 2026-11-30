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
import com.google.protobuf.Descriptors.FileDescriptor;
import io.apicurio.registry.serde.protobuf.MessageIndexesUtil;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.List;

/**
 * Maps a Protobuf descriptor to the message indexes stored in the Protobuf wire format used by
 * Karapace.
 *
 * <p>The wire format stores a zig-zag varint encoded array of indexes. The first index selects a
 * top-level message in the schema file; subsequent indexes select nested messages. An empty array
 * means "the first top-level message".
 */
final class MessageIndexes {

    private MessageIndexes() {
    }

    static List<Integer> fromDescriptor(Descriptor descriptor) {
        final List<Descriptor> chain = new ArrayList<>();
        Descriptor current = descriptor;
        while (current.getContainingType() != null) {
            chain.add(0, current);
            current = current.getContainingType();
        }
        chain.add(0, current);

        final List<Integer> indexes = new ArrayList<>(chain.size());
        List<Descriptor> candidates = descriptor.getFile().getMessageTypes();
        for (Descriptor message : chain) {
            final int index = candidates.indexOf(message);
            if (index < 0) {
                throw new IllegalArgumentException("Message " + message.getFullName()
                        + " is not part of its file descriptor");
            }
            indexes.add(index);
            candidates = message.getNestedTypes();
        }
        return indexes;
    }

    static Descriptor select(FileDescriptor file, List<Integer> indexes) {
        if (indexes == null || indexes.isEmpty()) {
            if (file.getMessageTypes().isEmpty()) {
                throw new IllegalArgumentException("Schema has no top-level Protobuf messages");
            }
            return file.getMessageTypes().get(0);
        }

        List<Descriptor> candidates = file.getMessageTypes();
        Descriptor selected = null;
        for (Integer index : indexes) {
            if (index == null || index < 0 || index >= candidates.size()) {
                throw new IllegalArgumentException("Invalid message index " + index
                        + " for schema " + file.getName());
            }
            selected = candidates.get(index);
            candidates = selected.getNestedTypes();
        }
        return selected;
    }

    static void write(List<Integer> indexes, OutputStream out) throws IOException {
        MessageIndexesUtil.writeTo(indexes, out);
    }

    static List<Integer> read(InputStream in) throws IOException {
        return MessageIndexesUtil.readFrom(in);
    }
}
