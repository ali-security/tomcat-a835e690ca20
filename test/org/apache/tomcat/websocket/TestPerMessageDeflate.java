/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.tomcat.websocket;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import javax.websocket.Extension;
import javax.websocket.Extension.Parameter;

import org.junit.Assert;
import org.junit.Test;

public class TestPerMessageDeflate {

    /*
     * https://bz.apache.org/bugzilla/show_bug.cgi?id=61491
     */
    @Test
    public void testSendEmptyMessagePartWithContextTakeover() throws IOException {

        // Set up the extension using defaults
        List<Parameter> parameters = Collections.emptyList();
        List<List<Parameter>> preferences = new ArrayList<>();
        preferences.add(parameters);

        PerMessageDeflate perMessageDeflate = PerMessageDeflate.negotiate(preferences, true);
        perMessageDeflate.setNext(new TesterTransformation());

        ByteBuffer bb1 = ByteBuffer.wrap("A".getBytes(StandardCharsets.UTF_8));
        MessagePart mp1 =
                new MessagePart(true, 0, Constants.OPCODE_TEXT, bb1, null, null, false, Long.MAX_VALUE);

        List<MessagePart> uncompressedParts1 = new ArrayList<>();
        uncompressedParts1.add(mp1);
        perMessageDeflate.sendMessagePart(uncompressedParts1);

        ByteBuffer bb2 = ByteBuffer.wrap("".getBytes(StandardCharsets.UTF_8));
        MessagePart mp2 =
                new MessagePart(true, 0, Constants.OPCODE_TEXT, bb2, null, null, false, Long.MAX_VALUE);

        List<MessagePart> uncompressedParts2 = new ArrayList<>();
        uncompressedParts2.add(mp2);
        perMessageDeflate.sendMessagePart(uncompressedParts2);
    }


    /*
     * The write timeout applies to the complete message so the compressed
     * message parts must retain the blocking flag and the write timeout expiry
     * of the uncompressed message part.
     */
    @Test
    public void testMessagePartWriteTimeoutExpiry() throws IOException {

        // Set up the extension using defaults
        List<Parameter> parameters = Collections.emptyList();
        List<List<Parameter>> preferences = new ArrayList<>();
        preferences.add(parameters);

        // Set up the compression and sending of the message.
        PerMessageDeflate perMessageDeflateTx = PerMessageDeflate.negotiate(preferences, true);
        perMessageDeflateTx.setNext(new TesterTransformation());

        byte[] data = new byte[8192];

        ByteBuffer bb = ByteBuffer.wrap(data);
        long writeTimeoutExpiry = System.currentTimeMillis() + 10000;
        MessagePart mp =
                new MessagePart(true, 0, Constants.OPCODE_BINARY, bb, null, null, true, writeTimeoutExpiry);

        List<MessagePart> uncompressedParts = new ArrayList<>();
        uncompressedParts.add(mp);
        List<MessagePart> compressedParts = perMessageDeflateTx.sendMessagePart(uncompressedParts);

        MessagePart compressedPart = compressedParts.get(0);
        Assert.assertTrue(compressedPart.isBlocking());
        Assert.assertEquals(writeTimeoutExpiry, compressedPart.getWriteTimeoutExpiry());

        // Non-blocking writes must also retain the expiry
        ByteBuffer bb2 = ByteBuffer.wrap(data);
        long writeTimeoutExpiry2 = System.currentTimeMillis() + 20000;
        MessagePart mp2 =
                new MessagePart(true, 0, Constants.OPCODE_BINARY, bb2, null, null, false, writeTimeoutExpiry2);

        List<MessagePart> uncompressedParts2 = new ArrayList<>();
        uncompressedParts2.add(mp2);
        List<MessagePart> compressedParts2 = perMessageDeflateTx.sendMessagePart(uncompressedParts2);

        MessagePart compressedPart2 = compressedParts2.get(0);
        Assert.assertFalse(compressedPart2.isBlocking());
        Assert.assertEquals(writeTimeoutExpiry2, compressedPart2.getWriteTimeoutExpiry());
    }


    /*
     * Minimal implementation to enable other transformations to be tested.
     */
    private static class TesterTransformation implements Transformation {
        @Override
        public boolean validateRsvBits(int i) {
            return false;
        }
        @Override
        public boolean validateRsv(int rsv, byte opCode) {
            return false;
        }
        @Override
        public void setNext(Transformation t) {
        }
        @Override
        public List<MessagePart> sendMessagePart(List<MessagePart> messageParts) {
            return messageParts;
        }
        @Override
        public TransformationResult getMoreData(byte opCode, boolean fin, int rsv, ByteBuffer dest)
                throws IOException {
            return null;
        }
        @Override
        public Extension getExtensionResponse() {
            return null;
        }
        @Override
        public void close() {
        }
    }
}
