package org.apache.kafka;

import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.record.MemoryRecords;
import org.apache.kafka.common.requests.FetchRequest;
import org.apache.kafka.common.requests.FetchResponse;
import org.apache.kafka.common.requests.RequestHeader;
import org.apache.kafka.common.requests.ResponseHeader;

import javax.xml.bind.DatatypeConverter;
import java.nio.ByteBuffer;
import java.util.LinkedHashMap;

public class MyTest2 {
    public static void main(String[] args) {

        // 08-30 15:06:41.853611
        String hexString =
            "0e 1f 48 2d 7e 32 06 82 25 e9 a3 d9 08 00 45 00 " +
                "00 ab 3f b3 40 00 40 06 35 ed 62 02 00 55 62 02 " +
                "00 54 eb 2e 23 85 68 57 32 37 b5 08 3f b2 80 18 " +
                "7d 2c c5 4a 00 00 01 01 08 0a b7 d1 e6 5c 26 30 " +
                "b9 11 00 00 00 f9 11 85 6f c1 00 00 00 00 00 00 " +
                "00 72 52 11 e0 02 13 5f 5f 63 6f 6e 73 75 6d 65 " +
                "72 5f 6f 66 66 73 65 74 73 03 00 00 00 03 00 00 " +
                "00 00 00 00 15 09 0c 9c 00 00 00 00 15 09 0c 9c " +
                "00 00 00 00 00 00 00 00 00 ff ff ff ff 89 01 " +

                "      00 00 00 00 15 09 0c 9c 00 00 00 7c 00 00 " +
                "00 03 02 08 16 d8 10 00 00 00 00 00 00 00 00 01 " +
                "91 a2 1b 8f 3c 00 00 01 91 a2 1b 8f 3c ff ff ff " +
                "ff ff ff ff ff ff ff 00 00 00 00 00 00 00 01 92 " +
                "01 00 00 00 56 00 01 00 0b 43 43 4d 2d 65 6e 63 " +
                "72 79 70 74 00 16 43 53 53 2d 49 49 53 2d 53 69 " +
                "74 75 61 74 69 6f 6e 51 75 65 72 79 00 00 00 00 " +
                "30 00 03 00 00 00 00 00 00 00 00 ff ff ff ff 00 " +
                "00 00 00 01 91 a2 1b 8f 3b 00 " +



                "      00 00 00 00 15 00 00 00 00 00 00 13 36 67 " +
                "47 00 00 00 00 13 36 67 47 00 00 00 00 00 00 00 " +
                "00 00 ff ff ff ff 01 00 00 00 ";



        StringBuilder sb = new StringBuilder();
        char[] charArray = hexString.toCharArray();
        for (char c : charArray) {
            if (c != ' ') {
                sb.append(c);
            }
        }
        hexString = sb.toString();
        byte[] byteArray = DatatypeConverter.parseHexBinary(hexString);
        ByteBuffer byteBuffer = ByteBuffer.wrap(byteArray);
        System.out.println("len is : " + byteBuffer.array().length);
        byteBuffer.get(new byte[66]);
        byteBuffer.getInt();


        ResponseHeader responseHeader = ResponseHeader.parse(byteBuffer, (short) 12);
        FetchResponse<MemoryRecords> fetchResponse = FetchResponse.parse(byteBuffer, (short) 12);
        System.out.println(fetchResponse);
        LinkedHashMap<TopicPartition, FetchResponse.PartitionData<MemoryRecords>> map = fetchResponse.responseData();
        for (FetchResponse.PartitionData<MemoryRecords> value : map.values()) {
            MemoryRecords records = value.records();
            records.batches().forEach(batch -> {
                System.out.println(batch.isValid());
                System.out.println("crc : " + batch.checksum());
            });
        }
    }
}
