package org.apache.kafka;

import org.apache.kafka.common.message.FetchRequestData;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.requests.FetchRequest;
import org.apache.kafka.common.requests.RequestHeader;

import javax.xml.bind.DatatypeConverter;
import java.nio.ByteBuffer;

public class MyTest {
    public static void main(String[] args) {
        //
//        String hexString =
//            "0e 1f 48 2d 7e 32 06 82 25 e9 a3 d9 08 00 45 00 " +
//                "00 ab 3f b3 40 00 40 06 35 ed 62 02 00 55 62 02 " +
//                "00 54 eb 2e 23 85 68 57 32 37 b5 08 3f b2 80 18 " +
//                "7d 2c c5 4a 00 00 01 01 08 0a b7 d1 e6 5c 26 30 " +
//                "b9 11 00 00 00 73 00 01 00 0c 11 85 6f c9 00 15 " +
//                "62 72 6f 6b 65 72 2d 31 30 30 32 2d 66 65 74 63 " +
//                "68 65 72 2d 30 00 00 00 03 ea 00 00 01 f4 00 00 " +
//                "00 01 00 a0 00 00 00 72 52 11 e0 11 85 6f c9 02 " +
//                "13 5f 5f 63 6f 6e 73 75 6d 65 72 5f 6f 66 66 73 " +
//                "65 74 73 02 00 00 00 03 00 00 00 03 00 00 00 00 " +
//                "15 09 0c a3 00 00 00 03 00 00 00 00 00 00 00 00 " +
//                "00 10 00 00 00 00 01 01 00";

        // 08-30 15:06:40.837605
//        String hexString =
//            "0e 1f 48 2d 7e 32 06 82 25 e9 a3 d9 08 00 45 00 " +
//                "00 ab 3f b3 40 00 40 06 35 ed 62 02 00 55 62 02 " +
//                "00 54 eb 2e 23 85 68 57 32 37 b5 08 3f b2 80 18 " +
//                "7d 2c c5 4a 00 00 01 01 08 0a b7 d1 e6 5c 26 30 " +
//                "b9 11 00 00 00 73 00 01 00 0c 11 85 6f c5 00 15 " +
//                "62 72 6f 6b 65 72 2d 31 30 30 32 2d 66 65 74 63 " +
//                "68 65 72 2d 30 00 00 00 03 ea 00 00 01 f4 00 00 " +
//                "00 01 00 a0 00 00 00 72 52 11 e0 11 85 6f c5 02 " +
//                "13 5f 5f 63 6f 6e 73 75 6d 65 72 5f 6f 66 66 73 " +
//                "65 74 73 02 00 00 00 08 00 00 00 03 00 00 00 00 " +
//                "01 cb c0 ae 00 00 00 03 00 00 00 00 00 00 00 00 " +
//                "00 10 00 00 00 00 01 01 00";

        // 08-30 15:06:40.837605
//        String hexString =
//            "0e 1f 48 2d 7e 32 06 82 25 e9 a3 d9 08 00 45 00 " +
//                "00 ab 3f b3 40 00 40 06 35 ed 62 02 00 55 62 02 " +
//                "00 54 eb 2e 23 85 68 57 32 37 b5 08 3f b2 80 18 " +
//                "7d 2c c5 4a 00 00 01 01 08 0a b7 d1 e6 5c 26 30 " +
//                "b9 11 00 00 00 73 00 01 00 0c 11 85 6f c2 00 15 " +
//                "62 72 6f 6b 65 72 2d 31 30 30 32 2d 66 65 74 63 " +
//                "68 65 72 2d 30 00 00 00 03 ea 00 00 01 f4 00 00 " +
//                "00 01 00 a0 00 00 00 72 52 11 e0 11 85 6f c2 02 " +
//                "13 5f 5f 63 6f 6e 73 75 6d 65 72 5f 6f 66 66 73 " +
//                "65 74 73 02 00 00 00 03 00 00 00 03 00 00 00 00 " +
//                "15 09 0c 9d 00 00 00 03 00 00 00 00 00 00 00 00 " +
//                "00 10 00 00 00 00 01 01 00";

        // 08-30 15:06:40.827106   !!!!!!!! bingo
        String hexString =
            "0e 1f 48 2d 7e 32 06 82 25 e9 a3 d9 08 00 45 00 " +
                "00 ab 3f b3 40 00 40 06 35 ed 62 02 00 55 62 02 " +
                "00 54 eb 2e 23 85 68 57 32 37 b5 08 3f b2 80 18 " +
                "7d 2c c5 4a 00 00 01 01 08 0a b7 d1 e6 5c 26 30 " +
                "b9 11 00 00 00 73 00 01 00 0c 11 85 6f c1 00 15 " +
                "62 72 6f 6b 65 72 2d 31 30 30 32 2d 66 65 74 63 " +
                "68 65 72 2d 30 00 00 00 03 ea 00 00 01 f4 00 00 " +
                "00 01 00 a0 00 00 00 72 52 11 e0 11 85 6f c1 02 " +
                "13 5f 5f 63 6f 6e 73 75 6d 65 72 5f 6f 66 66 73 " +
                "65 74 73 02 00 00 00 15 00 00 00 03 00 00 00 00 " +
                "13 36 67 47 00 00 00 03 00 00 00 00 00 00 00 00 " +
                "00 10 00 00 00 00 01 01 00";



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


        RequestHeader header = RequestHeader.parse(byteBuffer);

        System.out.println(header);

        FetchRequest fetchRequest = FetchRequest.parse(byteBuffer, (short) 12);
        System.out.println(fetchRequest);

        // 15:06:39.413791
        // 15:06:39.821381
        // 15:06:40.016548
        // 15:06:40.093615
        // 15:06:40.112072
        // 15:06:40.223661
        // 15:06:40.415302
        // 15:06:40.820092
        // 15:06:40.827106
        // 15:06:41.853666
    }
}
