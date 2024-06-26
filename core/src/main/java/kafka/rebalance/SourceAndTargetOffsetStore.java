package kafka.rebalance;

import org.apache.kafka.common.utils.Utils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

public class SourceAndTargetOffsetStore {
    private static final Logger log = LoggerFactory.getLogger(SourceAndTargetOffsetStore.class);

    public static String sourceTargetOffsetMappingFilename = "source-target-offset-mapping";
    public static String sourceTargetOffsetMappingFilenameTmp = "source-target-offset-mapping.tmp";

    public static void executeGlobalStore(long logStartOffset, File dirFile) {
        File file = new File(dirFile, sourceTargetOffsetMappingFilename);
        File tmpFile = new File(dirFile, sourceTargetOffsetMappingFilenameTmp);

        try {
            TreeMap<Long, Long> offsetHashMap = readCurrentFile(file);
            clearUselessElements(offsetHashMap, logStartOffset);
            replaceFileContent(file, tmpFile, offsetHashMap);
        } catch (IOException e) {
            log.error("execute global store error, logStartOffset {}, dirFile {}", logStartOffset, dirFile);
            throw new RuntimeException(e);
        }
    }

    private static void replaceFileContent(File file, File tmpFile, TreeMap<Long, Long> offsetHashMap) throws IOException {
        try (FileChannel tmpFileChannel = createFileChannel(tmpFile, true)) {
            ByteBuffer byteBuffer = ByteBuffer.allocate(offsetHashMap.size() * 16);
            for (Map.Entry<Long, Long> entry : offsetHashMap.entrySet()) {
                byteBuffer.putLong(entry.getKey());
                byteBuffer.putLong(entry.getValue());
            }
            byteBuffer.flip();
            while (byteBuffer.remaining() > 0) {
                tmpFileChannel.write(byteBuffer);
            }
            Utils.atomicMoveWithFallback(tmpFile.toPath(), file.toPath());
        }

    }

    /**
     *  删除无用位点
     */
    public static void clearUselessElements(TreeMap<Long, Long> offsetHashMap, long logStartOffset) {
        System.out.println("for test ::: clearUselessElements origin offsetHashMap is " + offsetHashMap);
        List<Long> sourceOffsetList = new ArrayList<>(offsetHashMap.keySet());
        int totalSize = sourceOffsetList.size();
        if (totalSize <= 3) {
            return;
        }

        // 删除中间状态元素
        deleteMiddleElements(sourceOffsetList, offsetHashMap);
        // 删除过期元素，过期元素是指小于logStartOffset的元素
        deleteExpireElements(offsetHashMap, logStartOffset);
        System.out.println("for test ::: clearUselessElements after offsetHashMap is " + offsetHashMap);

    }

    /**
     * 删除过期元素，假如现在 logStartOffset == 135，而存储的KV对儿为
     * -----------------
     * | 10  |  110     |
     * -----------------
     * | 20  |  120     |
     * -----------------
     * | 30  |  130     |
     * -----------------
     * | 40  |  140     |
     * -----------------
     * | 50  |  150     |
     * -----------------
     *
     * 由此可见，110、120、130均小于135，应该被删除，但如果将其均删除后，135-140之前的位点映射信息将会出现缺失，
     * 因此还需要将135对应的位点补上，正常返回的KV对儿为
     * -----------------
     * | 35  |  135     |
     * -----------------
     * | 40  |  140     |
     * -----------------
     * | 50  |  150     |
     * -----------------
     *
     * @param offsetHashMap 位点map
     * @param logStartOffset    最小位点
     */
    private static void deleteExpireElements(TreeMap<Long, Long> offsetHashMap, long logStartOffset) {
        final long[] sourceOffsetNearby = {-1};
        final long[] targetOffsetNearby = {-1};
        offsetHashMap.entrySet().removeIf(entry -> {
            long sourceOffset = entry.getKey();
            long targetOffset = entry.getValue();
            if (targetOffset < logStartOffset) {
                if (targetOffset > targetOffsetNearby[0]) {
                    targetOffsetNearby[0] = targetOffset;
                    sourceOffsetNearby[0] = sourceOffset;
                }
            }
            return targetOffset < logStartOffset;
        });

        if (targetOffsetNearby[0] > -1) {
            long diff = logStartOffset - targetOffsetNearby[0];
            long sourceOffset = sourceOffsetNearby[0] + diff;
            offsetHashMap.put(sourceOffset, logStartOffset);
        }
    }

    /**
     * 将中间的无用元数删除，例如删除之前数据如下
     * -----------------
     * | 10  |  110     |
     * -----------------
     * | 20  |  120     |
     * -----------------
     * | 30  |  130     |
     * -----------------
     * | 40  |  140     |
     * -----------------
     * | 50  |  150     |
     * -----------------
     *
     * 由于10-50之间，所有的元素的diff均是一样的，因此只需要保留10、50即可，删除无用元素后的数据如下
     * -----------------
     * | 10  |  10     |
     * -----------------
     * | 50  |  50     |
     * -----------------
     *
     * @param sourceOffsetList  source offset的列表
     * @param offsetHashMap map对象
     */
    private static void deleteMiddleElements(List<Long> sourceOffsetList, TreeMap<Long, Long> offsetHashMap) {
        int totalSize = sourceOffsetList.size();
        Set<Long> removeSet = new HashSet<>();
        for (int i = 1; i < totalSize - 1; i++) {
            long sourceOffset1 = sourceOffsetList.get(i - 1);
            long targetOffset1 = offsetHashMap.get(sourceOffset1);

            long sourceOffset2 = sourceOffsetList.get(i);
            long targetOffset2 = offsetHashMap.get(sourceOffset2);

            long sourceOffset3 = sourceOffsetList.get(i + 1);
            long targetOffset3 = offsetHashMap.get(sourceOffset3);

            boolean isUseless = isMiddleUseless(sourceOffset1, targetOffset1, sourceOffset2, targetOffset2, sourceOffset3, targetOffset3);
            if (isUseless) {
                removeSet.add(sourceOffset2);
            }
        }
        // 将中间元素删除
        offsetHashMap.keySet().removeAll(removeSet);
    }

    private static boolean isMiddleUseless(long sourceOffset1, long targetOffset1,
                                           long sourceOffset2, long targetOffset2,
                                           long sourceOffset3, long targetOffset3) {
        long diff1 = targetOffset1 - sourceOffset1;
        long diff2 = targetOffset2 - sourceOffset2;
        long diff3 = targetOffset3 - sourceOffset3;
        return diff1 == diff2 && diff2 == diff3;
    }

    /**
     * 全量读取源文件中的数据
     *
     * @param file
     * @return
     */
    private static TreeMap<Long, Long> readCurrentFile(File file) throws IOException {
        TreeMap<Long, Long> offsetHashMap = new TreeMap<>();
        try (FileChannel fileChannel = createFileChannel(file, false)) {
            fileChannel.position(0);
            ByteBuffer byteBuffer = ByteBuffer.allocate(4096);
            boolean stop = false;
            while (!stop) {
                if (byteBuffer.remaining() == 0) {
                    byteBuffer.clear();
                }
                int readByteNum = fileChannel.read(byteBuffer);
                if (readByteNum == -1) {
                    stop = true;
                } else {
                    byteBuffer.flip();
                    int remainingByteNum = byteBuffer.remaining();
                    if (remainingByteNum % 16 == 0) {
                        while (byteBuffer.remaining() > 0) {
                            long sourceOffset = byteBuffer.getLong();
                            long targetOffset = byteBuffer.getLong();
                            offsetHashMap.put(sourceOffset, targetOffset);
                        }
                    }
                }
            }
        }
        return offsetHashMap;
    }

    private static FileChannel createFileChannel(File tmpFile, boolean deleteExistFile) throws IOException {
        if (deleteExistFile) {
            if (tmpFile.exists()) {
                tmpFile.delete();
                boolean result = tmpFile.createNewFile();
                if (!result) {
                    throw new RuntimeException();
                }
            }
        }
        return FileChannel.open(tmpFile.toPath(), StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
    }

}
