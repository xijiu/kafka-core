package kafka.test;

import kafka.rebalance.SourceAndTargetOffsetStore;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.TreeMap;

public class SourceAndTargetOffsetStoreTest {

    @Test
    public void normalTest() {
        TreeMap<Long, Long> offsetHashMap = resetMap();
        long logStartOffset = 1L;
        SourceAndTargetOffsetStore.clearUselessElements(offsetHashMap, logStartOffset);
        System.out.println(offsetHashMap);
        Assertions.assertEquals(2, offsetHashMap.size());
        Assertions.assertTrue(offsetHashMap.containsKey(10L));
        Assertions.assertTrue(offsetHashMap.containsKey(90L));

        offsetHashMap = resetMap();
        logStartOffset = 135L;
        SourceAndTargetOffsetStore.clearUselessElements(offsetHashMap, logStartOffset);
        System.out.println(offsetHashMap);
        Assertions.assertEquals(2, offsetHashMap.size());
        Assertions.assertTrue(offsetHashMap.containsKey(35L));
        Assertions.assertFalse(offsetHashMap.containsKey(80L));
        Assertions.assertTrue(offsetHashMap.containsKey(90L));
    }

    private TreeMap<Long, Long> resetMap() {
        TreeMap<Long, Long> offsetHashMap = new TreeMap<>();
        offsetHashMap.put(10L, 110L);
        offsetHashMap.put(20L, 120L);
        offsetHashMap.put(40L, 140L);
        offsetHashMap.put(80L, 180L);
        offsetHashMap.put(90L, 190L);
        return offsetHashMap;
    }

    @Test
    public void diffTest1() {
        TreeMap<Long, Long> offsetHashMap = new TreeMap<>();
        offsetHashMap.put(10L, 110L);
        offsetHashMap.put(20L, 120L);
        offsetHashMap.put(40L, 141L);
        offsetHashMap.put(80L, 181L);
        offsetHashMap.put(90L, 191L);

        long logStartOffset = 1L;
        SourceAndTargetOffsetStore.clearUselessElements(offsetHashMap, logStartOffset);
        System.out.println(offsetHashMap);
        Assertions.assertEquals(4, offsetHashMap.size());
        Assertions.assertFalse(offsetHashMap.containsKey(80L));
        Assertions.assertTrue(offsetHashMap.containsKey(10L));
        Assertions.assertTrue(offsetHashMap.containsKey(20L));
        Assertions.assertTrue(offsetHashMap.containsKey(40L));
        Assertions.assertTrue(offsetHashMap.containsKey(90L));
    }

    @Test
    public void diffTest2() {
        TreeMap<Long, Long> offsetHashMap = new TreeMap<>();
        offsetHashMap.put(10L, 110L);
        offsetHashMap.put(20L, 120L);
        offsetHashMap.put(40L, 141L);
        offsetHashMap.put(80L, 182L);
        offsetHashMap.put(90L, 192L);

        long logStartOffset = 1L;
        SourceAndTargetOffsetStore.clearUselessElements(offsetHashMap, logStartOffset);
        System.out.println(offsetHashMap);
        Assertions.assertEquals(5, offsetHashMap.size());
        Assertions.assertTrue(offsetHashMap.containsKey(10L));
        Assertions.assertTrue(offsetHashMap.containsKey(20L));
        Assertions.assertTrue(offsetHashMap.containsKey(40L));
        Assertions.assertTrue(offsetHashMap.containsKey(80L));
        Assertions.assertTrue(offsetHashMap.containsKey(90L));
    }

    @Test
    public void diffTest3() {
        TreeMap<Long, Long> offsetHashMap = new TreeMap<>();
        offsetHashMap.put(10L, 110L);
        offsetHashMap.put(20L, 120L);
        offsetHashMap.put(40L, 141L);
        offsetHashMap.put(80L, 182L);
        offsetHashMap.put(90L, 192L);

        long logStartOffset = 135L;
        SourceAndTargetOffsetStore.clearUselessElements(offsetHashMap, logStartOffset);
        System.out.println(offsetHashMap);
        Assertions.assertEquals(4, offsetHashMap.size());
        Assertions.assertFalse(offsetHashMap.containsKey(10L));
        Assertions.assertFalse(offsetHashMap.containsKey(20L));
        Assertions.assertTrue(offsetHashMap.containsKey(35L));
        Assertions.assertTrue(offsetHashMap.containsKey(40L));
        Assertions.assertTrue(offsetHashMap.containsKey(80L));
        Assertions.assertTrue(offsetHashMap.containsKey(90L));
    }
}
