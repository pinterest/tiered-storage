package com.pinterest.kafka.tieredstorage.uploader.management;

import com.pinterest.kafka.tieredstorage.common.SegmentUtils;
import com.pinterest.kafka.tieredstorage.common.Utils;
import com.pinterest.kafka.tieredstorage.common.discovery.StorageServiceEndpointProvider;
import com.pinterest.kafka.tieredstorage.common.discovery.s3.MockS3StorageServiceEndpointProvider;
import com.pinterest.kafka.tieredstorage.common.metadata.TimeIndex;
import com.pinterest.kafka.tieredstorage.common.metadata.TopicPartitionMetadata;
import com.pinterest.kafka.tieredstorage.common.metadata.TopicPartitionMetadataUtil;
import com.pinterest.kafka.tieredstorage.common.metrics.MetricRegistryManager;
import com.pinterest.kafka.tieredstorage.uploader.KafkaEnvironmentProvider;
import com.pinterest.kafka.tieredstorage.uploader.SegmentUploaderConfiguration;
import com.pinterest.kafka.tieredstorage.uploader.TestBase;
import com.pinterest.kafka.tieredstorage.uploader.UploaderMetrics;
import com.pinterest.kafka.tieredstorage.uploader.leadership.LeadershipWatcher;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Paths;
import java.util.Collections;
import java.util.HashSet;
import java.util.Optional;
import java.util.Set;

import static com.pinterest.kafka.tieredstorage.uploader.TestBase.TEST_CLUSTER;
import static com.pinterest.kafka.tieredstorage.uploader.TestBase.TEST_TOPIC_A;
import static com.pinterest.kafka.tieredstorage.uploader.TestBase.createTestEnvironmentProvider;
import static com.pinterest.kafka.tieredstorage.uploader.TestBase.getSegmentUploaderConfiguration;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.when;

public class TestSegmentManager {
    private static final File DIRECTORY = new File("/tmp/tiered-storage");
    private SegmentManager mockManager;
    private MockS3StorageServiceEndpointProvider endpointProvider;
    private KafkaEnvironmentProvider environmentProvider;

    @BeforeEach
    public void setup() throws Exception {

        // environment provider setup
        environmentProvider = createTestEnvironmentProvider("sampleZkConnect", "sampleLogDir");
        environmentProvider.load();

        // endpoint provider setup
        endpointProvider = new MockS3StorageServiceEndpointProvider();
        endpointProvider.initialize(TEST_CLUSTER);

        TestBase.deleteDirectory(DIRECTORY.toPath());
        Files.createDirectories(DIRECTORY.toPath());
    }

    @AfterEach
    public void tearDown() throws IOException {
        TestBase.deleteDirectory(DIRECTORY.toPath());
    }

    /**
     * Test that garbage collection works as expected.
     * @throws IOException
     */
    @Test
    public void testGarbageCollection() throws IOException {
        LeadershipWatcher leadershipWatcher = Mockito.mock(LeadershipWatcher.class);
        TopicPartition tp = new TopicPartition(TEST_TOPIC_A, 0);
        when(leadershipWatcher.getLeadingPartitions()).thenReturn(Collections.singleton(tp));

        mockManager = new MockSegmentManager(getSegmentUploaderConfiguration(TEST_CLUSTER), environmentProvider, endpointProvider, leadershipWatcher);
        Files.createDirectories(Paths.get(DIRECTORY.getPath(), tp.toString()));

        // write mock metadata
        TopicPartitionMetadata metadata = new TopicPartitionMetadata(tp);   // retention is 3600 seconds (1 hour)
        TimeIndex timeIndex = new TimeIndex(TimeIndex.TimeIndexType.TOPIC_PARTITION);
        timeIndex.insertEntry(new TimeIndex.TimeIndexEntry(System.currentTimeMillis() - 7200 * 1000, 100, 0L)); // 2 hours ago
        timeIndex.insertEntry(new TimeIndex.TimeIndexEntry(System.currentTimeMillis() - 7200 * 1000, 100, 100L));   // 2 hours ago
        timeIndex.insertEntry(new TimeIndex.TimeIndexEntry(System.currentTimeMillis() - 5400 * 1000, 100, 200L));   // 1.5 hours ago
        timeIndex.insertEntry(new TimeIndex.TimeIndexEntry(System.currentTimeMillis() - 1800 * 1000, 100, 300L)); // 0.5 hours ago
        timeIndex.insertEntry(new TimeIndex.TimeIndexEntry(System.currentTimeMillis(), 100, 400L)); // now
        metadata.updateMetadata(TopicPartitionMetadata.TIMEINDEX_KEY, timeIndex);
        mockManager.writeMetadataToStorage(metadata);

        // write mock data
        Set<Long> offsets = Set.of(0L, 100L, 200L, 300L, 400L, 500L);
        for (long offset : offsets) {
            // write empty segments
            Files.write(Paths.get(DIRECTORY.getPath(), tp.toString(), String.format("%020d", offset) + SegmentUtils.getFileTypeSuffix(SegmentUtils.SegmentFileType.LOG)), "".getBytes(StandardCharsets.UTF_8));
            Files.write(Paths.get(DIRECTORY.getPath(), tp.toString(), String.format("%020d", offset) + SegmentUtils.getFileTypeSuffix(SegmentUtils.SegmentFileType.TIMEINDEX)), "".getBytes(StandardCharsets.UTF_8));
            Files.write(Paths.get(DIRECTORY.getPath(), tp.toString(), String.format("%020d", offset) + SegmentUtils.getFileTypeSuffix(SegmentUtils.SegmentFileType.INDEX)), "".getBytes(StandardCharsets.UTF_8));
        }
        Files.write(Paths.get(DIRECTORY.getPath(), tp.toString(), "offset.wm"), "".getBytes(StandardCharsets.UTF_8));

        File[] files = Paths.get(DIRECTORY.getPath(), tp.toString()).toFile().listFiles();
        assertEquals(offsets.size() * 3 + 2, files.length);

        // run cycle
        mockManager.runGarbageCollection();

        // check new metadata
        TopicPartitionMetadata newMetadata = mockManager.getTopicPartitionMetadataFromStorage(tp);
        assertEquals(tp, newMetadata.getTopicPartition());
        assertEquals(2, newMetadata.getTimeIndex().size());
        assertFalse(newMetadata.getTimeIndex().getEntriesCopy().stream().anyMatch(e -> e.getBaseOffset() == 0L));
        assertFalse(newMetadata.getTimeIndex().getEntriesCopy().stream().anyMatch(e -> e.getBaseOffset() == 100L));
        assertFalse(newMetadata.getTimeIndex().getEntriesCopy().stream().anyMatch(e -> e.getBaseOffset() == 200L));
        assertTrue(newMetadata.getTimeIndex().getEntriesCopy().stream().anyMatch(e -> e.getBaseOffset() == 300L));
        assertTrue(newMetadata.getTimeIndex().getEntriesCopy().stream().anyMatch(e -> e.getBaseOffset() == 400L));

        // check segments
        Set<File> filesAfterGc = Set.of(Paths.get(DIRECTORY.getPath(), tp.toString()).toFile().listFiles());
        assertEquals(3 * 3 + 2, filesAfterGc.size());
        assertTrue(filesAfterGc.stream().anyMatch(f -> f.getName().equals("offset.wm")));
        assertTrue(filesAfterGc.stream().anyMatch(f -> f.getName().equals("_metadata")));
        assertTrue(filesAfterGc.stream().anyMatch(f -> f.getName().equals(String.format("%020d", 300L) + SegmentUtils.getFileTypeSuffix(SegmentUtils.SegmentFileType.LOG))));
        assertTrue(filesAfterGc.stream().anyMatch(f -> f.getName().equals(String.format("%020d", 300L) + SegmentUtils.getFileTypeSuffix(SegmentUtils.SegmentFileType.INDEX))));
        assertTrue(filesAfterGc.stream().anyMatch(f -> f.getName().equals(String.format("%020d", 300L) + SegmentUtils.getFileTypeSuffix(SegmentUtils.SegmentFileType.TIMEINDEX))));
        assertTrue(filesAfterGc.stream().anyMatch(f -> f.getName().equals(String.format("%020d", 400L) + SegmentUtils.getFileTypeSuffix(SegmentUtils.SegmentFileType.LOG))));
        assertTrue(filesAfterGc.stream().anyMatch(f -> f.getName().equals(String.format("%020d", 400L) + SegmentUtils.getFileTypeSuffix(SegmentUtils.SegmentFileType.INDEX))));
        assertTrue(filesAfterGc.stream().anyMatch(f -> f.getName().equals(String.format("%020d", 400L) + SegmentUtils.getFileTypeSuffix(SegmentUtils.SegmentFileType.TIMEINDEX))));
        assertTrue(filesAfterGc.stream().anyMatch(f -> f.getName().equals(String.format("%020d", 500L) + SegmentUtils.getFileTypeSuffix(SegmentUtils.SegmentFileType.LOG))));
        assertTrue(filesAfterGc.stream().anyMatch(f -> f.getName().equals(String.format("%020d", 500L) + SegmentUtils.getFileTypeSuffix(SegmentUtils.SegmentFileType.INDEX))));
        assertTrue(filesAfterGc.stream().anyMatch(f -> f.getName().equals(String.format("%020d", 500L) + SegmentUtils.getFileTypeSuffix(SegmentUtils.SegmentFileType.TIMEINDEX))));

        assertFalse(TopicPartitionMetadataUtil.isLocked(tp));
    }

    @Test
    void testNoMetadataFileDoesNotPerformGc() throws IOException {
        LeadershipWatcher leadershipWatcher = Mockito.mock(LeadershipWatcher.class);
        TopicPartition tp = new TopicPartition(TEST_TOPIC_A, 0);
        when(leadershipWatcher.getLeadingPartitions()).thenReturn(Collections.singleton(tp));

        mockManager = new MockSegmentManager(getSegmentUploaderConfiguration(TEST_CLUSTER), environmentProvider, endpointProvider, leadershipWatcher);
        Files.createDirectories(Paths.get(DIRECTORY.getPath(), tp.toString()));

        // write mock data
        Set<Long> offsets = Set.of(0L, 100L, 200L, 300L, 400L, 500L);
        for (long offset : offsets) {
            // write empty segments
            Files.write(Paths.get(DIRECTORY.getPath(), tp.toString(), String.format("%020d", offset) + SegmentUtils.getFileTypeSuffix(SegmentUtils.SegmentFileType.LOG)), "".getBytes(StandardCharsets.UTF_8));
            Files.write(Paths.get(DIRECTORY.getPath(), tp.toString(), String.format("%020d", offset) + SegmentUtils.getFileTypeSuffix(SegmentUtils.SegmentFileType.TIMEINDEX)), "".getBytes(StandardCharsets.UTF_8));
            Files.write(Paths.get(DIRECTORY.getPath(), tp.toString(), String.format("%020d", offset) + SegmentUtils.getFileTypeSuffix(SegmentUtils.SegmentFileType.INDEX)), "".getBytes(StandardCharsets.UTF_8));
        }
        Files.write(Paths.get(DIRECTORY.getPath(), tp.toString(), "offset.wm"), "".getBytes(StandardCharsets.UTF_8));

        File[] files = Paths.get(DIRECTORY.getPath(), tp.toString()).toFile().listFiles();
        assertEquals(offsets.size() * 3 + 1, files.length);

        // run cycle
        mockManager.runGarbageCollection();

        // check no new metadata was written
        TopicPartitionMetadata newMetadata = mockManager.getTopicPartitionMetadataFromStorage(tp);
        assertNull(newMetadata);

        Set<File> filesAfterGc = Set.of(Paths.get(DIRECTORY.getPath(), tp.toString()).toFile().listFiles());
        assertEquals(offsets.size() * 3 + 1, filesAfterGc.size());
        assertFalse(filesAfterGc.stream().anyMatch(f -> f.getName().equals("_metadata")));

        assertFalse(TopicPartitionMetadataUtil.isLocked(tp));
    }

    /**
     * Test that no expired segments are deleted when there are no expired entries in the time index.
     * @throws IOException
     */
    @Test
    void testNoExpiredSegments() throws IOException {
        LeadershipWatcher leadershipWatcher = Mockito.mock(LeadershipWatcher.class);
        TopicPartition tp = new TopicPartition(TEST_TOPIC_A, 0);
        when(leadershipWatcher.getLeadingPartitions()).thenReturn(Collections.singleton(tp));

        mockManager = new MockSegmentManager(getSegmentUploaderConfiguration(TEST_CLUSTER), environmentProvider, endpointProvider, leadershipWatcher);
        Files.createDirectories(Paths.get(DIRECTORY.getPath(), tp.toString()));

        // write mock metadata
        TopicPartitionMetadata metadata = new TopicPartitionMetadata(tp);   // retention is 3600 seconds (1 hour)
        TimeIndex timeIndex = new TimeIndex(TimeIndex.TimeIndexType.TOPIC_PARTITION);
        timeIndex.insertEntry(new TimeIndex.TimeIndexEntry(System.currentTimeMillis(), 100, 0L));
        timeIndex.insertEntry(new TimeIndex.TimeIndexEntry(System.currentTimeMillis(), 100, 100L));
        timeIndex.insertEntry(new TimeIndex.TimeIndexEntry(System.currentTimeMillis(), 100, 200L));
        timeIndex.insertEntry(new TimeIndex.TimeIndexEntry(System.currentTimeMillis(), 100, 300L));
        timeIndex.insertEntry(new TimeIndex.TimeIndexEntry(System.currentTimeMillis(), 100, 400L));
        metadata.updateMetadata(TopicPartitionMetadata.TIMEINDEX_KEY, timeIndex);
        mockManager.writeMetadataToStorage(metadata);

        // write mock data
        Set<Long> offsets = Set.of(0L, 100L, 200L, 300L, 400L, 500L);
        for (long offset : offsets) {
            // write empty segments
            Files.write(Paths.get(DIRECTORY.getPath(), tp.toString(), String.format("%020d", offset) + SegmentUtils.getFileTypeSuffix(SegmentUtils.SegmentFileType.LOG)), "".getBytes(StandardCharsets.UTF_8));
            Files.write(Paths.get(DIRECTORY.getPath(), tp.toString(), String.format("%020d", offset) + SegmentUtils.getFileTypeSuffix(SegmentUtils.SegmentFileType.TIMEINDEX)), "".getBytes(StandardCharsets.UTF_8));
            Files.write(Paths.get(DIRECTORY.getPath(), tp.toString(), String.format("%020d", offset) + SegmentUtils.getFileTypeSuffix(SegmentUtils.SegmentFileType.INDEX)), "".getBytes(StandardCharsets.UTF_8));
        }
        Files.write(Paths.get(DIRECTORY.getPath(), tp.toString(), "offset.wm"), "".getBytes(StandardCharsets.UTF_8));

        File[] files = Paths.get(DIRECTORY.getPath(), tp.toString()).toFile().listFiles();
        assertEquals(offsets.size() * 3 + 2, files.length);

        // run cycle
        mockManager.runGarbageCollection();

        // check metadata is same as before
        TopicPartitionMetadata newMetadata = mockManager.getTopicPartitionMetadataFromStorage(tp);
        assertEquals(metadata, newMetadata);

        // check segments were not deleted
        File[] newFiles = Paths.get(DIRECTORY.getPath(), tp.toString()).toFile().listFiles();
        assertEquals(offsets.size() * 3 + 2, newFiles.length);

        assertFalse(TopicPartitionMetadataUtil.isLocked(tp));
    }

    /**
     * Test that no expired segments are deleted when the metadata update fails.
     * @throws IOException
     */
    @Test
    void testMetadataUpdateFailureSkipsSegmentDeletion() throws IOException {
        LeadershipWatcher leadershipWatcher = Mockito.mock(LeadershipWatcher.class);
        TopicPartition tp = new TopicPartition(TEST_TOPIC_A, 0);
        when(leadershipWatcher.getLeadingPartitions()).thenReturn(Collections.singleton(tp));

        SegmentUploaderConfiguration config = getSegmentUploaderConfiguration(TEST_CLUSTER);

        // Use a mock that fails metadata updates
        mockManager = new MockSegmentManagerWithFailingMetadataUpdate(config, environmentProvider, endpointProvider, leadershipWatcher);
        Files.createDirectories(Paths.get(DIRECTORY.getPath(), tp.toString()));

        // write mock metadata with expired entries
        TopicPartitionMetadata metadata = new TopicPartitionMetadata(tp);   // retention is 3600 seconds (1 hour)
        TimeIndex timeIndex = new TimeIndex(TimeIndex.TimeIndexType.TOPIC_PARTITION);
        timeIndex.insertEntry(new TimeIndex.TimeIndexEntry(System.currentTimeMillis() - 7200 * 1000, 100, 0L)); // 2 hours ago (expired)
        timeIndex.insertEntry(new TimeIndex.TimeIndexEntry(System.currentTimeMillis() - 5400 * 1000, 100, 100L)); // 1.5 hours ago (expired)
        timeIndex.insertEntry(new TimeIndex.TimeIndexEntry(System.currentTimeMillis() - 1800 * 1000, 100, 200L)); // 0.5 hours ago (not expired)
        metadata.updateMetadata(TopicPartitionMetadata.TIMEINDEX_KEY, timeIndex);

        writeMetadataToLocalFile(metadata); // write actual metadata to local file

        // write mock segments that would normally be deleted
        Set<Long> offsets = Set.of(0L, 100L, 200L);
        for (long offset : offsets) {
            Files.write(Paths.get(DIRECTORY.getPath(), tp.toString(), String.format("%020d", offset) + SegmentUtils.getFileTypeSuffix(SegmentUtils.SegmentFileType.LOG)), "".getBytes(StandardCharsets.UTF_8));
            Files.write(Paths.get(DIRECTORY.getPath(), tp.toString(), String.format("%020d", offset) + SegmentUtils.getFileTypeSuffix(SegmentUtils.SegmentFileType.TIMEINDEX)), "".getBytes(StandardCharsets.UTF_8));
            Files.write(Paths.get(DIRECTORY.getPath(), tp.toString(), String.format("%020d", offset) + SegmentUtils.getFileTypeSuffix(SegmentUtils.SegmentFileType.INDEX)), "".getBytes(StandardCharsets.UTF_8));
        }

        int initialFileCount = Paths.get(DIRECTORY.getPath(), tp.toString()).toFile().listFiles().length;

        // run garbage collection - should not delete segments due to metadata update failure
        mockManager.runGarbageCollection();

        // verify segments were NOT deleted
        int finalFileCount = Paths.get(DIRECTORY.getPath(), tp.toString()).toFile().listFiles().length;
        assertEquals(initialFileCount, finalFileCount);

        assertFalse(TopicPartitionMetadataUtil.isLocked(tp));
    }

    /**
     * Test that a failure while reporting the retention metric does not stop garbage collection. An exception escaping
     * {@link SegmentManager#runGarbageCollection()} would also cancel all future scheduled cycles.
     * @throws IOException
     */
    @Test
    void testRetentionReportingFailureDoesNotStopGc() throws IOException {
        LeadershipWatcher leadershipWatcher = Mockito.mock(LeadershipWatcher.class);
        TopicPartition tp = new TopicPartition(TEST_TOPIC_A, 0);
        when(leadershipWatcher.getLeadingPartitions()).thenReturn(Collections.singleton(tp));

        // the retention reporting path starts by asking whether the topic is uploaded; make that fail
        SegmentUploaderConfiguration config = Mockito.spy(getSegmentUploaderConfiguration(TEST_CLUSTER));
        Mockito.doThrow(new RuntimeException("simulated reporting failure")).when(config).shouldWatchTopic(Mockito.anyString());

        mockManager = new MockSegmentManager(config, environmentProvider, endpointProvider, leadershipWatcher);
        Files.createDirectories(Paths.get(DIRECTORY.getPath(), tp.toString()));

        TopicPartitionMetadata metadata = new TopicPartitionMetadata(tp);   // retention is 3600 seconds (1 hour)
        TimeIndex timeIndex = new TimeIndex(TimeIndex.TimeIndexType.TOPIC_PARTITION);
        timeIndex.insertEntry(new TimeIndex.TimeIndexEntry(System.currentTimeMillis() - 7200 * 1000, 100, 0L));   // 2 hours ago (expired)
        timeIndex.insertEntry(new TimeIndex.TimeIndexEntry(System.currentTimeMillis() - 5400 * 1000, 100, 100L)); // 1.5 hours ago (expired)
        timeIndex.insertEntry(new TimeIndex.TimeIndexEntry(System.currentTimeMillis() - 1800 * 1000, 100, 200L)); // 0.5 hours ago (not expired)
        metadata.updateMetadata(TopicPartitionMetadata.TIMEINDEX_KEY, timeIndex);
        mockManager.writeMetadataToStorage(metadata);

        for (long offset : Set.of(0L, 100L, 200L)) {
            for (SegmentUtils.SegmentFileType type : new SegmentUtils.SegmentFileType[]{SegmentUtils.SegmentFileType.LOG, SegmentUtils.SegmentFileType.TIMEINDEX, SegmentUtils.SegmentFileType.INDEX}) {
                Files.write(Paths.get(DIRECTORY.getPath(), tp.toString(), String.format("%020d", offset) + SegmentUtils.getFileTypeSuffix(type)), "".getBytes(StandardCharsets.UTF_8));
            }
        }

        mockManager.runGarbageCollection();   // must not throw

        Mockito.verify(config).shouldWatchTopic(TEST_TOPIC_A);   // the failing path was actually taken
        // expired segments were still deleted, and the unexpired one kept
        Set<String> remaining = new HashSet<>();
        for (File file : Paths.get(DIRECTORY.getPath(), tp.toString()).toFile().listFiles()) {
            remaining.add(file.getName());
        }
        assertFalse(remaining.contains(String.format("%020d", 0L) + SegmentUtils.getFileTypeSuffix(SegmentUtils.SegmentFileType.LOG)));
        assertFalse(remaining.contains(String.format("%020d", 100L) + SegmentUtils.getFileTypeSuffix(SegmentUtils.SegmentFileType.LOG)));
        assertTrue(remaining.contains(String.format("%020d", 200L) + SegmentUtils.getFileTypeSuffix(SegmentUtils.SegmentFileType.LOG)));
        assertFalse(TopicPartitionMetadataUtil.isLocked(tp));
    }

    /**
     * Test that the retention metric is reported once per topic per cycle, however many of the topic's partitions are led,
     * and that each report carries the topic's effective retention in seconds and the cluster and broker tags.
     * @throws IOException
     */
    @Test
    void testRetentionIsReportedOncePerTopicPerCycle() throws IOException {
        LeadershipWatcher leadershipWatcher = Mockito.mock(LeadershipWatcher.class);
        String otherTopic = "test_topic_b";
        Set<TopicPartition> partitions = Set.of(
                new TopicPartition(TEST_TOPIC_A, 0), new TopicPartition(TEST_TOPIC_A, 1), new TopicPartition(TEST_TOPIC_A, 2),
                new TopicPartition(otherTopic, 0));
        when(leadershipWatcher.getLeadingPartitions()).thenReturn(partitions);

        SegmentUploaderConfiguration config = getSegmentUploaderConfiguration(TEST_CLUSTER);
        mockManager = new MockSegmentManager(config, environmentProvider, endpointProvider, leadershipWatcher);

        // The metrics reporter is a no-op in tests, so capture the calls made to the metric registry manager instead.
        MetricRegistryManager metricRegistryManager = Mockito.mock(MetricRegistryManager.class);
        try (MockedStatic<MetricRegistryManager> mockedRegistry = Mockito.mockStatic(MetricRegistryManager.class)) {
            mockedRegistry.when(() -> MetricRegistryManager.getInstance(Mockito.any())).thenReturn(metricRegistryManager);

            mockManager.runGarbageCollection();
        }

        // retention comes from the per-topic settings in the test configuration: 3600s for test_topic_a, 43200s for test_topic_b
        String clusterTag = "cluster=" + environmentProvider.clusterId();
        String brokerTag = "broker=" + environmentProvider.brokerId();
        Mockito.verify(metricRegistryManager, Mockito.times(1)).updateCounter(
                eq(TEST_TOPIC_A), isNull(), eq(UploaderMetrics.SEGMENT_MANAGER_GC_RETENTION_SECONDS_METRIC), eq(3600L), eq(clusterTag), eq(brokerTag));
        Mockito.verify(metricRegistryManager, Mockito.times(1)).updateCounter(
                eq(otherTopic), isNull(), eq(UploaderMetrics.SEGMENT_MANAGER_GC_RETENTION_SECONDS_METRIC), eq(43200L), eq(clusterTag), eq(brokerTag));
    }

    private static class MockSegmentManager extends SegmentManager {

        public MockSegmentManager(SegmentUploaderConfiguration config, KafkaEnvironmentProvider environmentProvider, StorageServiceEndpointProvider endpointProvider, LeadershipWatcher leadershipWatcher) {
            super(config, environmentProvider, endpointProvider, leadershipWatcher);
        }

        @Override
        public void initialize() {
        }

        @Override
        public TopicPartitionMetadata getTopicPartitionMetadataFromStorage(TopicPartition topicPartition) throws IOException {
            try {
                byte[] content = Files.readAllBytes(Paths.get(DIRECTORY.getPath(), topicPartition.toString(), TopicPartitionMetadata.FILENAME));
                String jsonString = new String(content);
                return TopicPartitionMetadata.loadFromJson(jsonString);
            } catch (NoSuchFileException e) {
                return null;
            }
        }

        @Override
        public boolean writeMetadataToStorage(TopicPartitionMetadata tpMetadata) {
            return writeMetadataToLocalFile(tpMetadata);
        }

        @Override
        public Set<Long> deleteSegmentsBeforeBaseOffsetInclusive(TopicPartition topicPartition, long baseOffset) {
            File[] files = Paths.get(DIRECTORY.getPath(), topicPartition.toString()).toFile().listFiles();
            if (files == null) {
                throw new RuntimeException("No files found");
            }
            Set<Long> offsetsDeleted = new HashSet<>();
            for (File file : files) {
                Optional<Long> offset = Utils.getBaseOffsetFromFilename(file.getName());
                if (offset.isPresent() && offset.get() <= baseOffset) {
                    if (file.delete()) {
                        offsetsDeleted.add(offset.get());
                    }
                }
            }
            return offsetsDeleted;
        }
    }

    private static boolean writeMetadataToLocalFile(TopicPartitionMetadata tpMetadata) {
        String jsonString = tpMetadata.getAsJsonString();
        try {
            Files.createDirectories(Paths.get(DIRECTORY.getPath(), tpMetadata.getTopicPartition().toString()));
            Files.write(Paths.get(DIRECTORY.getPath(), tpMetadata.getTopicPartition().toString(), TopicPartitionMetadata.FILENAME), jsonString.getBytes(StandardCharsets.UTF_8));
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
        return true;
    }

    private static class MockSegmentManagerWithFailingMetadataUpdate extends MockSegmentManager {

        public MockSegmentManagerWithFailingMetadataUpdate(SegmentUploaderConfiguration config, KafkaEnvironmentProvider environmentProvider, StorageServiceEndpointProvider endpointProvider, LeadershipWatcher leadershipWatcher) {
            super(config, environmentProvider, endpointProvider, leadershipWatcher);
        }

        @Override
        public boolean writeMetadataToStorage(TopicPartitionMetadata tpMetadata) {
            // Simulate metadata update failure
            return false;
        }
    }

}
