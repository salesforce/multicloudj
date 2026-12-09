package com.salesforce.multicloudj.blob.async.client;

import com.salesforce.multicloudj.blob.async.driver.AsyncBlobStore;
import com.salesforce.multicloudj.blob.driver.BlobIdentifier;
import com.salesforce.multicloudj.blob.driver.BlobInfo;
import com.salesforce.multicloudj.blob.driver.BlobMetadata;
import com.salesforce.multicloudj.blob.driver.ByteArray;
import com.salesforce.multicloudj.blob.driver.CopyRequest;
import com.salesforce.multicloudj.blob.driver.CopyResponse;
import com.salesforce.multicloudj.blob.driver.DirectoryDownloadRequest;
import com.salesforce.multicloudj.blob.driver.DirectoryUploadRequest;
import com.salesforce.multicloudj.blob.driver.DownloadRequest;
import com.salesforce.multicloudj.blob.driver.ListBlobsPageRequest;
import com.salesforce.multicloudj.blob.driver.ListBlobsPageResponse;
import com.salesforce.multicloudj.blob.driver.ListBlobsRequest;
import com.salesforce.multicloudj.blob.driver.MultipartPart;
import com.salesforce.multicloudj.blob.driver.MultipartUpload;
import com.salesforce.multicloudj.blob.driver.MultipartUploadRequest;
import com.salesforce.multicloudj.blob.driver.MultipartUploadResponse;
import com.salesforce.multicloudj.blob.driver.UploadPartResponse;
import com.salesforce.multicloudj.blob.driver.UploadRequest;
import com.salesforce.multicloudj.blob.driver.UploadResponse;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.apache.commons.lang3.StringUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.BenchmarkParams;
import org.openjdk.jmh.infra.Blackhole;
import org.openjdk.jmh.results.format.ResultFormatType;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.openjdk.jmh.runner.options.TimeValue;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * JMH benchmarks for async blob operations via {@link AsyncBucketClient}.
 *
 * <p>Covers single-object upload/download (small/medium/large), write-read-delete lifecycle,
 * multipart upload, metadata, list, listPage, copy, and directory upload/download.
 *
 * <p>Each benchmark method performs exactly one logical operation per invocation so that JMH
 * reports true per-op latency and throughput. Pre-seeded data is used for read-path benchmarks
 * to avoid conflating write cost into read measurements.
 *
 * <p>Most benchmarks use class-level timing (3 warmup x 2s + 5 measurement x 3s) with per-method
 * {@code @Threads}: 4 for light ops, 2 for medium, 1 for large/MPU. The two large-payload
 * benchmarks ({@code benchmarkUploadLarge}, {@code benchmarkDownloadLarge}) and the two large
 * directory benchmarks ({@code benchmarkUploadDirectoryLarge},
 * {@code benchmarkDownloadDirectoryLarge}) override measurement to 5 x 30s because a single
 * operation takes tens of seconds — short iterations would not capture a complete sample.
 *
 * <p>JMH forks the whole trial per method, so each fork runs exactly one {@code @Benchmark}.
 * {@code @Setup} stages only what that method reads (see {@link #stageFor(String)}).
 *
 * <p>The delete benchmarks stage their targets in {@code @Setup(Level.Invocation)} on per-thread
 * nested states, which keeps staging out of the measured region. Other benchmarks set up
 * per-invocation resources inside the benchmark methods themselves.
 */
@BenchmarkMode({Mode.Throughput, Mode.SampleTime})
@OutputTimeUnit(TimeUnit.SECONDS)
@State(Scope.Benchmark)
@Warmup(iterations = 3, time = 2, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 3, timeUnit = TimeUnit.SECONDS)
@Fork(1)
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
public abstract class AbstractAsyncBlobBenchmarkTest {

  private static final Logger logger =
      LoggerFactory.getLogger(AbstractAsyncBlobBenchmarkTest.class);

  protected static final int SMALL_FILE = 1024; // 1KB
  protected static final int MEDIUM_FILE = 1024 * 1024; // 1MB
  protected static final int LARGE_FILE = 10 * 1024 * 1024; // 10MB

  // Sized to keep per-invocation request rate under S3/GCS per-prefix limits.
  protected static final int DIR_SMALL_COUNT = 50;
  protected static final int DIR_MEDIUM_COUNT = 10;
  protected static final int DIR_LARGE_COUNT = 5;

  protected static final int PART_SIZE = 5 * 1024 * 1024;

  // Page size for benchmarkListPage; should be smaller than the number of pre-uploaded small
  // blobs (SMALL_COUNT) so the page is full but a single page suffices per invocation.
  protected static final int LIST_PAGE_MAX_RESULTS = 20;

  // Key prefixes for pre-uploaded benchmark data (used by download/list/listPage/getMetadata).
  protected static final String DOWNLOAD_BLOBS_PREFIX = "bench-download/";
  protected static final String SMALL_BLOBS_PREFIX = DOWNLOAD_BLOBS_PREFIX + "small/";
  protected static final String MEDIUM_BLOBS_PREFIX = DOWNLOAD_BLOBS_PREFIX + "medium/";
  protected static final String LARGE_BLOBS_PREFIX = DOWNLOAD_BLOBS_PREFIX + "large/";

  // Key prefixes for blobs created during the benchmark run (cleaned up at the end).
  protected static final String UPLOAD_SMALL_PREFIX = "bench-upload-small/";
  protected static final String UPLOAD_MEDIUM_PREFIX = "bench-upload-medium/";
  protected static final String UPLOAD_LARGE_PREFIX = "bench-upload-large/";
  protected static final String WRITE_READ_DELETE_PREFIX = "bench-write-read-delete/";
  protected static final String MULTIPART_PREFIX = "bench-multipart/";
  protected static final String COPY_DEST_PREFIX = "bench-copy-dest/";
  protected static final String BULK_DELETE_PREFIX = "bench-bulk-delete/";
  protected static final String DELETE_DIR_PREFIX = "bench-delete-dir/";

  private static final int BULK_DELETE_BATCH = 25;
  private static final int DELETE_DIR_FILE_COUNT = 20;

  // Number of pre-staged download corpus prefixes; matches the highest @Threads value below
  // so each thread reads from a distinct prefix to avoid hot-key effects under concurrent load.
  private static final int DIR_DOWNLOAD_SHARDS = 4;
  private static final long OP_TIMEOUT_SECONDS = 600;

  protected AsyncBucketClient asyncClient;

  protected Path dirTempRoot;
  protected Path dirSmallSource;
  protected Path dirMediumSource;
  protected Path dirLargeSource;

  protected List<String> dirSmallDownloadPrefixes;
  protected List<String> dirMediumDownloadPrefixes;
  protected List<String> dirLargeDownloadPrefixes;

  private final ThreadLocal<String> threadUploadPrefix = new ThreadLocal<>();

  // All per-thread upload prefixes ever assigned, so trial teardown can delete them.
  private final ConcurrentLinkedQueue<String> allUploadPrefixes = new ConcurrentLinkedQueue<>();

  private static final String BENCHMARK_UPLOAD_DIRECTORY_SMALL = "benchmarkUploadDirectorySmall";
  private static final String BENCHMARK_UPLOAD_DIRECTORY_MEDIUM = "benchmarkUploadDirectoryMedium";
  private static final String BENCHMARK_UPLOAD_DIRECTORY_LARGE = "benchmarkUploadDirectoryLarge";
  private static final String BENCHMARK_DOWNLOAD_DIRECTORY_SMALL =
      "benchmarkDownloadDirectorySmall";
  private static final String BENCHMARK_DOWNLOAD_DIRECTORY_MEDIUM =
      "benchmarkDownloadDirectoryMedium";
  private static final String BENCHMARK_DOWNLOAD_DIRECTORY_LARGE =
      "benchmarkDownloadDirectoryLarge";
  private static final String BENCHMARK_DOWNLOAD_SMALL = "benchmarkDownloadSmall";
  private static final String BENCHMARK_DOWNLOAD_MEDIUM = "benchmarkDownloadMedium";
  private static final String BENCHMARK_DOWNLOAD_LARGE = "benchmarkDownloadLarge";
  private static final String BENCHMARK_GET_METADATA = "benchmarkGetMetadata";
  private static final String BENCHMARK_LIST = "benchmarkList";
  private static final String BENCHMARK_LIST_PAGE = "benchmarkListPage";
  private static final String BENCHMARK_COPY = "benchmarkCopy";

  /** Benchmarks that only need the in-memory payloads; {@code @Setup} stages nothing remote. */
  private static final Set<String> WRITE_PATH_BENCHMARKS = Set.of(
      "benchmarkUploadSmall", "benchmarkUploadMedium", "benchmarkUploadLarge",
      "benchmarkWriteReadDelete", "benchmarkMultipartUpload", "benchmarkBulkDelete",
      "benchmarkDeleteDirectory");

  // Single-object benchmark state
  private static final int SMALL_COUNT = 100;
  private static final int MEDIUM_COUNT = 20;
  private static final int LARGE_COUNT = 5;

  private byte[] smallBlob;
  private byte[] mediumBlob;
  private byte[] largeBlob;
  private List<String> smallKeys;
  private List<String> mediumKeys;
  private List<String> largeKeys;
  private String copySourceKey;

  private final AtomicInteger nextUploadSmallId = new AtomicInteger(0);
  private final AtomicInteger nextUploadMediumId = new AtomicInteger(0);
  private final AtomicInteger nextUploadLargeId = new AtomicInteger(0);
  private final AtomicInteger nextWriteReadDeleteId = new AtomicInteger(0);
  private final AtomicInteger nextMultipartUploadId = new AtomicInteger(0);
  private final AtomicInteger nextCopyId = new AtomicInteger(0);
  private final AtomicInteger nextBulkDeleteId = new AtomicInteger(0);
  private final AtomicInteger nextDeleteDirId = new AtomicInteger(0);

  private String bucketName;
  private Harness harness;

  // JMH cannot inject the abstract benchmark state into a nested state, so the trial setup
  // publishes itself here for per-invocation staging. Each fork runs a single trial.
  private static volatile AbstractAsyncBlobBenchmarkTest activeBenchmark;

  public interface Harness extends AutoCloseable {
    AsyncBlobStore createAsyncBlobStore();
  }

  protected abstract static class BaseHarnessImpl implements Harness {
    private AsyncBlobStore store;

    protected abstract AsyncBlobStore buildStore();

    @Override
    public final AsyncBlobStore createAsyncBlobStore() {
      try {
        store = buildStore();
        return store;
      } catch (Exception e) {
        throw new RuntimeException("Failed to create async blob store", e);
      }
    }

    @Override
    public final void close() {
      if (store != null) {
        try {
          store.close();
        } catch (Exception e) {
          throw new RuntimeException("Failed to close async blob store", e);
        }
      }
    }
  }

  protected abstract Harness createHarness();

  /** Returns provider ID for JMH result file naming, e.g., "aws", "gcp". */
  protected abstract String getProviderId();

  /**
   * Reads a required config value from OS environment first, then from -D system properties.
   * Fails fast with a clear error if neither is set — avoids silent misconfiguration producing
   * garbage benchmark results.
   */
  protected static String requireEnv(String name) {
    String value = System.getenv(name);
    if (StringUtils.isBlank(value)) {
      value = System.getProperty(name);
    }
    if (StringUtils.isBlank(value)) {
      throw new IllegalStateException("Required environment variable not set: " + name);
    }
    return value;
  }

  @Setup(Level.Trial)
  public void setupBenchmark(BenchmarkParams params) {
    logger.info("Creating {} async blob store", getProviderId());
    try {
      harness = createHarness();
      AsyncBlobStore store = harness.createAsyncBlobStore();
      bucketName = store.getBucket();
      asyncClient = new AsyncBucketClient(store);
      cleanupSingleObjectData();
      initPayloads();
      dirTempRoot = Files.createTempDirectory("mcj-async-dir-bench-");
      stageFor(benchmarkMethod(params));
      activeBenchmark = this;
    } catch (IOException e) {
      throw new RuntimeException("Failed to setup async benchmark", e);
    }
  }

  /** Extracts the short {@code @Benchmark} method name from the fully-qualified JMH id. */
  private static String benchmarkMethod(BenchmarkParams params) {
    String fqn = params.getBenchmark();
    return fqn.substring(fqn.lastIndexOf('.') + 1);
  }

  /**
   * Stages only what the active benchmark reads. Fails fast on an unknown method so a new
   * {@code @Benchmark} cannot silently measure against an empty corpus.
   */
  private void stageFor(String method) throws IOException {
    switch (method) {
      case BENCHMARK_UPLOAD_DIRECTORY_SMALL:
        dirSmallSource = createLocalCorpus("small", DIR_SMALL_COUNT, SMALL_FILE);
        break;
      case BENCHMARK_UPLOAD_DIRECTORY_MEDIUM:
        dirMediumSource = createLocalCorpus("medium", DIR_MEDIUM_COUNT, MEDIUM_FILE);
        break;
      case BENCHMARK_UPLOAD_DIRECTORY_LARGE:
        dirLargeSource = createLocalCorpus("large", DIR_LARGE_COUNT, LARGE_FILE);
        break;
      case BENCHMARK_DOWNLOAD_DIRECTORY_SMALL:
        dirSmallDownloadPrefixes = uploadCorpusShards(
            createLocalCorpus("small", DIR_SMALL_COUNT, SMALL_FILE), "small");
        break;
      case BENCHMARK_DOWNLOAD_DIRECTORY_MEDIUM:
        dirMediumDownloadPrefixes = uploadCorpusShards(
            createLocalCorpus("medium", DIR_MEDIUM_COUNT, MEDIUM_FILE), "medium");
        break;
      case BENCHMARK_DOWNLOAD_DIRECTORY_LARGE:
        dirLargeDownloadPrefixes = uploadCorpusShards(
            createLocalCorpus("large", DIR_LARGE_COUNT, LARGE_FILE), "large");
        break;
      case BENCHMARK_DOWNLOAD_SMALL:
      case BENCHMARK_GET_METADATA:
      case BENCHMARK_LIST:
      case BENCHMARK_LIST_PAGE:
        smallKeys = uploadCorpus(SMALL_BLOBS_PREFIX, SMALL_COUNT, smallBlob);
        break;
      case BENCHMARK_DOWNLOAD_MEDIUM:
        mediumKeys = uploadCorpus(MEDIUM_BLOBS_PREFIX, MEDIUM_COUNT, mediumBlob);
        break;
      case BENCHMARK_DOWNLOAD_LARGE:
        largeKeys = uploadCorpus(LARGE_BLOBS_PREFIX, LARGE_COUNT, largeBlob);
        logger.info("Uploaded {} large blobs, verifying existence...", LARGE_COUNT);
        for (String key : largeKeys) {
          asyncClient.getMetadata(key, null).orTimeout(60, TimeUnit.SECONDS).join();
        }
        break;
      case BENCHMARK_COPY:
        copySourceKey = uploadCorpus(SMALL_BLOBS_PREFIX, 1, smallBlob).get(0);
        break;
      default:
        if (!WRITE_PATH_BENCHMARKS.contains(method)) {
          throw new IllegalStateException("No staging defined for benchmark " + method);
        }
        break;
    }
  }

  @TearDown(Level.Trial)
  public void teardownBenchmark() {
    activeBenchmark = null;
    try {
      teardownDirectoryData();
      cleanupSingleObjectData();
    } finally {
      threadUploadPrefix.remove();
      if (harness != null) {
        try {
          harness.close();
        } catch (Exception e) {
          logger.warn("Failed to close {} async blob store", getProviderId(), e);
        }
      }
    }
  }

  @Benchmark
  @Threads(4)
  public void benchmarkUploadDirectorySmall(Blackhole bh) {
    runDirectoryUpload(bh, dirSmallSource);
  }

  @Benchmark
  @Threads(2)
  public void benchmarkUploadDirectoryMedium(Blackhole bh) {
    runDirectoryUpload(bh, dirMediumSource);
  }

  @Benchmark
  @Threads(1)
  @Measurement(iterations = 5, time = 30, timeUnit = TimeUnit.SECONDS)
  public void benchmarkUploadDirectoryLarge(Blackhole bh) {
    runDirectoryUpload(bh, dirLargeSource);
  }

  @Benchmark
  @Threads(4)
  public void benchmarkDownloadDirectorySmall(Blackhole bh) throws IOException {
    runDirectoryDownload(bh, pickRandom(dirSmallDownloadPrefixes));
  }

  @Benchmark
  @Threads(2)
  public void benchmarkDownloadDirectoryMedium(Blackhole bh) throws IOException {
    runDirectoryDownload(bh, pickRandom(dirMediumDownloadPrefixes));
  }

  @Benchmark
  @Threads(1)
  @Measurement(iterations = 5, time = 30, timeUnit = TimeUnit.SECONDS)
  public void benchmarkDownloadDirectoryLarge(Blackhole bh) throws IOException {
    runDirectoryDownload(bh, pickRandom(dirLargeDownloadPrefixes));
  }

  private void runDirectoryUpload(Blackhole bh, Path source) {
    DirectoryUploadRequest req =
        DirectoryUploadRequest.builder()
            .localSourceDirectory(source.toString())
            .prefix(threadUploadPrefix())
            .includeSubFolders(true)
            .build();
    bh.consume(
        asyncClient.uploadDirectory(req).orTimeout(OP_TIMEOUT_SECONDS, TimeUnit.SECONDS).join());
  }

  private void runDirectoryDownload(Blackhole bh, String prefix) throws IOException {
    Path dest = Files.createTempDirectory(dirTempRoot, "download-");
    try {
      DirectoryDownloadRequest req =
          DirectoryDownloadRequest.builder()
              .prefixToDownload(prefix)
              .localDestinationDirectory(dest.toString())
              .build();
      bh.consume(
          asyncClient
              .downloadDirectory(req)
              .orTimeout(OP_TIMEOUT_SECONDS, TimeUnit.SECONDS)
              .join());
    } finally {
      deleteLocalRecursive(dest);
    }
  }

  /** Returns this thread's upload prefix, creating and registering one on first use. */
  private String threadUploadPrefix() {
    String prefix = threadUploadPrefix.get();
    if (prefix == null) {
      prefix = "dir-bench-" + UUID.randomUUID() + "/";
      threadUploadPrefix.set(prefix);
      allUploadPrefixes.add(prefix);
    }
    return prefix;
  }

  private static String pickRandom(List<String> prefixes) {
    return prefixes.get(ThreadLocalRandom.current().nextInt(prefixes.size()));
  }

  private List<String> uploadCorpusShards(Path source, String sizeTag) {
    List<String> prefixes = new ArrayList<>(DIR_DOWNLOAD_SHARDS);
    for (int i = 0; i < DIR_DOWNLOAD_SHARDS; i++) {
      String prefix = "async-dir-bench-corpus-" + sizeTag + "-" + UUID.randomUUID() + "/";
      uploadCorpus(source, prefix);
      prefixes.add(prefix);
    }
    return prefixes;
  }

  private void teardownDirectoryData() {
    List<String> prefixes = new ArrayList<>(allUploadPrefixes);
    for (List<String> shards :
        Arrays.asList(dirSmallDownloadPrefixes, dirMediumDownloadPrefixes,
            dirLargeDownloadPrefixes)) {
      if (shards != null) {
        prefixes.addAll(shards);
      }
    }
    deletePrefixesConcurrently(prefixes);
    allUploadPrefixes.clear();
    deleteLocalRecursive(dirTempRoot);
  }

  private Path createLocalCorpus(String name, int count, int fileSize) throws IOException {
    Path dir = Files.createDirectory(dirTempRoot.resolve(name));
    Random rnd = new Random(42);
    byte[] buf = new byte[fileSize];
    for (int i = 0; i < count; i++) {
      rnd.nextBytes(buf);
      Files.write(dir.resolve("file_" + i + ".dat"), buf);
    }
    return dir;
  }

  private void uploadCorpus(Path source, String prefix) {
    DirectoryUploadRequest req =
        DirectoryUploadRequest.builder()
            .localSourceDirectory(source.toString())
            .prefix(prefix)
            .includeSubFolders(true)
            .build();
    asyncClient.uploadDirectory(req).join();
  }

  /** Best-effort cleanup; prefixes are disjoint, so they are deleted in parallel. */
  private void deletePrefixesConcurrently(List<String> prefixes) {
    if (asyncClient == null) {
      return;
    }
    List<CompletableFuture<Void>> futures = new ArrayList<>(prefixes.size());
    for (String prefix : prefixes) {
      CompletableFuture<Void> delete;
      try {
        delete = asyncClient.deleteDirectory(prefix);
      } catch (RuntimeException e) {
        // The client can throw before returning a future; keep cleaning the other prefixes.
        delete = CompletableFuture.failedFuture(e);
      }
      futures.add(
          delete
              .orTimeout(OP_TIMEOUT_SECONDS, TimeUnit.SECONDS)
              .exceptionally(
                  e -> {
                    logger.warn("Failed to delete benchmark prefix {}", prefix, e);
                    return null;
                  }));
    }
    CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();
  }

  // ─── Single-object benchmark methods ───

  @Benchmark
  @Threads(4)
  public void benchmarkUploadSmall(Blackhole bh) {
    String key = UPLOAD_SMALL_PREFIX + nextUploadSmallId.incrementAndGet() + ".dat";
    UploadRequest request =
        new UploadRequest.Builder().withKey(key).withContentLength(smallBlob.length).build();
    UploadResponse response =
        asyncClient.upload(request, smallBlob)
            .orTimeout(OP_TIMEOUT_SECONDS, TimeUnit.SECONDS).join();
    bh.consume(response.getETag());
  }

  @Benchmark
  @Threads(2)
  public void benchmarkUploadMedium(Blackhole bh) {
    String key = UPLOAD_MEDIUM_PREFIX + nextUploadMediumId.incrementAndGet() + ".dat";
    UploadRequest request =
        new UploadRequest.Builder().withKey(key).withContentLength(mediumBlob.length).build();
    UploadResponse response =
        asyncClient.upload(request, mediumBlob)
            .orTimeout(OP_TIMEOUT_SECONDS, TimeUnit.SECONDS).join();
    bh.consume(response.getETag());
  }

  // 10MB upload needs longer iterations to collect enough samples for stable P99.
  @Benchmark
  @Threads(1)
  @Measurement(iterations = 5, time = 30, timeUnit = TimeUnit.SECONDS)
  public void benchmarkUploadLarge(Blackhole bh) {
    String key = UPLOAD_LARGE_PREFIX + nextUploadLargeId.incrementAndGet() + ".dat";
    UploadRequest request =
        new UploadRequest.Builder().withKey(key).withContentLength(largeBlob.length).build();
    UploadResponse response =
        asyncClient.upload(request, largeBlob)
            .orTimeout(OP_TIMEOUT_SECONDS, TimeUnit.SECONDS).join();
    bh.consume(response.getETag());
  }

  @Benchmark
  @Threads(4)
  public void benchmarkDownloadSmall(Blackhole bh) {
    String key = pickRandom(smallKeys);
    ByteArray byteArray = new ByteArray();
    DownloadRequest request = new DownloadRequest.Builder().withKey(key).build();
    asyncClient.download(request, byteArray)
        .orTimeout(OP_TIMEOUT_SECONDS, TimeUnit.SECONDS).join();
    bh.consume(byteArray.getBytes());
  }

  @Benchmark
  @Threads(2)
  public void benchmarkDownloadMedium(Blackhole bh) {
    String key = pickRandom(mediumKeys);
    ByteArray byteArray = new ByteArray();
    DownloadRequest request = new DownloadRequest.Builder().withKey(key).build();
    asyncClient.download(request, byteArray)
        .orTimeout(OP_TIMEOUT_SECONDS, TimeUnit.SECONDS).join();
    bh.consume(byteArray.getBytes());
  }

  // 10MB download needs longer iterations to collect enough samples for stable P99.
  @Benchmark
  @Threads(1)
  @Measurement(iterations = 5, time = 30, timeUnit = TimeUnit.SECONDS)
  public void benchmarkDownloadLarge(Blackhole bh) {
    String key = pickRandom(largeKeys);
    ByteArray byteArray = new ByteArray();
    DownloadRequest request = new DownloadRequest.Builder().withKey(key).build();
    asyncClient.download(request, byteArray)
        .orTimeout(OP_TIMEOUT_SECONDS, TimeUnit.SECONDS).join();
    bh.consume(byteArray.getBytes());
  }

  @Benchmark
  @Threads(4)
  public void benchmarkWriteReadDelete(Blackhole bh) {
    String key = WRITE_READ_DELETE_PREFIX + nextWriteReadDeleteId.incrementAndGet() + ".dat";
    UploadRequest uploadRequest =
        new UploadRequest.Builder().withKey(key).withContentLength(smallBlob.length).build();
    UploadResponse uploadResponse =
        asyncClient.upload(uploadRequest, smallBlob)
            .orTimeout(OP_TIMEOUT_SECONDS, TimeUnit.SECONDS).join();
    bh.consume(uploadResponse.getETag());

    ByteArray byteArray = new ByteArray();
    DownloadRequest downloadRequest = new DownloadRequest.Builder().withKey(key).build();
    asyncClient.download(downloadRequest, byteArray)
        .orTimeout(OP_TIMEOUT_SECONDS, TimeUnit.SECONDS).join();
    bh.consume(byteArray.getBytes());

    asyncClient.delete(key, null).orTimeout(OP_TIMEOUT_SECONDS, TimeUnit.SECONDS).join();
  }

  // Explicit MPU (initiate + uploadParts + complete) with parts uploaded concurrently.
  @Benchmark
  @Threads(2)
  public void benchmarkMultipartUpload(Blackhole bh) {
    String key = MULTIPART_PREFIX + nextMultipartUploadId.incrementAndGet() + ".dat";
    MultipartUploadRequest request = new MultipartUploadRequest.Builder().withKey(key).build();
    MultipartUpload mpu =
        asyncClient.initiateMultipartUpload(request)
            .orTimeout(OP_TIMEOUT_SECONDS, TimeUnit.SECONDS).join();

    int numParts = (int) Math.ceil((double) largeBlob.length / PART_SIZE);
    List<CompletableFuture<UploadPartResponse>> partFutures = new ArrayList<>(numParts);
    for (int partNum = 1; partNum <= numParts; partNum++) {
      int startIndex = (partNum - 1) * PART_SIZE;
      int endIndex = Math.min(startIndex + PART_SIZE, largeBlob.length);
      byte[] partData = Arrays.copyOfRange(largeBlob, startIndex, endIndex);
      MultipartPart part = new MultipartPart(partNum, partData);
      partFutures.add(
          asyncClient.uploadMultipartPart(mpu, part)
              .orTimeout(OP_TIMEOUT_SECONDS, TimeUnit.SECONDS));
    }

    CompletableFuture.allOf(partFutures.toArray(new CompletableFuture[0])).join();
    List<UploadPartResponse> partResponses =
        partFutures.stream().map(CompletableFuture::join).collect(Collectors.toList());

    MultipartUploadResponse completeResponse =
        asyncClient.completeMultipartUpload(mpu, partResponses)
            .orTimeout(OP_TIMEOUT_SECONDS, TimeUnit.SECONDS).join();
    bh.consume(completeResponse.getEtag());
  }

  // HEAD request only — file size does not affect latency, so a single small key suffices.
  @Benchmark
  @Threads(4)
  public void benchmarkGetMetadata(Blackhole bh) {
    String key = pickRandom(smallKeys);
    BlobMetadata metadata =
        asyncClient.getMetadata(key, null)
            .orTimeout(OP_TIMEOUT_SECONDS, TimeUnit.SECONDS).join();
    bh.consume(metadata);
  }

  @Benchmark
  @Threads(4)
  public void benchmarkList(Blackhole bh) {
    List<BlobInfo> results = new ArrayList<>();
    ListBlobsRequest request =
        ListBlobsRequest.builder().withPrefix(SMALL_BLOBS_PREFIX).build();
    asyncClient.list(request, batch -> results.addAll(batch.getBlobs()))
        .orTimeout(OP_TIMEOUT_SECONDS, TimeUnit.SECONDS).join();
    bh.consume(results.size());
  }

  @Benchmark
  @Threads(4)
  public void benchmarkListPage(Blackhole bh) {
    ListBlobsPageRequest request = ListBlobsPageRequest.builder()
        .withPrefix(SMALL_BLOBS_PREFIX)
        .withMaxResults(LIST_PAGE_MAX_RESULTS)
        .build();
    ListBlobsPageResponse response =
        asyncClient.listPage(request)
            .orTimeout(OP_TIMEOUT_SECONDS, TimeUnit.SECONDS).join();
    bh.consume(response.getBlobs().size());
  }

  @Benchmark
  @Threads(4)
  public void benchmarkCopy(Blackhole bh) {
    String destKey = COPY_DEST_PREFIX + nextCopyId.incrementAndGet() + ".dat";
    CopyRequest request = CopyRequest.builder()
        .srcKey(copySourceKey)
        .destBucket(bucketName)
        .destKey(destKey)
        .build();
    CopyResponse response =
        asyncClient.copy(request)
            .orTimeout(OP_TIMEOUT_SECONDS, TimeUnit.SECONDS).join();
    bh.consume(response);
  }

  /** Per-thread prefix staged with files before each {@code benchmarkDeleteDirectory} call. */
  @State(Scope.Thread)
  public static class DeleteDirectoryTarget {
    private String prefix;

    @Setup(Level.Invocation)
    public void stage() {
      prefix = activeBenchmark.uploadDeleteDirectoryTarget();
    }
  }

  /** Per-thread batch staged before each {@code benchmarkBulkDelete} invocation. */
  @State(Scope.Thread)
  public static class BulkDeleteBatch {
    private List<BlobIdentifier> ids;

    @Setup(Level.Invocation)
    public void stage() {
      ids = activeBenchmark.uploadBulkDeleteBatch();
    }
  }

  private String uploadDeleteDirectoryTarget() {
    String prefix = DELETE_DIR_PREFIX + nextDeleteDirId.incrementAndGet() + "/";
    List<String> keys = new ArrayList<>(DELETE_DIR_FILE_COUNT);
    for (int i = 0; i < DELETE_DIR_FILE_COUNT; i++) {
      keys.add(prefix + "blob_" + i + ".dat");
    }
    uploadAll(keys);
    return prefix;
  }

  private List<BlobIdentifier> uploadBulkDeleteBatch() {
    List<String> keys = new ArrayList<>(BULK_DELETE_BATCH);
    List<BlobIdentifier> ids = new ArrayList<>(BULK_DELETE_BATCH);
    for (int i = 0; i < BULK_DELETE_BATCH; i++) {
      String key = BULK_DELETE_PREFIX + nextBulkDeleteId.incrementAndGet() + ".dat";
      keys.add(key);
      ids.add(new BlobIdentifier(key, null));
    }
    uploadAll(keys);
    return ids;
  }

  private void uploadAll(List<String> keys) {
    CompletableFuture<?>[] uploads =
        keys.stream()
            .map(
                key ->
                    asyncClient.upload(
                        new UploadRequest.Builder()
                            .withKey(key)
                            .withContentLength(smallBlob.length)
                            .build(),
                        smallBlob))
            .toArray(CompletableFuture[]::new);
    CompletableFuture.allOf(uploads).orTimeout(OP_TIMEOUT_SECONDS, TimeUnit.SECONDS).join();
  }

  /**
   * Deletes a pre-staged prefix of {@value #DELETE_DIR_FILE_COUNT} small files in one
   * {@code deleteDirectory} call.
   */
  @Benchmark
  @Threads(1)
  public void benchmarkDeleteDirectory(DeleteDirectoryTarget target, Blackhole bh) {
    asyncClient.deleteDirectory(target.prefix)
        .orTimeout(OP_TIMEOUT_SECONDS, TimeUnit.SECONDS).join();
    bh.consume(target.prefix);
  }

  /**
   * Deletes a pre-staged batch of {@value #BULK_DELETE_BATCH} small objects in one
   * {@code delete(Collection)} call.
   */
  @Benchmark
  @Threads(1)
  public void benchmarkBulkDelete(BulkDeleteBatch batch, Blackhole bh) {
    asyncClient.delete(batch.ids).orTimeout(OP_TIMEOUT_SECONDS, TimeUnit.SECONDS).join();
    bh.consume(batch.ids.size());
  }

  // ─── Single-object data setup/teardown helpers ───

  private void initPayloads() {
    Random rnd = new Random(42);
    smallBlob = new byte[SMALL_FILE];
    rnd.nextBytes(smallBlob);
    mediumBlob = new byte[MEDIUM_FILE];
    rnd.nextBytes(mediumBlob);
    largeBlob = new byte[LARGE_FILE];
    rnd.nextBytes(largeBlob);
  }

  private List<String> uploadCorpus(String prefix, int count, byte[] data) {
    List<String> keys = new ArrayList<>(count);
    for (int i = 0; i < count; i++) {
      String key = prefix + "blob_" + i + ".dat";
      uploadBlob(key, data);
      keys.add(key);
    }
    return keys;
  }

  private void uploadBlob(String key, byte[] data) {
    UploadRequest request =
        new UploadRequest.Builder().withKey(key).withContentLength(data.length).build();
    asyncClient.upload(request, data).orTimeout(OP_TIMEOUT_SECONDS, TimeUnit.SECONDS).join();
  }

  private void cleanupSingleObjectData() {
    if (asyncClient == null) {
      return;
    }
    deletePrefixesConcurrently(Arrays.asList(
        DOWNLOAD_BLOBS_PREFIX, UPLOAD_SMALL_PREFIX, UPLOAD_MEDIUM_PREFIX,
        UPLOAD_LARGE_PREFIX, WRITE_READ_DELETE_PREFIX, MULTIPART_PREFIX,
        COPY_DEST_PREFIX, BULK_DELETE_PREFIX, DELETE_DIR_PREFIX));
  }

  private static void deleteLocalRecursive(Path root) {
    if (root == null) {
      return;
    }
    try {
      if (!Files.exists(root)) {
        return;
      }
      try (var stream = Files.walk(root)) {
        stream
            .sorted(Comparator.reverseOrder())
            .forEach(
                p -> {
                  try {
                    Files.deleteIfExists(p);
                  } catch (IOException e) {
                    logger.warn("Failed to delete local benchmark file {}", p, e);
                  }
                });
      }
    } catch (IOException e) {
      logger.warn("Failed to walk local benchmark directory {} during cleanup", root, e);
    }
  }

  @Test
  @EnabledIfSystemProperty(named = "runBenchmarks", matches = "true")
  public void runBenchmarks() throws RunnerException {
    OptionsBuilder builder = new OptionsBuilder();
    builder
        .include(buildIncludePattern())
        .forks(Integer.getInteger("bench.forks", 1))
        .resultFormat(ResultFormatType.JSON)
        .result(buildResultFilePath())
        .jvmArgsAppend(collectForwardedProperties().toArray(new String[0]));

    applyTimingOverrides(builder);
    applyModeOverride(builder);

    new Runner(builder.build()).run();
  }

  /**
   * Forwards bucket/region config AND provider tuning toggles (bench.gcp.*) into the forked JMH
   * JVM. buildStore() runs in the fork, and properties set on the Maven JVM do not otherwise reach
   * it, so without this a tuned leg would silently run defaults.
   */
  private static List<String> collectForwardedProperties() {
    List<String> forwardedArgs = new ArrayList<>();
    for (String key : System.getProperties().stringPropertyNames()) {
      if (key.startsWith("BLOB_BENCHMARK_") || key.startsWith("bench.gcp.")) {
        forwardedArgs.add("-D" + key + "=" + System.getProperty(key));
      }
    }
    return forwardedArgs;
  }

  /**
   * Builds the JMH include regex, scoped to this class. When -Dbench.method is set, restricts the
   * run to that single benchmark (e.g. -Dbench.method=benchmarkUploadDirectorySmall). Both the
   * class name and the method filter are wrapped in Pattern.quote() so their literal characters
   * (e.g. the dots in the fully-qualified class name) are not interpreted as regex metacharacters.
   */
  private String buildIncludePattern() {
    String classPattern = Pattern.quote(this.getClass().getName());
    String methodFilter = System.getProperty("bench.method");
    if (methodFilter != null && !methodFilter.isEmpty()) {
      return classPattern + "\\." + Pattern.quote(methodFilter);
    }
    return classPattern;
  }

  /**
   * Resolves the JSON result path. When -Dbench.tag is set, the tag is appended so a controlled
   * before/after experiment writes to separate files instead of overwriting one another.
   */
  private String buildResultFilePath() {
    String resultTag = System.getProperty("bench.tag");
    String base = "target/jmh-async-results-" + getProviderId();
    return (resultTag != null && !resultTag.isEmpty())
        ? base + "-" + resultTag + ".json"
        : base + ".json";
  }

  /**
   * Optional timing overrides for slow ops (e.g. directory benchmarks at &lt;1 op/s) so a
   * measurement iteration captures enough operations for a tight confidence interval. These
   * override the per-method {@code @Measurement}/{@code @Warmup} annotations when set.
   */
  private static void applyTimingOverrides(OptionsBuilder builder) {
    Integer measIters = Integer.getInteger("bench.measIterations");
    Integer measSeconds = Integer.getInteger("bench.measSeconds");
    Integer warmIters = Integer.getInteger("bench.warmIterations");
    Integer warmSeconds = Integer.getInteger("bench.warmSeconds");
    if (measIters != null) {
      builder.measurementIterations(measIters);
    }
    if (measSeconds != null) {
      builder.measurementTime(TimeValue.seconds(measSeconds));
    }
    if (warmIters != null) {
      builder.warmupIterations(warmIters);
    }
    if (warmSeconds != null) {
      builder.warmupTime(TimeValue.seconds(warmSeconds));
    }
  }

  /**
   * Optional benchmark-mode override so a controlled experiment can isolate a single mode
   * (e.g. -Dbench.mode=thrpt) instead of paying for every mode the class declares. Accepts JMH's
   * CLI shorthands: thrpt, avgt, sample, ss.
   */
  private static void applyModeOverride(OptionsBuilder builder) {
    String modeName = System.getProperty("bench.mode");
    if (modeName != null && !modeName.isEmpty()) {
      builder.mode(Mode.deepValueOf(modeName));
    }
  }
}
