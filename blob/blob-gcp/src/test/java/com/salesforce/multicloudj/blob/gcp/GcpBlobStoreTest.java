package com.salesforce.multicloudj.blob.gcp;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.api.client.http.HttpHeaders;
import com.google.api.client.http.HttpResponseException;
import com.google.api.client.http.LowLevelHttpRequest;
import com.google.api.client.json.gson.GsonFactory;
import com.google.api.client.testing.http.MockHttpTransport;
import com.google.api.client.testing.http.MockLowLevelHttpRequest;
import com.google.api.client.testing.http.MockLowLevelHttpResponse;
import com.google.api.client.util.DateTime;
import com.google.api.gax.paging.Page;
import com.google.api.gax.rpc.ApiException;
import com.google.api.gax.rpc.StatusCode;
import com.google.api.services.storage.model.StorageObject;
import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.cloud.BaseServiceException;
import com.google.cloud.BatchResult;
import com.google.cloud.NoCredentials;
import com.google.cloud.ReadChannel;
import com.google.cloud.http.HttpTransportOptions;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Bucket;
import com.google.cloud.storage.CopyWriter;
import com.google.cloud.storage.GrpcStorageOptions;
import com.google.cloud.storage.HttpStorageOptions;
import com.google.cloud.storage.MultipartUploadClient;
import com.google.cloud.storage.ParallelCompositeUploadBlobWriteSessionConfig.PartNamingStrategy;
import com.google.cloud.storage.RequestBody;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageBatch;
import com.google.cloud.storage.StorageBatchResult;
import com.google.cloud.storage.StorageException;
import com.google.cloud.storage.StorageOptions;
import com.google.cloud.storage.multipartupload.model.AbortMultipartUploadRequest;
import com.google.cloud.storage.multipartupload.model.CompleteMultipartUploadRequest;
import com.google.cloud.storage.multipartupload.model.CompleteMultipartUploadResponse;
import com.google.cloud.storage.multipartupload.model.CompletedPart;
import com.google.cloud.storage.multipartupload.model.CreateMultipartUploadRequest;
import com.google.cloud.storage.multipartupload.model.CreateMultipartUploadResponse;
import com.google.cloud.storage.multipartupload.model.ListPartsRequest;
import com.google.cloud.storage.multipartupload.model.ListPartsResponse;
import com.google.cloud.storage.multipartupload.model.ObjectLockMode;
import com.google.cloud.storage.multipartupload.model.Part;
import com.google.cloud.storage.multipartupload.model.UploadPartRequest;
import com.google.cloud.storage.multipartupload.model.UploadPartResponse;
import com.google.cloud.storage.transfermanager.DownloadJob;
import com.google.cloud.storage.transfermanager.DownloadResult;
import com.google.cloud.storage.transfermanager.ParallelDownloadConfig;
import com.google.cloud.storage.transfermanager.ParallelUploadConfig;
import com.google.cloud.storage.transfermanager.TransferManager;
import com.google.cloud.storage.transfermanager.TransferManagerConfig;
import com.google.cloud.storage.transfermanager.TransferStatus;
import com.google.cloud.storage.transfermanager.UploadJob;
import com.google.cloud.storage.transfermanager.UploadResult;
import com.google.common.io.ByteStreams;
import com.salesforce.multicloudj.blob.driver.BlobIdentifier;
import com.salesforce.multicloudj.blob.driver.BlobMetadata;
import com.salesforce.multicloudj.blob.driver.BucketVersioningConfiguration;
import com.salesforce.multicloudj.blob.driver.BucketVersioningStatus;
import com.salesforce.multicloudj.blob.driver.ByteArray;
import com.salesforce.multicloudj.blob.driver.ChecksumMethod;
import com.salesforce.multicloudj.blob.driver.CopyFromRequest;
import com.salesforce.multicloudj.blob.driver.CopyRequest;
import com.salesforce.multicloudj.blob.driver.CopyResponse;
import com.salesforce.multicloudj.blob.driver.DirectoryDownloadRequest;
import com.salesforce.multicloudj.blob.driver.DirectoryDownloadResponse;
import com.salesforce.multicloudj.blob.driver.DirectoryUploadRequest;
import com.salesforce.multicloudj.blob.driver.DirectoryUploadResponse;
import com.salesforce.multicloudj.blob.driver.DownloadRequest;
import com.salesforce.multicloudj.blob.driver.DownloadResponse;
import com.salesforce.multicloudj.blob.driver.FailedBlobDownload;
import com.salesforce.multicloudj.blob.driver.FailedBlobUpload;
import com.salesforce.multicloudj.blob.driver.ListBlobVersionsRequest;
import com.salesforce.multicloudj.blob.driver.ListBlobsPageRequest;
import com.salesforce.multicloudj.blob.driver.ListBlobsPageResponse;
import com.salesforce.multicloudj.blob.driver.ListBlobsRequest;
import com.salesforce.multicloudj.blob.driver.MultipartPart;
import com.salesforce.multicloudj.blob.driver.MultipartUpload;
import com.salesforce.multicloudj.blob.driver.MultipartUploadRequest;
import com.salesforce.multicloudj.blob.driver.MultipartUploadResponse;
import com.salesforce.multicloudj.blob.driver.ObjectLockConfiguration;
import com.salesforce.multicloudj.blob.driver.ObjectLockInfo;
import com.salesforce.multicloudj.blob.driver.ObjectRetentionConfig;
import com.salesforce.multicloudj.blob.driver.PresignedOperation;
import com.salesforce.multicloudj.blob.driver.PresignedUrlRequest;
import com.salesforce.multicloudj.blob.driver.PresignedUrlResponse;
import com.salesforce.multicloudj.blob.driver.RetentionMode;
import com.salesforce.multicloudj.blob.driver.UploadRequest;
import com.salesforce.multicloudj.blob.driver.UploadResponse;
import com.salesforce.multicloudj.blob.gcp.async.GcpAsyncBlobStore;
import com.salesforce.multicloudj.blob.gcp.async.GcpAsyncBlobStoreProvider;
import com.salesforce.multicloudj.common.exceptions.ArchiveInfo;
import com.salesforce.multicloudj.common.exceptions.BatchOperationException;
import com.salesforce.multicloudj.common.exceptions.DeadlineExceededException;
import com.salesforce.multicloudj.common.exceptions.FailedPreconditionException;
import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.exceptions.ItemFailure;
import com.salesforce.multicloudj.common.exceptions.ResourceConflictException;
import com.salesforce.multicloudj.common.exceptions.ResourceExhaustedException;
import com.salesforce.multicloudj.common.exceptions.ResourceNotFoundException;
import com.salesforce.multicloudj.common.exceptions.SubstrateSdkException;
import com.salesforce.multicloudj.common.exceptions.UnAuthorizedException;
import com.salesforce.multicloudj.common.exceptions.UnSupportedOperationException;
import com.salesforce.multicloudj.common.exceptions.UnknownException;
import com.salesforce.multicloudj.common.gcp.GcpConstants;
import com.salesforce.multicloudj.common.observability.OperationContext;
import com.salesforce.multicloudj.common.provider.Provider;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.net.URI;
import java.net.URL;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import org.apache.commons.lang3.tuple.ImmutablePair;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.conn.PoolingHttpClientConnectionManager;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class GcpBlobStoreTest {

  private static final String TEST_BUCKET = "test-bucket";
  private static final String TEST_KEY = "test-key";
  private static final String TEST_VERSION_ID = "12345";
  private static final String TEST_ETAG = "test-etag";
  private static final byte[] TEST_CONTENT = "test content".getBytes();

  @Mock
  private Storage mockStorage;

  @Mock
  private Storage mockHttpStorage;

  @Mock
  private MultipartUploadClient mpuClient;

  @Mock
  private TransferManager mockTransferManager;

  @Mock
  private GcpTransformer mockTransformer;

  @Mock
  private GcpTransformerSupplier mockTransformerSupplier;

  @Mock
  private Blob mockBlob;

  @Mock
  private BlobId mockBlobId;

  @Mock
  private Page<Blob> mockPage;

  @Mock
  private UploadResponse mockUploadResponse;

  @Mock
  private BlobInfo mockBlobInfo;

  @Mock
  private ReadChannel mockReadChannel;

  @Mock
  private Storage.CopyRequest mockCopyRequest;

  @Mock
  private CopyWriter mockCopyWriter;

  @TempDir
  Path tempDir;

  private GcpBlobStore gcpBlobStore;

  @BeforeEach
  void setUp() {
    GcpBlobStore.Builder builder =
        (GcpBlobStore.Builder)
            new GcpBlobStore.Builder()
                .withStorage(mockStorage)
                .withTransformerSupplier(mockTransformerSupplier)
                .withBucket(TEST_BUCKET);

    when(mockTransformerSupplier.get(TEST_BUCKET)).thenReturn(mockTransformer);

    // Mock bucket validation - return a mock bucket to indicate it exists
    // Use lenient() to avoid unnecessary stubbing exceptions for tests that don't call
    // validateBucketExists
    Bucket mockBucket = mock(Bucket.class);
    lenient().when(mockStorage.get(TEST_BUCKET)).thenReturn(mockBucket);

    // Default stub for toBlobInfo used in directory uploads - returns a simple BlobInfo
    // Tests that need specific behavior can override this
    lenient()
        .when(mockTransformer.toBlobInfo(
            anyString(),
            anyMap(),
            isNull(),
            isNull(),
            nullable(ChecksumMethod.class),
            nullable(ObjectLockConfiguration.class),
            isNull()))
        .thenAnswer(invocation -> {
          String key = invocation.getArgument(0);
          @SuppressWarnings("unchecked")
          Map<String, String> metadata = invocation.getArgument(1);
          return BlobInfo.newBuilder(TEST_BUCKET, key)
              .setMetadata(metadata.isEmpty() ? null : metadata)
              .build();
        });

    // Delegate stampContextMetadata to a real transformer so store-level tests exercise the
    // genuine stamping behavior through the same code path production uses.
    GcpTransformer realTransformer = new GcpTransformer(TEST_BUCKET);
    lenient()
        .doAnswer(invocation -> {
          Map<String, String> metadata = invocation.getArgument(0);
          realTransformer.stampContextMetadata(metadata, invocation.getArgument(1));
          return null;
        })
        .when(mockTransformer)
        .stampContextMetadata(anyMap(), nullable(OperationContext.class));

    gcpBlobStore = new GcpBlobStore(builder, mockStorage, mpuClient, mockTransferManager);
  }

  @Test
  void testBuilder() {
    Provider.Builder providerBuilder = gcpBlobStore.builder();
    assertNotNull(providerBuilder);
    assertInstanceOf(GcpBlobStore.Builder.class, providerBuilder);
  }

  @Test
  void testTransferManagerPerfConfig() {
    // Drives Builder.build() through buildTransferManager so the perf-config mapping
    // (transferManagerThreadPoolSize, partBufferSize, parallelDownloadsEnabled,
    // parallelUploadsEnabled) is exercised end-to-end.
    GcpBlobStore store =
        (GcpBlobStore)
            new GcpBlobStore.Builder()
                .withBucket(TEST_BUCKET)
                .withTransferManagerThreadPoolSize(15)
                .withPartBufferSize(8L * 1024L * 1024L)
                .withParallelDownloadsEnabled(true)
                .withParallelUploadsEnabled(true)
                .build();

    assertNotNull(store);
    assertEquals(GcpConstants.PROVIDER_ID, store.getProviderId());
    assertEquals(TEST_BUCKET, store.getBucket());
  }

  @Test
  void testBuildTransferManagerConfig_namesPartsUnderDestinationObject() {
    GcpBlobStore.Builder builder =
        (GcpBlobStore.Builder)
            new GcpBlobStore.Builder().withBucket(TEST_BUCKET).withParallelUploadsEnabled(true);

    TransferManagerConfig config =
        GcpBlobStore.Builder.buildTransferManagerConfig(
            builder, GcpBlobStore.Builder.buildStorageOptions(builder));

    assertEquals(
        PartNamingStrategy.useObjectNameAsPrefix(),
        config.getParallelCompositeUploadPartNamingStrategy());
  }

  @Test
  void testPartBufferSizeOverflowRejected() {
    // partBufferSize is a Long in the cross-cloud builder but GCP's setPerWorkerBufferSize
    // takes an int. Anything that can't fit must be rejected up front.
    GcpBlobStore.Builder builder =
        (GcpBlobStore.Builder)
            new GcpBlobStore.Builder()
                .withBucket(TEST_BUCKET)
                .withPartBufferSize((long) Integer.MAX_VALUE + 1L);

    assertThrows(IllegalArgumentException.class, builder::build);
  }

  @Test
  void testBuildStorageOptions_defaultsToHttpTransport() {
    // Existing callers do not set grpcEnabled, so the storage client must keep the HTTP/JSON
    // transport (HttpStorageOptions) and see no behavior change.
    GcpBlobStore.Builder builder =
        (GcpBlobStore.Builder) new GcpBlobStore.Builder().withBucket(TEST_BUCKET);

    StorageOptions options = GcpBlobStore.Builder.buildStorageOptions(builder);

    assertInstanceOf(HttpStorageOptions.class, options);
  }

  @Test
  void testBuildStorageOptions_grpcEnabledSelectsGrpcTransport() {
    // With grpcEnabled=true the main storage client must be built on the gRPC transport.
    GcpBlobStore.Builder builder =
        (GcpBlobStore.Builder)
            new GcpBlobStore.Builder().withBucket(TEST_BUCKET).withGrpcEnabled(true);

    StorageOptions options = GcpBlobStore.Builder.buildStorageOptions(builder);

    assertInstanceOf(GrpcStorageOptions.class, options);
  }

  @Test
  void testBuildStorageOptions_grpcDisabledUsesHttpTransport() {
    // Explicitly disabling gRPC must keep the HTTP/JSON transport.
    GcpBlobStore.Builder builder =
        (GcpBlobStore.Builder)
            new GcpBlobStore.Builder().withBucket(TEST_BUCKET).withGrpcEnabled(false);

    StorageOptions options = GcpBlobStore.Builder.buildStorageOptions(builder);

    assertInstanceOf(HttpStorageOptions.class, options);
  }

  @Test
  void testGrpcEnabledPropagatesToSyncBuilderFromAsyncBuilder() {
    // The async builder delegates storage-client construction to the sync GcpBlobStore.Builder via
    // copyFrom. Verify the gRPC toggle propagates through that reflection-based copy so async
    // callers get the same transport selection.
    GcpAsyncBlobStore.Builder asyncBuilder =
        (GcpAsyncBlobStore.Builder) GcpAsyncBlobStore.builder().withBucket(TEST_BUCKET);
    asyncBuilder.withGrpcEnabled(true);

    GcpBlobStore.Builder syncBuilder = new GcpBlobStore.Builder().copyFrom(asyncBuilder);

    assertEquals(Boolean.TRUE, syncBuilder.getGrpcEnabled());
    assertInstanceOf(
        GrpcStorageOptions.class, GcpBlobStore.Builder.buildStorageOptions(syncBuilder));
  }

  /**
   * Builds a store whose main client is the gRPC transport (mockStorage) and whose HTTP/JSON
   * fallback client is a distinct instance (mockHttpStorage), mirroring the production wiring when
   * gRPC is enabled. Operations the gRPC transport does not implement must route to the HTTP
   * client.
   */
  private GcpBlobStore newHybridStore() {
    GcpBlobStore.Builder builder =
        (GcpBlobStore.Builder)
            new GcpBlobStore.Builder()
                .withStorage(mockStorage)
                .withTransformerSupplier(mockTransformerSupplier)
                .withBucket(TEST_BUCKET);
    return new GcpBlobStore(builder, mockStorage, mockHttpStorage, mpuClient, mockTransferManager);
  }

  @Test
  void testDoDelete_WithCollectionUsesHttpClientWhenGrpcEnabled() {
    // Batch/collection delete is a JSON-API feature with no gRPC equivalent (the gRPC transport
    // throws for it), so it must run on the HTTP client, never on the gRPC client.
    GcpBlobStore hybridStore = newHybridStore();

    BlobIdentifier blobId1 = new BlobIdentifier("key1", "version1");
    BlobIdentifier blobId2 = new BlobIdentifier("key2", "version2");
    Collection<BlobIdentifier> objects = Arrays.asList(blobId1, blobId2);

    BlobId mockBlobId1 = mock(BlobId.class);
    BlobId mockBlobId2 = mock(BlobId.class);
    when(mockTransformer.toBlobId(TEST_BUCKET, "key1", "version1")).thenReturn(mockBlobId1);
    when(mockTransformer.toBlobId(TEST_BUCKET, "key2", "version2")).thenReturn(mockBlobId2);
    List<List<BlobId>> submitted = stubDeleteBatches(mockHttpStorage, id -> Boolean.TRUE);

    hybridStore.doDelete(objects);

    assertEquals(List.of(Arrays.asList(mockBlobId1, mockBlobId2)), submitted);
    verify(mockStorage, never()).batch();
  }

  @Test
  void testDoPresignUsesHttpClientWhenGrpcEnabled() throws Exception {
    // Signed URLs are an HTTP/JSON feature with no gRPC equivalent (the gRPC transport throws for
    // signUrl), so they must be generated on the HTTP client, never on the gRPC client.
    GcpBlobStore hybridStore = newHybridStore();

    Duration duration = Duration.ofHours(1);
    PresignedUrlRequest request =
        PresignedUrlRequest.builder()
            .type(PresignedOperation.DOWNLOAD)
            .key(TEST_KEY)
            .duration(duration)
            .build();

    URL expectedUrl = new URL("https://signed-url.example.com");
    when(mockTransformer.toPresignBlobInfo(request)).thenReturn(mockBlobInfo);
    when(mockHttpStorage.signUrl(
            eq(mockBlobInfo),
            any(Long.class),
            eq(TimeUnit.MILLISECONDS),
            any(Storage.SignUrlOption[].class)))
        .thenReturn(expectedUrl);

    PresignedUrlResponse response = hybridStore.doPresign(request);

    assertEquals(expectedUrl, response.getUrl());
    verify(mockHttpStorage)
        .signUrl(
            eq(mockBlobInfo),
            eq(duration.toMillis()),
            eq(TimeUnit.MILLISECONDS),
            any(Storage.SignUrlOption[].class));
    verify(mockStorage, never())
        .signUrl(any(BlobInfo.class), anyLong(), any(TimeUnit.class), any());
  }

  @Test
  void testDoPresignSignsWithTokenAccountWhenCredentialsAreAccessTokenOnly() throws Exception {
    // Exercises the real HTTP signUrl path: the account is resolved from tokeninfo and the
    // string-to-sign is signed by IAM signBlob, both over the store's HTTP transport.
    String email = "signer@test-project.iam.gserviceaccount.com";
    byte[] signature = "signature".getBytes(StandardCharsets.UTF_8);
    MockHttpTransport transport = new MockHttpTransport() {
      @Override
      public LowLevelHttpRequest buildRequest(String method, String url) {
        String body = url.startsWith("https://oauth2.googleapis.com/tokeninfo")
            ? "{\"email\":\"" + email + "\"}"
            : "{\"signedBlob\":\"" + Base64.getEncoder().encodeToString(signature) + "\"}";
        return new MockLowLevelHttpRequest(url).setResponse(
            new MockLowLevelHttpResponse().setContentType("application/json").setContent(body));
      }
    };
    PresignedUrlRequest request = presignUploadRequest();

    URL url = accessTokenStore(transport).doPresign(request).getUrl();

    String query = URLDecoder.decode(url.getQuery(), StandardCharsets.UTF_8);
    assertTrue(query.contains("X-Goog-Credential=" + email + "/"), query);
    assertTrue(query.contains("X-Goog-Signature=" + HexFormat.of().formatHex(signature)), query);
  }

  private PresignedUrlRequest presignUploadRequest() {
    PresignedUrlRequest request = PresignedUrlRequest.builder()
        .type(PresignedOperation.UPLOAD)
        .key(TEST_KEY)
        .duration(Duration.ofMinutes(5))
        .build();
    when(mockTransformer.toPresignBlobInfo(request))
        .thenReturn(BlobInfo.newBuilder(TEST_BUCKET, TEST_KEY).build());
    return request;
  }

  /** Builds a store whose HTTP client holds only an access token and talks to the transport. */
  private GcpBlobStore accessTokenStore(MockHttpTransport transport) {
    Storage tokenStorage = StorageOptions.newBuilder()
        .setProjectId("test-project")
        .setCredentials(GoogleCredentials.create(new AccessToken("ya29.test-token", null)))
        .setTransportOptions(
            HttpTransportOptions.newBuilder().setHttpTransportFactory(() -> transport).build())
        .build()
        .getService();
    GcpBlobStore.Builder builder = (GcpBlobStore.Builder) new GcpBlobStore.Builder()
        .withStorage(mockStorage)
        .withTransformerSupplier(mockTransformerSupplier)
        .withBucket(TEST_BUCKET);
    return new GcpBlobStore(builder, mockStorage, tokenStorage, mpuClient, mockTransferManager);
  }

  @Test
  void testDoDeleteDirectoryUsesHttpClientForBatchDeleteWhenGrpcEnabled() {
    // Listing works over gRPC and stays on the main client, but the batch delete has no gRPC
    // equivalent and must run on the HTTP client.
    GcpBlobStore hybridStore = newHybridStore();

    String prefix = "some/prefix/";
    Blob blob1 = mock(Blob.class);
    Blob blob2 = mock(Blob.class);
    when(blob1.getName()).thenReturn("some/prefix/key1");
    when(blob2.getName()).thenReturn("some/prefix/key2");

    @SuppressWarnings("unchecked")
    Page<Blob> page = mock(Page.class);
    when(page.iterateAll()).thenReturn(Arrays.asList(blob1, blob2));
    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class))).thenReturn(page);
    List<List<BlobId>> submitted = stubDeleteBatches(mockHttpStorage, id -> Boolean.TRUE);

    hybridStore.doDeleteDirectory(prefix);

    // Listing runs on the gRPC (main) client.
    verify(mockStorage).list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class));
    // Batch delete runs on the HTTP client, never on the gRPC client.
    assertEquals(
        List.of(
            List.of(
                BlobId.of(TEST_BUCKET, "some/prefix/key1"),
                BlobId.of(TEST_BUCKET, "some/prefix/key2"))),
        submitted);
    verify(mockStorage, never()).batch();
  }

  @Test
  void testUpdateObjectRetentionBypassUsesHttpClientWhenGrpcEnabled() {
    // overrideUnlockedRetention is an HTTP/JSON-only option (the gRPC transport throws for it), so
    // a governance-retention bypass update must run on the HTTP client, never on the gRPC client.
    GcpBlobStore hybridStore = newHybridStore();

    String key = "test-key";
    java.time.OffsetDateTime currentRetainUntil =
        java.time.OffsetDateTime.now().plusSeconds(7200);
    java.time.Instant newRetainUntil = currentRetainUntil.toInstant().minusSeconds(3600);
    Blob mockBlob =
        mockBlobWithRetention(
            com.google.cloud.storage.BlobInfo.Retention.Mode.UNLOCKED, currentRetainUntil);
    when(mockTransformer.toBlobId(eq(TEST_BUCKET), eq(key), any())).thenReturn(mockBlobId);
    when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);

    ObjectRetentionConfig cfg =
        ObjectRetentionConfig.builder()
            .mode(RetentionMode.GOVERNANCE)
            .retainUntilDate(newRetainUntil)
            .bypassGovernanceRetention(Boolean.TRUE)
            .build();

    hybridStore.updateObjectRetention(key, null, cfg);

    ArgumentCaptor<Storage.BlobTargetOption> captor =
        ArgumentCaptor.forClass(Storage.BlobTargetOption.class);
    verify(mockHttpStorage).update(any(com.google.cloud.storage.BlobInfo.class), captor.capture());
    assertEquals(Storage.BlobTargetOption.overrideUnlockedRetention(true), captor.getValue());
    verify(mockStorage, never())
        .update(any(com.google.cloud.storage.BlobInfo.class), any(Storage.BlobTargetOption.class));
  }

  @Test
  void testUpdateObjectRetentionNoBypassStaysOnGrpcClientWhenGrpcEnabled() {
    // A plain retention update carries no HTTP-only option and works over gRPC, so it must stay on
    // the main (gRPC) client rather than being forced onto the HTTP client.
    GcpBlobStore hybridStore = newHybridStore();

    String key = "test-key";
    java.time.OffsetDateTime currentRetainUntil =
        java.time.OffsetDateTime.now().plusSeconds(3600);
    java.time.Instant newRetainUntil = currentRetainUntil.toInstant().plusSeconds(3600);
    Blob mockBlob =
        mockBlobWithRetention(
            com.google.cloud.storage.BlobInfo.Retention.Mode.UNLOCKED, currentRetainUntil);
    when(mockTransformer.toBlobId(eq(TEST_BUCKET), eq(key), any())).thenReturn(mockBlobId);
    when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);

    ObjectRetentionConfig cfg =
        ObjectRetentionConfig.builder()
            .mode(RetentionMode.GOVERNANCE)
            .retainUntilDate(newRetainUntil)
            .build();

    hybridStore.updateObjectRetention(key, null, cfg);

    verify(mockStorage).update(any(com.google.cloud.storage.BlobInfo.class));
    verify(mockHttpStorage, never()).update(any(com.google.cloud.storage.BlobInfo.class));
  }

  @Test
  void testDoUpload_WithInputStream() throws IOException {
    // Given
    UploadRequest uploadRequest = UploadRequest.builder().withKey(TEST_KEY).build();

    UploadResponse expectedResponse =
        UploadResponse.builder().key(TEST_KEY).versionId(TEST_VERSION_ID).eTag(TEST_ETAG).build();

    when(mockTransformer.toBlobInfo(uploadRequest)).thenReturn(mockBlobInfo);
    when(mockTransformer.getBlobWriteOptions(uploadRequest))
        .thenReturn(new Storage.BlobWriteOption[0]);
    when(mockStorage.createFrom(
        eq(mockBlobInfo), any(InputStream.class), any(Storage.BlobWriteOption[].class)))
        .thenReturn(mockBlob);
    when(mockTransformer.toUploadResponse(mockBlob)).thenReturn(expectedResponse);

    // When
    UploadResponse response =
        gcpBlobStore.doUpload(uploadRequest, new ByteArrayInputStream(TEST_CONTENT));

    // Then
    assertEquals(expectedResponse, response);
    verify(mockStorage).createFrom(
        eq(mockBlobInfo), any(InputStream.class), any(Storage.BlobWriteOption[].class));
    // The response is built directly from createFrom's returned Blob; no follow-up get() is issued.
    verify(mockStorage, never()).get(any(BlobId.class));
    verify(mockTransformer).toUploadResponse(mockBlob);
  }

  @Test
  void testDoUpload_WithInputStream_ThrowsException() throws IOException {
    // Given
    UploadRequest uploadRequest = UploadRequest.builder().withKey(TEST_KEY).build();

    when(mockTransformer.toBlobInfo(uploadRequest)).thenReturn(mockBlobInfo);
    when(mockTransformer.getBlobWriteOptions(uploadRequest))
        .thenReturn(new Storage.BlobWriteOption[0]);
    when(mockStorage.createFrom(
        eq(mockBlobInfo), any(InputStream.class), any(Storage.BlobWriteOption[].class)))
        .thenThrow(new IOException("Test exception"));

    // When & Then
    SubstrateSdkException exception =
        assertThrows(
            SubstrateSdkException.class,
            () -> gcpBlobStore.doUpload(uploadRequest, new ByteArrayInputStream(TEST_CONTENT)));
    assertEquals("Request failed while uploading from input stream", exception.getMessage());
  }

  @Test
  void testDoUpload_WithInputStream_CreateIfAbsentCollisionPropagatesNativeException()
      throws IOException {
    UploadRequest uploadRequest =
        UploadRequest.builder().withKey(TEST_KEY).withCreateIfAbsent(true).build();
    StorageException collision = new StorageException(412, "Precondition Failed");

    when(mockTransformer.toBlobInfo(uploadRequest)).thenReturn(mockBlobInfo);
    when(mockTransformer.getBlobWriteOptions(uploadRequest))
        .thenReturn(new Storage.BlobWriteOption[] {Storage.BlobWriteOption.doesNotExist()});
    when(mockStorage.createFrom(
            eq(mockBlobInfo), any(InputStream.class), any(Storage.BlobWriteOption[].class)))
        .thenThrow(collision);

    StorageException exception =
        assertThrows(
            StorageException.class,
            () -> gcpBlobStore.doUpload(uploadRequest, new ByteArrayInputStream(TEST_CONTENT)));

    assertEquals(collision, exception);
  }

  @Test
  void testDoUpload_WithoutCreateIfAbsentPreservesStorageException() throws IOException {
    UploadRequest uploadRequest = UploadRequest.builder().withKey(TEST_KEY).build();
    StorageException collision = new StorageException(412, "Precondition Failed");

    when(mockTransformer.toBlobInfo(uploadRequest)).thenReturn(mockBlobInfo);
    when(mockTransformer.getBlobWriteOptions(uploadRequest))
        .thenReturn(new Storage.BlobWriteOption[0]);
    when(mockStorage.createFrom(
            eq(mockBlobInfo), any(InputStream.class), any(Storage.BlobWriteOption[].class)))
        .thenThrow(collision);

    StorageException exception =
        assertThrows(
            StorageException.class,
            () -> gcpBlobStore.doUpload(uploadRequest, new ByteArrayInputStream(TEST_CONTENT)));

    assertEquals(collision, exception);
  }

  @Test
  void testDoUpload_WithByteArray() throws IOException {
    // Given
    UploadRequest uploadRequest = UploadRequest.builder().withKey(TEST_KEY).build();

    UploadResponse expectedResponse =
        UploadResponse.builder()
            .key(TEST_KEY)
            .versionId(TEST_VERSION_ID)
            .eTag(TEST_ETAG)
            .build();

    when(mockTransformer.toBlobInfo(uploadRequest)).thenReturn(mockBlobInfo);
    when(mockTransformer.getBlobWriteOptions(uploadRequest))
        .thenReturn(new Storage.BlobWriteOption[0]);
    when(mockStorage.createFrom(
        eq(mockBlobInfo), any(InputStream.class), any(Storage.BlobWriteOption[].class)))
        .thenReturn(mockBlob);
    when(mockTransformer.toUploadResponse(mockBlob)).thenReturn(expectedResponse);

    // When
    UploadResponse response = gcpBlobStore.doUpload(uploadRequest, TEST_CONTENT);

    // Then
    assertEquals(expectedResponse, response);
    verify(mockStorage).createFrom(
        eq(mockBlobInfo), any(InputStream.class), any(Storage.BlobWriteOption[].class));
    // The response is built directly from createFrom's returned Blob; no follow-up get() is issued.
    verify(mockStorage, never()).get(any(BlobId.class));
    verify(mockTransformer).toUploadResponse(mockBlob);
  }

  @Test
  void testDoUpload_WithFile() throws IOException {
    // Given
    Path testFile = tempDir.resolve("test.txt");
    Files.write(testFile, TEST_CONTENT);

    UploadRequest uploadRequest = UploadRequest.builder().withKey(TEST_KEY).build();

    UploadResponse expectedResponse =
        UploadResponse.builder().key(TEST_KEY).versionId(TEST_VERSION_ID).eTag(TEST_ETAG).build();

    when(mockTransformer.toBlobInfo(uploadRequest)).thenReturn(mockBlobInfo);
    when(mockTransformer.getBlobWriteOptions(uploadRequest))
        .thenReturn(new Storage.BlobWriteOption[0]);
    when(mockStorage.createFrom(
        eq(mockBlobInfo), eq(testFile), any(Storage.BlobWriteOption[].class)))
        .thenReturn(mockBlob);
    when(mockTransformer.toUploadResponse(mockBlob)).thenReturn(expectedResponse);

    // When
    UploadResponse response = gcpBlobStore.doUpload(uploadRequest, testFile.toFile());

    // Then
    assertEquals(expectedResponse, response);
    verify(mockStorage)
        .createFrom(eq(mockBlobInfo), eq(testFile), any(Storage.BlobWriteOption[].class));
    // The response is built directly from createFrom's returned Blob; no follow-up get() is issued.
    verify(mockStorage, never()).get(any(BlobId.class));
    verify(mockTransformer).toUploadResponse(mockBlob);
  }

  @Test
  void testDoUpload_WithPath() throws IOException {
    // Given
    Path testFile = tempDir.resolve("test.txt");
    Files.write(testFile, TEST_CONTENT);

    UploadRequest uploadRequest = UploadRequest.builder().withKey(TEST_KEY).build();

    UploadResponse expectedResponse =
        UploadResponse.builder().key(TEST_KEY).versionId(TEST_VERSION_ID).eTag(TEST_ETAG).build();

    when(mockTransformer.toBlobInfo(uploadRequest)).thenReturn(mockBlobInfo);
    when(mockTransformer.getBlobWriteOptions(uploadRequest))
        .thenReturn(new Storage.BlobWriteOption[0]);
    when(mockStorage.createFrom(
        eq(mockBlobInfo), eq(testFile), any(Storage.BlobWriteOption[].class)))
        .thenReturn(mockBlob);
    when(mockTransformer.toUploadResponse(mockBlob)).thenReturn(expectedResponse);

    // When
    UploadResponse response = gcpBlobStore.doUpload(uploadRequest, testFile);

    // Then
    assertEquals(expectedResponse, response);
    verify(mockStorage)
        .createFrom(eq(mockBlobInfo), eq(testFile), any(Storage.BlobWriteOption[].class));
    // The response is built directly from createFrom's returned Blob; no follow-up get() is issued.
    verify(mockStorage, never()).get(any(BlobId.class));
    verify(mockTransformer).toUploadResponse(mockBlob);
  }

  @Test
  void testDoUpload_WithPath_ThrowsException() throws IOException {
    // Given
    Path testFile = tempDir.resolve("test.txt");
    Files.write(testFile, TEST_CONTENT);

    UploadRequest uploadRequest = UploadRequest.builder().withKey(TEST_KEY).build();

    when(mockTransformer.toBlobInfo(uploadRequest)).thenReturn(mockBlobInfo);
    when(mockTransformer.getBlobWriteOptions(uploadRequest))
        .thenReturn(new Storage.BlobWriteOption[0]);
    when(mockStorage.createFrom(
        eq(mockBlobInfo), eq(testFile), any(Storage.BlobWriteOption[].class)))
        .thenThrow(new IOException("Test exception"));

    // When & Then
    SubstrateSdkException exception =
        assertThrows(
            SubstrateSdkException.class,
            () -> {
              gcpBlobStore.doUpload(uploadRequest, testFile);
            });
    assertEquals("Request failed while uploading from path", exception.getMessage());
  }

  @Test
  void testDoDownload_WithOutputStream() {
    try (MockedStatic<ByteStreams> mockedStatic = Mockito.mockStatic(ByteStreams.class)) {
      // Given
      DownloadRequest downloadRequest = DownloadRequest.builder().withKey(TEST_KEY).build();

      DownloadResponse expectedResponse = DownloadResponse.builder().key(TEST_KEY).build();

      when(mockTransformer.toBlobId(downloadRequest)).thenReturn(mockBlobId);
      when(mockStorage.reader(mockBlobId)).thenReturn(mockReadChannel);
      when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);
      when(mockTransformer.toDownloadResponse(mockBlob)).thenReturn(expectedResponse);

      ByteArrayOutputStream outputStream = new ByteArrayOutputStream();

      // When
      DownloadResponse response = gcpBlobStore.doDownload(downloadRequest, outputStream);

      // Then
      assertEquals(expectedResponse, response);
      verify(mockStorage).reader(mockBlobId);
      verify(mockStorage).get(mockBlobId);
      verify(mockTransformer, never()).computeRange(any(), any(), anyLong());
      verify(mockTransformer).toDownloadResponse(mockBlob);
    }
  }

  @Test
  void testDoDownload_WithOutputStream_ParallelDownloadIgnoredUsesReader() {
    try (MockedStatic<ByteStreams> mockedStatic = Mockito.mockStatic(ByteStreams.class)) {
      DownloadRequest downloadRequest =
          DownloadRequest.builder().withKey(TEST_KEY).withParallelDownload(true).build();
      DownloadResponse expectedResponse = DownloadResponse.builder().key(TEST_KEY).build();

      when(mockTransformer.toBlobId(downloadRequest)).thenReturn(mockBlobId);
      when(mockStorage.reader(mockBlobId)).thenReturn(mockReadChannel);
      when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);
      when(mockTransformer.toDownloadResponse(mockBlob)).thenReturn(expectedResponse);

      ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
      DownloadResponse response = gcpBlobStore.doDownload(downloadRequest, outputStream);

      assertEquals(expectedResponse, response);
      verify(mockStorage).reader(mockBlobId);
      verify(mockBlob, never()).downloadTo(any(Path.class));
    }
  }

  @Test
  void testDoDownload_BlobNotFound() {
    try (MockedStatic<ByteStreams> mockedStatic = Mockito.mockStatic(ByteStreams.class)) {
      // Given
      DownloadRequest downloadRequest = DownloadRequest.builder().withKey(TEST_KEY).build();

      when(mockTransformer.toBlobId(downloadRequest)).thenReturn(mockBlobId);
      when(mockStorage.get(mockBlobId)).thenReturn(null);

      ByteArrayOutputStream outputStream = new ByteArrayOutputStream();

      // When
      SubstrateSdkException exception =
          assertThrows(
              ResourceNotFoundException.class,
              () -> {
                gcpBlobStore.doDownload(downloadRequest, outputStream);
              });
      assertTrue(exception.getMessage().startsWith("Blob not found"));
    }
  }

  @Test
  void testDoDownload_WithOutputStream_WithRange() throws IOException {
    try (MockedStatic<ByteStreams> mockedStatic = Mockito.mockStatic(ByteStreams.class)) {
      // Given
      DownloadRequest downloadRequest =
          DownloadRequest.builder().withKey(TEST_KEY).withRange(10L, 20L).build();

      DownloadResponse expectedResponse = DownloadResponse.builder().key(TEST_KEY).build();

      when(mockTransformer.toBlobId(downloadRequest)).thenReturn(mockBlobId);
      when(mockStorage.reader(mockBlobId)).thenReturn(mockReadChannel);
      when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);
      when(mockTransformer.toDownloadResponse(mockBlob)).thenReturn(expectedResponse);
      when(mockTransformer.computeRange(anyLong(), anyLong(), anyLong()))
          .thenReturn(new ImmutablePair<>(10L, 21L));

      ByteArrayOutputStream outputStream = new ByteArrayOutputStream();

      // When
      DownloadResponse response = gcpBlobStore.doDownload(downloadRequest, outputStream);

      // Then
      assertEquals(expectedResponse, response);
      verify(mockReadChannel).seek(10L);
      verify(mockReadChannel).limit(21L);
    }
  }

  @Test
  void testDoDownload_WithOutputStream_ThrowsException() {
    try (MockedStatic<ByteStreams> mockedStatic = Mockito.mockStatic(ByteStreams.class)) {
      // Given
      DownloadRequest downloadRequest = DownloadRequest.builder().withKey(TEST_KEY).build();

      when(mockTransformer.toBlobId(downloadRequest)).thenReturn(mockBlobId);
      when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);
      when(mockStorage.reader(mockBlobId)).thenReturn(mockReadChannel);
      mockedStatic
          .when(() -> ByteStreams.copy(any(InputStream.class), any(OutputStream.class)))
          .thenThrow(new IOException("Test exception"));

      ByteArrayOutputStream outputStream = new ByteArrayOutputStream();

      // When & Then
      SubstrateSdkException exception =
          assertThrows(
              SubstrateSdkException.class,
              () -> {
                gcpBlobStore.doDownload(downloadRequest, outputStream);
              });
      assertEquals("Request failed during download", exception.getMessage());
    }
  }

  @Test
  void testDoDownload_WithByteArray() {
    try (MockedStatic<ByteStreams> mockedStatic = Mockito.mockStatic(ByteStreams.class)) {
      // Given
      DownloadRequest downloadRequest = DownloadRequest.builder().withKey(TEST_KEY).build();

      DownloadResponse expectedResponse = DownloadResponse.builder().key(TEST_KEY).build();

      when(mockTransformer.toBlobId(downloadRequest)).thenReturn(mockBlobId);
      when(mockStorage.reader(mockBlobId)).thenReturn(mockReadChannel);
      when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);
      when(mockTransformer.toDownloadResponse(mockBlob)).thenReturn(expectedResponse);

      ByteArray byteArray = new ByteArray();

      // When
      DownloadResponse response = gcpBlobStore.doDownload(downloadRequest, byteArray);

      // Then
      assertEquals(expectedResponse, response);
      assertArrayEquals(new byte[0], byteArray.getBytes()); // Empty because mock doesn't write data
    }
  }

  @Test
  void testDoDownload_WithFile() {
    try (MockedStatic<ByteStreams> ignored = Mockito.mockStatic(ByteStreams.class)) {
      // Given
      Path testFile = tempDir.resolve("download.txt");
      DownloadRequest downloadRequest = DownloadRequest.builder().withKey(TEST_KEY).build();

      DownloadResponse expectedResponse = DownloadResponse.builder().key(TEST_KEY).build();

      when(mockTransformer.toBlobId(downloadRequest)).thenReturn(mockBlobId);
      when(mockStorage.reader(mockBlobId)).thenReturn(mockReadChannel);
      when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);
      when(mockTransformer.toDownloadResponse(mockBlob)).thenReturn(expectedResponse);

      // When
      DownloadResponse response = gcpBlobStore.doDownload(downloadRequest, testFile.toFile());

      // Then
      assertEquals(expectedResponse, response);
    }
  }

  @Test
  void testDoDownload_WithPath() {
    try (MockedStatic<ByteStreams> ignored = Mockito.mockStatic(ByteStreams.class)) {
      // Given
      Path testFile = tempDir.resolve("download.txt");
      DownloadRequest downloadRequest = DownloadRequest.builder().withKey(TEST_KEY).build();

      DownloadResponse expectedResponse = DownloadResponse.builder().key(TEST_KEY).build();

      when(mockTransformer.toBlobId(downloadRequest)).thenReturn(mockBlobId);
      when(mockStorage.reader(mockBlobId)).thenReturn(mockReadChannel);
      when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);
      when(mockTransformer.toDownloadResponse(mockBlob)).thenReturn(expectedResponse);

      // When
      DownloadResponse response = gcpBlobStore.doDownload(downloadRequest, testFile);

      // Then
      assertEquals(expectedResponse, response);
    }
  }

  @Test
  void testDoDownload_WithPathAndCreateParentPath() {
    try (MockedStatic<ByteStreams> ignored = Mockito.mockStatic(ByteStreams.class)) {
      // Given
      Path destinationRoot = tempDir.resolve("download-root");
      DownloadRequest downloadRequest =
          DownloadRequest.builder()
              .withKey("prefix-a/prefix-b/test.txt")
              .withCreateParentPath(true)
              .build();

      DownloadResponse expectedResponse =
          DownloadResponse.builder().key("prefix-a/prefix-b/test.txt").build();

      when(mockTransformer.toBlobId(downloadRequest)).thenReturn(mockBlobId);
      when(mockStorage.reader(mockBlobId)).thenReturn(mockReadChannel);
      when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);
      when(mockTransformer.toDownloadResponse(mockBlob)).thenReturn(expectedResponse);

      // When
      DownloadResponse response = gcpBlobStore.doDownload(downloadRequest, destinationRoot);

      // Then
      assertEquals(expectedResponse, response);
      assertTrue(Files.exists(destinationRoot.resolve("prefix-a/prefix-b")));
    }
  }

  @Test
  void testDoDownload_WithPathAndParallelDownload() {
    // Given
    Path testFile = tempDir.resolve("download.txt");
    DownloadRequest downloadRequest =
        DownloadRequest.builder().withKey(TEST_KEY).withParallelDownload(true).build();
    DownloadResponse expectedResponse = DownloadResponse.builder().key(TEST_KEY).build();

    when(mockTransformer.toBlobId(downloadRequest)).thenReturn(mockBlobId);
    when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);
    when(mockTransformer.toDownloadResponse(mockBlob)).thenReturn(expectedResponse);

    // When
    DownloadResponse response = gcpBlobStore.doDownload(downloadRequest, testFile);

    // Then
    assertEquals(expectedResponse, response);
    verify(mockBlob).downloadTo(testFile);
    verify(mockStorage, never()).reader(mockBlobId);
  }

  @Test
  void testDoDownload_WithPathAndParallelDownloadWithRangeFallsBackToStream() {
    try (MockedStatic<ByteStreams> ignored = Mockito.mockStatic(ByteStreams.class)) {
      // Given
      Path testFile = tempDir.resolve("download.txt");
      DownloadRequest downloadRequest =
          DownloadRequest.builder()
              .withKey(TEST_KEY)
              .withParallelDownload(true)
              .withRange(10L, 20L)
              .build();
      DownloadResponse expectedResponse = DownloadResponse.builder().key(TEST_KEY).build();

      when(mockTransformer.toBlobId(downloadRequest)).thenReturn(mockBlobId);
      when(mockStorage.reader(mockBlobId)).thenReturn(mockReadChannel);
      when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);
      when(mockTransformer.toDownloadResponse(mockBlob)).thenReturn(expectedResponse);
      doReturn(new ImmutablePair<>(10L, 20L))
          .when(mockTransformer)
          .computeRange(any(), any(), anyLong());

      // When
      DownloadResponse response = gcpBlobStore.doDownload(downloadRequest, testFile);

      // Then
      assertEquals(expectedResponse, response);
      verify(mockStorage).reader(mockBlobId);
      verify(mockBlob, never()).downloadTo(any(Path.class));
    }
  }

  @Test
  void testDoDownload_WithPath_ThrowsException() {
    try (MockedStatic<ByteStreams> mockedStatic = Mockito.mockStatic(ByteStreams.class)) {
      // Given
      Path testFile = tempDir.resolve("download.txt");
      DownloadRequest downloadRequest = DownloadRequest.builder().withKey(TEST_KEY).build();

      when(mockTransformer.toBlobId(downloadRequest)).thenReturn(mockBlobId);
      when(mockStorage.reader(mockBlobId)).thenReturn(mockReadChannel);
      when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);
      mockedStatic
          .when(() -> ByteStreams.copy(any(InputStream.class), any(OutputStream.class)))
          .thenThrow(new IOException("Test exception"));

      // When & Then
      SubstrateSdkException exception =
          assertThrows(
              SubstrateSdkException.class,
              () -> {
                gcpBlobStore.doDownload(downloadRequest, testFile);
              });
      assertEquals("Request failed during download", exception.getMessage());
    }
  }

  @Test
  void testDoDelete_WithKeyAndVersionId() {
    // Given
    when(mockTransformer.toBlobId(TEST_BUCKET, TEST_KEY, TEST_VERSION_ID)).thenReturn(mockBlobId);
    when(mockStorage.delete(mockBlobId)).thenReturn(true);

    // When
    gcpBlobStore.doDelete(TEST_KEY, TEST_VERSION_ID);

    // Then
    verify(mockStorage).delete(mockBlobId);
    verify(mockStorage, never()).list(any(), any(Storage.BlobListOption[].class));
  }

  @Test
  void testDoDelete_WithKeyAndNullVersionId() {
    // Given
    when(mockTransformer.toBlobId(TEST_BUCKET, TEST_KEY, null)).thenReturn(mockBlobId);
    when(mockStorage.delete(mockBlobId)).thenReturn(true);

    // When
    gcpBlobStore.doDelete(TEST_KEY, null);

    // Then
    verify(mockStorage).delete(mockBlobId);
    verify(mockStorage, never()).list(any(), any(Storage.BlobListOption[].class));
  }

  @Test
  void testDoDelete_AbsentObjectProbesBucketWithKeyPrefix() {
    when(mockTransformer.toBlobId(TEST_BUCKET, TEST_KEY, null)).thenReturn(mockBlobId);
    when(mockStorage.delete(mockBlobId)).thenReturn(false);

    gcpBlobStore.doDelete(TEST_KEY, null);

    verify(mockStorage)
        .list(
            TEST_BUCKET,
            Storage.BlobListOption.prefix(TEST_KEY),
            Storage.BlobListOption.pageSize(1));
  }

  @Test
  void testDoDelete_BucketNotFound() {
    when(mockTransformer.toBlobId(TEST_BUCKET, TEST_KEY, null)).thenReturn(mockBlobId);
    when(mockStorage.delete(mockBlobId)).thenReturn(false);
    when(mockStorage.list(any(), any(Storage.BlobListOption[].class)))
        .thenThrow(new StorageException(404, "Not Found"));

    assertThrows(ResourceNotFoundException.class, () -> gcpBlobStore.doDelete(TEST_KEY, null));
  }

  @Test
  void testDoDelete_WithCollection() {
    // Given
    BlobIdentifier blobId1 = new BlobIdentifier("key1", "version1");
    BlobIdentifier blobId2 = new BlobIdentifier("key2", "version2");
    Collection<BlobIdentifier> objects = Arrays.asList(blobId1, blobId2);

    BlobId mockBlobId1 = mock(BlobId.class);
    BlobId mockBlobId2 = mock(BlobId.class);

    when(mockTransformer.toBlobId(TEST_BUCKET, "key1", "version1")).thenReturn(mockBlobId1);
    when(mockTransformer.toBlobId(TEST_BUCKET, "key2", "version2")).thenReturn(mockBlobId2);

    List<List<BlobId>> submitted = stubDeleteBatches(mockStorage, id -> Boolean.TRUE);

    // When
    gcpBlobStore.doDelete(objects);

    // Then
    assertEquals(List.of(Arrays.asList(mockBlobId1, mockBlobId2)), submitted);
    verify(mockStorage, never()).list(any(), any(Storage.BlobListOption[].class));
  }

  @Test
  void testDoDelete_WithCollection_AbsentObjectCountsAsDeleted() {
    BlobId present = BlobId.of(TEST_BUCKET, "present.txt");
    BlobId absent = BlobId.of(TEST_BUCKET, "absent.txt");
    when(mockTransformer.toBlobId(TEST_BUCKET, "present.txt", null)).thenReturn(present);
    when(mockTransformer.toBlobId(TEST_BUCKET, "absent.txt", null)).thenReturn(absent);
    List<List<BlobId>> submitted =
        stubDeleteBatches(mockStorage, id -> id.equals(absent) ? Boolean.FALSE : Boolean.TRUE);

    gcpBlobStore.doDelete(
        List.of(new BlobIdentifier("present.txt", null), new BlobIdentifier("absent.txt", null)));

    assertEquals(List.of(List.of(present, absent)), submitted);
    verify(mockStorage)
        .list(
            TEST_BUCKET,
            Storage.BlobListOption.prefix("present.txt"),
            Storage.BlobListOption.pageSize(1));
  }

  @Test
  void testDoDelete_WithCollection_ThrowsWithFailedKeysAndKeepsDeletedKeysOut() {
    BlobId okId = BlobId.of(TEST_BUCKET, "ok.txt");
    BlobId deniedId = BlobId.of(TEST_BUCKET, "denied.txt", 42L);
    BlobId absentId = BlobId.of(TEST_BUCKET, "absent.txt");
    BlobId brokenId = BlobId.of(TEST_BUCKET, "broken.txt");
    when(mockTransformer.toBlobId(TEST_BUCKET, "ok.txt", null)).thenReturn(okId);
    when(mockTransformer.toBlobId(TEST_BUCKET, "denied.txt", "42")).thenReturn(deniedId);
    when(mockTransformer.toBlobId(TEST_BUCKET, "absent.txt", null)).thenReturn(absentId);
    when(mockTransformer.toBlobId(TEST_BUCKET, "broken.txt", null)).thenReturn(brokenId);
    stubDeleteBatches(
        mockStorage,
        id -> {
          if (id.equals(deniedId)) {
            return new StorageException(403, "caller lacks permission");
          }
          if (id.equals(brokenId)) {
            return new StorageException(503, "backend unavailable");
          }
          return id.equals(absentId) ? Boolean.FALSE : Boolean.TRUE;
        });

    BatchOperationException e =
        assertThrows(
            BatchOperationException.class,
            () ->
                gcpBlobStore.doDelete(
                    List.of(
                        new BlobIdentifier("ok.txt", null),
                        new BlobIdentifier("denied.txt", "42"),
                        new BlobIdentifier("absent.txt", null),
                        new BlobIdentifier("broken.txt", null))));

    assertEquals(Set.of("broken.txt", "denied.txt"), new HashSet<>(e.getFailedItemIds()));
    assertEquals(2, e.getFailures().size());
    Map<String, ItemFailure> byKey = new HashMap<>();
    e.getFailures().forEach(f -> byKey.put(f.getItemId(), f));
    ItemFailure broken = byKey.get("broken.txt");
    assertTrue(broken.getAttributes().isEmpty());
    assertEquals(UnknownException.class, broken.getException().getClass());
    assertTrue(broken.isRetryable());
    ItemFailure denied = byKey.get("denied.txt");
    assertEquals(Map.of(BlobIdentifier.VERSION_ID_ATTRIBUTE, "42"), denied.getAttributes());
    assertEquals(UnAuthorizedException.class, denied.getException().getClass());
    assertFalse(denied.isRetryable());
    assertFalse(e.isRetryable());
    assertFalse(e.getMessage().contains("caller lacks permission"));
  }

  @Test
  void testDoDelete_WithCollection_DuplicateKeysAreEachReported() {
    BlobId dup = BlobId.of(TEST_BUCKET, "dup.txt");
    when(mockTransformer.toBlobId(TEST_BUCKET, "dup.txt", null)).thenReturn(dup);
    List<List<BlobId>> submitted =
        stubDeleteBatches(mockStorage, id -> new StorageException(403, "denied"));

    BatchOperationException e =
        assertThrows(
            BatchOperationException.class,
            () ->
                gcpBlobStore.doDelete(
                    List.of(
                        new BlobIdentifier("dup.txt", null),
                        new BlobIdentifier("dup.txt", null))));

    assertEquals(List.of(List.of(dup, dup)), submitted);
    assertEquals(List.of("dup.txt", "dup.txt"), e.getFailedItemIds());
  }

  @Test
  void testMapException_BatchOperationExceptionPassesThrough() {
    BatchOperationException failure =
        new BatchOperationException(
            List.of(new ItemFailure("a.txt", new UnAuthorizedException("denied"))));

    assertSame(failure, gcpBlobStore.mapException(failure));
  }

  @Test
  void testDoDelete_WithCollection_SubmitFailurePropagatesUnwrapped() {
    BlobId id = BlobId.of(TEST_BUCKET, "key.txt");
    when(mockTransformer.toBlobId(TEST_BUCKET, "key.txt", null)).thenReturn(id);
    StorageBatch batch = mock(StorageBatch.class);
    StorageBatchResult<Boolean> result = mock(StorageBatchResult.class);
    when(batch.delete(any(BlobId.class))).thenReturn(result);
    StorageException requestFailure = new StorageException(500, "batch request failed");
    doThrow(requestFailure).when(batch).submit();
    when(mockStorage.batch()).thenReturn(batch);

    StorageException thrown =
        assertThrows(
            StorageException.class,
            () -> gcpBlobStore.doDelete(List.of(new BlobIdentifier("key.txt", null))));

    assertSame(requestFailure, thrown);
  }

  @Test
  void testDoDelete_WithCollection_PrefixScopedCredentials() {
    // Credentials that may list only under "org-1/" get a 403 when listing the bucket root.
    Storage.BlobListOption allowedPrefix = Storage.BlobListOption.prefix("org-1/key1");
    when(mockStorage.list(any(), any(Storage.BlobListOption[].class)))
        .thenAnswer(
            invocation -> {
              for (Object arg : invocation.getArguments()) {
                if (allowedPrefix.equals(arg)) {
                  return null;
                }
              }
              throw new StorageException(403, "Forbidden");
            });

    BlobId id1 = BlobId.of(TEST_BUCKET, "org-1/key1");
    BlobId id2 = BlobId.of(TEST_BUCKET, "org-1/key2");
    when(mockTransformer.toBlobId(TEST_BUCKET, "org-1/key1", null)).thenReturn(id1);
    when(mockTransformer.toBlobId(TEST_BUCKET, "org-1/key2", null)).thenReturn(id2);
    List<List<BlobId>> submitted = stubDeleteBatches(mockStorage, id -> !id.equals(id2));

    gcpBlobStore.doDelete(
        List.of(new BlobIdentifier("org-1/key1", null), new BlobIdentifier("org-1/key2", null)));

    assertEquals(List.of(List.of(id1, id2)), submitted);
  }

  @Test
  void testDoDelete_WithCollection_BucketNotFound() {
    BlobId id = BlobId.of(TEST_BUCKET, "key1");
    when(mockTransformer.toBlobId(TEST_BUCKET, "key1", null)).thenReturn(id);
    stubDeleteBatches(mockStorage, blobId -> Boolean.FALSE);
    when(mockStorage.list(any(), any(Storage.BlobListOption[].class)))
        .thenThrow(new StorageException(404, "Not Found"));

    assertThrows(
        ResourceNotFoundException.class,
        () -> gcpBlobStore.doDelete(List.of(new BlobIdentifier("key1", null))));
  }

  @Test
  void testDoCopy() {
    // Given
    CopyRequest copyRequest =
        CopyRequest.builder().srcKey("source-key").destKey("dest-key").build();

    CopyResponse expectedResponse =
        CopyResponse.builder().key(TEST_KEY).versionId(TEST_VERSION_ID).eTag(TEST_ETAG).build();

    when(mockTransformer.toCopyRequest(copyRequest)).thenReturn(mockCopyRequest);
    when(mockStorage.copy(mockCopyRequest)).thenReturn(mockCopyWriter);
    when(mockCopyWriter.getResult()).thenReturn(mockBlob);
    when(mockTransformer.toCopyResponse(mockBlob)).thenReturn(expectedResponse);

    // When
    CopyResponse response = gcpBlobStore.doCopy(copyRequest);

    // Then
    assertEquals(expectedResponse, response);
    verify(mockStorage).copy(mockCopyRequest);
    verify(mockTransformer).toCopyResponse(mockBlob);
  }

  @Test
  void testDoCopyFrom() {
    // Given
    CopyFromRequest copyFromRequest =
        CopyFromRequest.builder()
            .srcBucket("source-bucket")
            .srcKey("source-key")
            .destKey("dest-key")
            .build();

    CopyResponse expectedResponse =
        CopyResponse.builder().key(TEST_KEY).versionId(TEST_VERSION_ID).eTag(TEST_ETAG).build();

    when(mockTransformer.toCopyRequest(copyFromRequest)).thenReturn(mockCopyRequest);
    when(mockStorage.copy(mockCopyRequest)).thenReturn(mockCopyWriter);
    when(mockCopyWriter.getResult()).thenReturn(mockBlob);
    when(mockTransformer.toCopyResponse(mockBlob)).thenReturn(expectedResponse);

    // When
    CopyResponse response = gcpBlobStore.doCopyFrom(copyFromRequest);

    // Then
    assertEquals(expectedResponse, response);
    verify(mockStorage).copy(mockCopyRequest);
    verify(mockTransformer).toCopyResponse(mockBlob);
  }

  @Test
  void testDoGetMetadata() {
    // Given
    BlobMetadata expectedMetadata =
        BlobMetadata.builder().key(TEST_KEY).versionId(TEST_VERSION_ID).eTag(TEST_ETAG).build();

    when(mockTransformer.toBlobId(TEST_BUCKET, TEST_KEY, TEST_VERSION_ID)).thenReturn(mockBlobId);
    when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);
    when(mockTransformer.toBlobMetadata(mockBlob)).thenReturn(expectedMetadata);

    // When
    BlobMetadata metadata = gcpBlobStore.doGetMetadata(TEST_KEY, TEST_VERSION_ID);

    // Then
    assertEquals(expectedMetadata, metadata);
    verify(mockStorage).get(mockBlobId);
    verify(mockTransformer).toBlobMetadata(mockBlob);
  }

  @Test
  void testDoList_WithPrefix() {
    // Given
    ListBlobsRequest request = ListBlobsRequest.builder().withPrefix("test-prefix").build();

    List<Blob> mockBlobs = Arrays.asList(mockBlob, mockBlob);
    Page mockPage = mock(Page.class);
    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class)))
        .thenReturn(mockPage);
    when(mockPage.getValues()).thenReturn(mockBlobs);
    when(mockBlob.getName()).thenReturn("test-key-1", "test-key-2");
    when(mockBlob.getSize()).thenReturn(1024L, 2048L);

    // When
    var iterator = gcpBlobStore.doList(request);

    // Then
    assertTrue(iterator.hasNext());
    var blobInfo1 = iterator.next();
    assertEquals("test-key-1", blobInfo1.getKey());
    assertEquals(1024L, blobInfo1.getObjectSize());

    assertTrue(iterator.hasNext());
    var blobInfo2 = iterator.next();
    assertEquals("test-key-2", blobInfo2.getKey());
    assertEquals(2048L, blobInfo2.getObjectSize());

    assertFalse(iterator.hasNext());
  }

  @Test
  void testDoListBlobVersions_mapsCreatedAndArchivedAt() {
    // Given: two generations of the same key. The newer one is still current (no delete time);
    // the older one was superseded and carries a delete time that maps to archivedAt when the
    // opt-in delete-history view is requested.
    Instant currentCreated = Instant.parse("2024-01-03T00:00:00Z");
    Instant olderCreated = Instant.parse("2024-01-01T00:00:00Z");
    Instant olderDeleted = Instant.parse("2024-01-03T00:00:00Z");

    Blob currentGen = mock(Blob.class);
    when(currentGen.getName()).thenReturn(TEST_KEY);
    when(currentGen.getGeneration()).thenReturn(2L);
    when(currentGen.getEtag()).thenReturn("etag-2");
    when(currentGen.getSize()).thenReturn(200L);
    when(currentGen.getCreateTimeOffsetDateTime())
        .thenReturn(currentCreated.atOffset(java.time.ZoneOffset.UTC));
    when(currentGen.getDeleteTimeOffsetDateTime()).thenReturn(null);

    Blob olderGen = mock(Blob.class);
    when(olderGen.getName()).thenReturn(TEST_KEY);
    when(olderGen.getGeneration()).thenReturn(1L);
    when(olderGen.getEtag()).thenReturn("etag-1");
    when(olderGen.getSize()).thenReturn(100L);
    when(olderGen.getCreateTimeOffsetDateTime())
        .thenReturn(olderCreated.atOffset(java.time.ZoneOffset.UTC));
    when(olderGen.getDeleteTimeOffsetDateTime())
        .thenReturn(olderDeleted.atOffset(java.time.ZoneOffset.UTC));

    Page mockPage = mock(Page.class);
    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class)))
        .thenReturn(mockPage);
    when(mockPage.iterateAll()).thenReturn(Arrays.asList(currentGen, olderGen));

    // When: opt-in delete-history view is requested.
    var iterator =
        gcpBlobStore.doListBlobVersions(
            ListBlobVersionsRequest.builder().withKey(TEST_KEY).withIncludeArchived(true).build());

    // Then
    assertTrue(iterator.hasNext());
    BlobMetadata current = iterator.next();
    assertEquals("2", current.getVersionId());
    assertEquals(currentCreated, current.getCreatedTime());
    assertNull(current.getArchivedAt());
    assertFalse(current.isArchived());

    assertTrue(iterator.hasNext());
    BlobMetadata older = iterator.next();
    assertEquals("1", older.getVersionId());
    assertEquals(olderCreated, older.getCreatedTime());
    assertEquals(olderDeleted, older.getArchivedAt());
    assertFalse(older.isArchived());

    assertFalse(iterator.hasNext());
  }

  @Test
  void testDoListBlobVersions_defaultOmitsArchivedAt() {
    // A superseded generation carries a delete time, but the default listing (flag off) must not
    // derive archivedAt from it, matching the backward-compatible contract.
    Instant olderCreated = Instant.parse("2024-01-01T00:00:00Z");
    Instant olderDeleted = Instant.parse("2024-01-03T00:00:00Z");

    Blob olderGen = mock(Blob.class);
    when(olderGen.getName()).thenReturn(TEST_KEY);
    when(olderGen.getGeneration()).thenReturn(1L);
    when(olderGen.getEtag()).thenReturn("etag-1");
    when(olderGen.getSize()).thenReturn(100L);
    when(olderGen.getCreateTimeOffsetDateTime())
        .thenReturn(olderCreated.atOffset(java.time.ZoneOffset.UTC));
    when(olderGen.getDeleteTimeOffsetDateTime())
        .thenReturn(olderDeleted.atOffset(java.time.ZoneOffset.UTC));

    Page mockPage = mock(Page.class);
    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class)))
        .thenReturn(mockPage);
    when(mockPage.iterateAll()).thenReturn(Arrays.asList(olderGen));

    var iterator =
        gcpBlobStore.doListBlobVersions(
            ListBlobVersionsRequest.builder().withKey(TEST_KEY).build());

    assertTrue(iterator.hasNext());
    BlobMetadata older = iterator.next();
    assertEquals("1", older.getVersionId());
    assertEquals(olderCreated, older.getCreatedTime());
    assertNull(older.getArchivedAt());
    assertFalse(iterator.hasNext());
  }

  @Test
  void testDoListBlobVersions_filtersSiblingKeys() {
    // GCS prefix listing can over-fetch; only the exact key must be returned.
    Blob exact = mock(Blob.class);
    when(exact.getName()).thenReturn(TEST_KEY);
    when(exact.getGeneration()).thenReturn(1L);
    when(exact.getCreateTimeOffsetDateTime())
        .thenReturn(Instant.parse("2024-01-01T00:00:00Z").atOffset(java.time.ZoneOffset.UTC));

    Blob sibling = mock(Blob.class);
    lenient().when(sibling.getName()).thenReturn(TEST_KEY + "-extra");

    Page mockPage = mock(Page.class);
    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class)))
        .thenReturn(mockPage);
    when(mockPage.iterateAll()).thenReturn(Arrays.asList(exact, sibling));

    var iterator =
        gcpBlobStore.doListBlobVersions(
            ListBlobVersionsRequest.builder().withKey(TEST_KEY).build());

    assertTrue(iterator.hasNext());
    assertEquals(TEST_KEY, iterator.next().getKey());
    assertFalse(iterator.hasNext());
  }

  @Test
  void testDoList_WithPrefixAndDelimiter() {
    // Given
    ListBlobsRequest request =
        ListBlobsRequest.builder().withPrefix("test-prefix").withDelimiter("/").build();

    Page mockPage = mock(Page.class);
    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class)))
        .thenReturn(mockPage);
    when(mockPage.getValues()).thenReturn(Collections.emptyList());

    // When
    var iterator = gcpBlobStore.doList(request);

    // Then
    assertFalse(iterator.hasNext());
  }

  @Test
  void testDoList_DirectoryBlobIsFiltered() {
    // Given
    ListBlobsRequest request = ListBlobsRequest.builder().withPrefix("test-prefix/").build();

    Blob dirBlob = mock(Blob.class);
    when(dirBlob.isDirectory()).thenReturn(true);

    Page mockPage = mock(Page.class);
    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class)))
        .thenReturn(mockPage);
    when(mockPage.getValues()).thenReturn(Collections.singletonList(dirBlob));

    // When
    var iterator = gcpBlobStore.doList(request);

    // Then
    assertFalse(iterator.hasNext());
  }

  @Test
  void testDoList_MixedBlobsAndDirectoryBlobsFiltered() {
    // Given
    ListBlobsRequest request = ListBlobsRequest.builder().withPrefix("test-prefix/").build();

    Blob realBlob1 = mock(Blob.class);
    Blob dirBlob = mock(Blob.class);
    Blob realBlob2 = mock(Blob.class);
    when(realBlob1.isDirectory()).thenReturn(false);
    when(realBlob1.getName()).thenReturn("test-prefix/real-1");
    when(realBlob1.getSize()).thenReturn(100L);
    when(dirBlob.isDirectory()).thenReturn(true);
    when(realBlob2.isDirectory()).thenReturn(false);
    when(realBlob2.getName()).thenReturn("test-prefix/real-2");
    when(realBlob2.getSize()).thenReturn(200L);

    Page mockPage = mock(Page.class);
    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class)))
        .thenReturn(mockPage);
    when(mockPage.getValues()).thenReturn(Arrays.asList(realBlob1, dirBlob, realBlob2));

    // When
    var iterator = gcpBlobStore.doList(request);

    // Then
    assertTrue(iterator.hasNext());
    var info1 = iterator.next();
    assertEquals("test-prefix/real-1", info1.getKey());
    assertEquals(100L, info1.getObjectSize());

    assertTrue(iterator.hasNext());
    var info2 = iterator.next();
    assertEquals("test-prefix/real-2", info2.getKey());
    assertEquals(200L, info2.getObjectSize());

    assertFalse(iterator.hasNext());
  }

  @Test
  void testDoList_AllDirectoryBlobsFiltered() {
    // Given
    ListBlobsRequest request = ListBlobsRequest.builder().withPrefix("test-prefix/").build();

    Blob dir1 = mock(Blob.class);
    Blob dir2 = mock(Blob.class);
    when(dir1.isDirectory()).thenReturn(true);
    when(dir2.isDirectory()).thenReturn(true);

    Page mockPage = mock(Page.class);
    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class)))
        .thenReturn(mockPage);
    when(mockPage.getValues()).thenReturn(Arrays.asList(dir1, dir2));

    // When
    var iterator = gcpBlobStore.doList(request);

    // Then
    assertFalse(iterator.hasNext());
  }

  @Test
  void testDoList_WithDelimiter_DirectoryBlobIsFiltered() {
    // Given
    ListBlobsRequest request =
        ListBlobsRequest.builder().withPrefix("test-prefix/").withDelimiter("/").build();

    Blob dirBlob = mock(Blob.class);
    when(dirBlob.isDirectory()).thenReturn(true);

    Page mockPage = mock(Page.class);
    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class)))
        .thenReturn(mockPage);
    when(mockPage.getValues()).thenReturn(Collections.singletonList(dirBlob));

    // When
    var iterator = gcpBlobStore.doList(request);

    // Then
    assertFalse(iterator.hasNext());
  }

  @Test
  void testDoList_WithDelimiter_MixedBlobsFiltered() {
    // Given
    ListBlobsRequest request =
        ListBlobsRequest.builder().withPrefix("test-prefix/").withDelimiter("/").build();

    Blob realBlob1 = mock(Blob.class);
    Blob dirBlob = mock(Blob.class);
    Blob realBlob2 = mock(Blob.class);
    when(realBlob1.isDirectory()).thenReturn(false);
    when(realBlob1.getName()).thenReturn("test-prefix/real-1");
    when(realBlob1.getSize()).thenReturn(100L);
    when(dirBlob.isDirectory()).thenReturn(true);
    when(realBlob2.isDirectory()).thenReturn(false);
    when(realBlob2.getName()).thenReturn("test-prefix/real-2");
    when(realBlob2.getSize()).thenReturn(200L);

    Page mockPage = mock(Page.class);
    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class)))
        .thenReturn(mockPage);
    when(mockPage.getValues()).thenReturn(Arrays.asList(realBlob1, dirBlob, realBlob2));

    // When
    var iterator = gcpBlobStore.doList(request);

    // Then
    assertTrue(iterator.hasNext());
    var info1 = iterator.next();
    assertEquals("test-prefix/real-1", info1.getKey());
    assertEquals(100L, info1.getObjectSize());

    assertTrue(iterator.hasNext());
    var info2 = iterator.next();
    assertEquals("test-prefix/real-2", info2.getKey());
    assertEquals(200L, info2.getObjectSize());

    assertFalse(iterator.hasNext());
  }

  @Test
  void testDoList_IncludesCommonPrefixesWithoutRequestingFolders() {
    ListBlobsRequest request =
        ListBlobsRequest.builder()
            .withPrefix("test-prefix")
            .withDelimiter("-")
            .withIncludeCommonPrefixes(true)
            .build();

    Blob commonPrefix = mock(Blob.class);
    when(commonPrefix.isDirectory()).thenReturn(true);
    when(commonPrefix.getName()).thenReturn("test-prefix-directory-");
    Page mockPage = mock(Page.class);
    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class)))
        .thenReturn(mockPage);
    when(mockPage.getValues()).thenReturn(List.of(commonPrefix));

    Iterator<com.salesforce.multicloudj.blob.driver.BlobInfo> iterator =
        gcpBlobStore.doList(request);

    assertTrue(iterator.hasNext());
    com.salesforce.multicloudj.blob.driver.BlobInfo result = iterator.next();
    assertEquals("test-prefix-directory-", result.getKey());
    assertTrue(result.isCommonPrefix());
    assertFalse(iterator.hasNext());

    ArgumentCaptor<Storage.BlobListOption[]> optionsCaptor =
        ArgumentCaptor.forClass(Storage.BlobListOption[].class);
    verify(mockStorage).list(eq(TEST_BUCKET), optionsCaptor.capture());
    assertTrue(
        Arrays.asList(optionsCaptor.getValue())
            .contains(Storage.BlobListOption.includeFolders(false)));
    assertFalse(
        Arrays.asList(optionsCaptor.getValue())
            .contains(Storage.BlobListOption.includeFolders(true)));
  }

  @Test
  void testDoList_DirectoryBlobsAtBoundariesFiltered() {
    // Given
    ListBlobsRequest request = ListBlobsRequest.builder().withPrefix("test-prefix/").build();

    Blob leadingDir = mock(Blob.class);
    Blob realBlob = mock(Blob.class);
    Blob trailingDir = mock(Blob.class);
    when(leadingDir.isDirectory()).thenReturn(true);
    when(realBlob.isDirectory()).thenReturn(false);
    when(realBlob.getName()).thenReturn("test-prefix/only-real");
    when(realBlob.getSize()).thenReturn(512L);
    when(trailingDir.isDirectory()).thenReturn(true);

    Page mockPage = mock(Page.class);
    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class)))
        .thenReturn(mockPage);
    when(mockPage.getValues()).thenReturn(Arrays.asList(leadingDir, realBlob, trailingDir));

    // When
    var iterator = gcpBlobStore.doList(request);

    // Then
    assertTrue(iterator.hasNext());
    var info = iterator.next();
    assertEquals("test-prefix/only-real", info.getKey());
    assertEquals(512L, info.getObjectSize());
    assertFalse(iterator.hasNext());
  }

  @Test
  void testDoListPage() {
    // Given
    ListBlobsPageRequest request =
        ListBlobsPageRequest.builder()
            .withPrefix("test-prefix")
            .withDelimiter("/")
            .withPaginationToken("next-token")
            .withMaxResults(50)
            .build();

    java.time.OffsetDateTime updateTime1 = java.time.OffsetDateTime.now();
    java.time.OffsetDateTime updateTime2 = updateTime1.plusSeconds(100);

    // Create separate mock blobs for each result
    Blob mockBlob1 = mock(Blob.class);
    Blob mockBlob2 = mock(Blob.class);
    List<Blob> mockBlobs = Arrays.asList(mockBlob1, mockBlob2);
    Page mockPage = mock(Page.class);
    Storage.BlobListOption[] mockOptions = new Storage.BlobListOption[0];

    when(mockTransformer.toBlobListOptions(request)).thenReturn(mockOptions);
    doReturn(mockPage).when(mockStorage).list(eq(TEST_BUCKET), mockOptions);
    when(mockPage.getValues()).thenReturn(mockBlobs);
    when(mockPage.hasNextPage()).thenReturn(true);
    when(mockPage.getNextPageToken()).thenReturn("next-page-token");
    // Real blobs — not virtual directories
    when(mockBlob1.isDirectory()).thenReturn(false);
    when(mockBlob1.getName()).thenReturn("test-prefixkey-1");
    when(mockBlob1.getSize()).thenReturn(1024L);
    when(mockBlob1.getUpdateTimeOffsetDateTime()).thenReturn(updateTime1);
    when(mockBlob2.isDirectory()).thenReturn(false);
    when(mockBlob2.getName()).thenReturn("test-prefixkey-2");
    when(mockBlob2.getSize()).thenReturn(2048L);
    when(mockBlob2.getUpdateTimeOffsetDateTime()).thenReturn(updateTime2);

    // When
    ListBlobsPageResponse response = gcpBlobStore.listPage(request);

    // Then
    assertNotNull(response);
    assertEquals(2, response.getBlobs().size());
    assertEquals(0, response.getCommonPrefixes().size());
    assertTrue(response.isTruncated());
    assertEquals("next-page-token", response.getNextPageToken());

    // Verify first and second blob
    assertEquals("test-prefixkey-1", response.getBlobs().get(0).getKey());
    assertEquals(1024L, response.getBlobs().get(0).getObjectSize());
    assertEquals(updateTime1.toInstant(), response.getBlobs().get(0).getLastModified());
    assertEquals("test-prefixkey-2", response.getBlobs().get(1).getKey());
    assertEquals(2048L, response.getBlobs().get(1).getObjectSize());
    assertEquals(updateTime2.toInstant(), response.getBlobs().get(1).getLastModified());
  }

  @Test
  void testDoListPageEmpty() {
    // Given
    ListBlobsPageRequest request = ListBlobsPageRequest.builder().build();
    Page mockPage = mock(Page.class);
    Storage.BlobListOption[] mockOptions = new Storage.BlobListOption[0];

    when(mockTransformer.toBlobListOptions(request)).thenReturn(mockOptions);
    doReturn(mockPage).when(mockStorage).list(eq(TEST_BUCKET), mockOptions);
    when(mockPage.getValues()).thenReturn(Collections.emptyList());
    when(mockPage.hasNextPage()).thenReturn(false);
    when(mockPage.getNextPageToken()).thenReturn(null);

    // When
    ListBlobsPageResponse response = gcpBlobStore.listPage(request);

    // Then
    assertNotNull(response);
    assertEquals(0, response.getBlobs().size());
    assertEquals(0, response.getCommonPrefixes().size());
    assertEquals(false, response.isTruncated());
    assertNull(response.getNextPageToken());
  }

  @Test
  void testDoListPageWithPagination() {
    // Given - Test pagination with multiple pages
    ListBlobsPageRequest request =
        ListBlobsPageRequest.builder().withPrefix("test-prefix").withMaxResults(2).build();

    // Create separate mock blobs for each result
    Blob mockBlob1 = mock(Blob.class);
    Blob mockBlob2 = mock(Blob.class);
    List<Blob> mockBlobs = Arrays.asList(mockBlob1, mockBlob2);
    Page mockPage = mock(Page.class);
    Storage.BlobListOption[] mockOptions = new Storage.BlobListOption[0];

    when(mockTransformer.toBlobListOptions(request)).thenReturn(mockOptions);
    doReturn(mockPage).when(mockStorage).list(eq(TEST_BUCKET), mockOptions);
    when(mockPage.getValues()).thenReturn(mockBlobs);
    when(mockPage.hasNextPage()).thenReturn(true);
    when(mockPage.getNextPageToken()).thenReturn("next-page-token");
    // Real blobs — not virtual directories
    when(mockBlob1.isDirectory()).thenReturn(false);
    when(mockBlob1.getName()).thenReturn("test-prefixkey-1");
    when(mockBlob1.getSize()).thenReturn(1024L);
    when(mockBlob2.isDirectory()).thenReturn(false);
    when(mockBlob2.getName()).thenReturn("test-prefixkey-2");
    when(mockBlob2.getSize()).thenReturn(2048L);

    // When
    ListBlobsPageResponse response = gcpBlobStore.listPage(request);

    // Then
    assertNotNull(response);
    assertEquals(2, response.getBlobs().size());
    assertEquals(0, response.getCommonPrefixes().size());
    assertTrue(response.isTruncated(), "Response should be truncated when hasNextPage is true");
    assertEquals("next-page-token", response.getNextPageToken());

    // Verify first and second blob
    assertEquals("test-prefixkey-1", response.getBlobs().get(0).getKey());
    assertEquals(1024L, response.getBlobs().get(0).getObjectSize());
    assertEquals("test-prefixkey-2", response.getBlobs().get(1).getKey());
    assertEquals(2048L, response.getBlobs().get(1).getObjectSize());
  }

  @Test
  void testDoListPage_WithCommonPrefixes() {
    // Given
    ListBlobsPageRequest request =
        ListBlobsPageRequest.builder().withDelimiter("/").build();

    Blob dirBlob1 = mock(Blob.class);
    Blob dirBlob2 = mock(Blob.class);
    List<Blob> mockBlobs = Arrays.asList(dirBlob1, dirBlob2);
    Page mockPage = mock(Page.class);
    Storage.BlobListOption[] mockOptions = new Storage.BlobListOption[0];

    when(mockTransformer.toBlobListOptions(request)).thenReturn(mockOptions);
    doReturn(mockPage).when(mockStorage).list(eq(TEST_BUCKET), mockOptions);
    when(mockPage.getValues()).thenReturn(mockBlobs);
    when(mockPage.hasNextPage()).thenReturn(false);
    when(mockPage.getNextPageToken()).thenReturn(null);
    // Virtual directory entries
    when(dirBlob1.isDirectory()).thenReturn(true);
    when(dirBlob1.getName()).thenReturn("dir1/");
    when(dirBlob2.isDirectory()).thenReturn(true);
    when(dirBlob2.getName()).thenReturn("dir2/");

    // When
    ListBlobsPageResponse response = gcpBlobStore.listPage(request);

    // Then
    assertNotNull(response);
    assertEquals(0, response.getBlobs().size());
    assertEquals(List.of("dir1/", "dir2/"), response.getCommonPrefixes());
    assertFalse(response.isTruncated());
  }

  @Test
  void testDoListPage_WithBothBlobsAndPrefixes() {
    // Given
    ListBlobsPageRequest request =
        ListBlobsPageRequest.builder().withDelimiter("/").build();

    Blob realBlob = mock(Blob.class);
    Blob dirBlob = mock(Blob.class);
    List<Blob> mockBlobs = Arrays.asList(dirBlob, realBlob);
    Page mockPage = mock(Page.class);
    Storage.BlobListOption[] mockOptions = new Storage.BlobListOption[0];

    when(mockTransformer.toBlobListOptions(request)).thenReturn(mockOptions);
    doReturn(mockPage).when(mockStorage).list(eq(TEST_BUCKET), mockOptions);
    when(mockPage.getValues()).thenReturn(mockBlobs);
    when(mockPage.hasNextPage()).thenReturn(false);
    when(mockPage.getNextPageToken()).thenReturn(null);
    // Virtual directory entry
    when(dirBlob.isDirectory()).thenReturn(true);
    when(dirBlob.getName()).thenReturn("dir1/");
    // Real blob
    when(realBlob.isDirectory()).thenReturn(false);
    when(realBlob.getName()).thenReturn("root.txt");
    when(realBlob.getSize()).thenReturn(512L);
    when(realBlob.getUpdateTimeOffsetDateTime()).thenReturn(null);

    // When
    ListBlobsPageResponse response = gcpBlobStore.listPage(request);

    // Then
    assertNotNull(response);
    assertEquals(1, response.getBlobs().size());
    assertEquals("root.txt", response.getBlobs().get(0).getKey());
    assertEquals(List.of("dir1/"), response.getCommonPrefixes());
  }

  @Test
  void testDoListPage_WithOnlyPrefixes() {
    // Given
    ListBlobsPageRequest request =
        ListBlobsPageRequest.builder().withDelimiter("/").withMaxResults(5).build();

    Blob d1 = mock(Blob.class);
    Blob d2 = mock(Blob.class);
    Blob d3 = mock(Blob.class);
    Page mockPage = mock(Page.class);
    Storage.BlobListOption[] mockOptions = new Storage.BlobListOption[0];

    when(mockTransformer.toBlobListOptions(request)).thenReturn(mockOptions);
    doReturn(mockPage).when(mockStorage).list(eq(TEST_BUCKET), mockOptions);
    when(mockPage.getValues()).thenReturn(Arrays.asList(d1, d2, d3));
    when(mockPage.hasNextPage()).thenReturn(false);
    when(mockPage.getNextPageToken()).thenReturn(null);
    when(d1.isDirectory()).thenReturn(true);
    when(d1.getName()).thenReturn("a/");
    when(d2.isDirectory()).thenReturn(true);
    when(d2.getName()).thenReturn("b/");
    when(d3.isDirectory()).thenReturn(true);
    when(d3.getName()).thenReturn("c/");

    // When
    ListBlobsPageResponse response = gcpBlobStore.listPage(request);

    // Then
    assertNotNull(response);
    assertEquals(0, response.getBlobs().size());
    assertEquals(List.of("a/", "b/", "c/"), response.getCommonPrefixes());
    assertFalse(response.isTruncated());
  }

  @Test
  void testDoListPage_CommonPrefixesEmptyWhenNoDirectoryBlobs() {
    // Given
    ListBlobsPageRequest request =
        ListBlobsPageRequest.builder().withPrefix("data/").build();

    Blob realBlob = mock(Blob.class);
    Page mockPage = mock(Page.class);
    Storage.BlobListOption[] mockOptions = new Storage.BlobListOption[0];

    when(mockTransformer.toBlobListOptions(request)).thenReturn(mockOptions);
    doReturn(mockPage).when(mockStorage).list(eq(TEST_BUCKET), mockOptions);
    when(mockPage.getValues()).thenReturn(List.of(realBlob));
    when(mockPage.hasNextPage()).thenReturn(false);
    when(mockPage.getNextPageToken()).thenReturn(null);
    when(realBlob.isDirectory()).thenReturn(false);
    when(realBlob.getName()).thenReturn("data/file.txt");
    when(realBlob.getSize()).thenReturn(10L);
    when(realBlob.getUpdateTimeOffsetDateTime()).thenReturn(null);

    // When
    ListBlobsPageResponse response = gcpBlobStore.listPage(request);

    // Then
    assertNotNull(response);
    assertEquals(1, response.getBlobs().size());
    assertNotNull(response.getCommonPrefixes());
    assertEquals(0, response.getCommonPrefixes().size());
  }

  @Test
  void testDoGetTags_FiltersAndStripsPrefix() {
    when(mockTransformer.toBlobId(TEST_KEY, null)).thenReturn(mockBlobId);
    when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);
    Map<String, String> metadata = new HashMap<>();
    metadata.put("gcp-tag-env", "prod");
    metadata.put("gcp-tag-team", "sre");
    metadata.put("unrelated", "keep");
    metadata.put("gcp-tag-empty", null);
    when(mockBlob.getMetadata()).thenReturn(metadata);

    Map<String, String> tags = gcpBlobStore.doGetTags(TEST_KEY);

    assertEquals(2, tags.size());
    assertEquals("prod", tags.get("env"));
    assertEquals("sre", tags.get("team"));
  }

  @Test
  void testDoGetTags_NoMetadataReturnsEmpty() {
    when(mockTransformer.toBlobId(TEST_KEY, null)).thenReturn(mockBlobId);
    when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);
    when(mockBlob.getMetadata()).thenReturn(null);

    Map<String, String> tags = gcpBlobStore.doGetTags(TEST_KEY);
    assertTrue(tags.isEmpty());
  }

  @Test
  void testDoSetTags_ReplacesPrefixedKeepsOthers() {
    when(mockTransformer.toBlobId(TEST_KEY, null)).thenReturn(mockBlobId);
    when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);

    Map<String, String> existing = new HashMap<>();
    existing.put("owner", "alice");
    existing.put("gcp-tag-old", "toRemove");
    when(mockBlob.getMetadata()).thenReturn(existing);

    // Mock builder chain to capture metadata map
    Blob.Builder mockBuilder = mock(Blob.Builder.class);
    Blob updatedBlob = mock(Blob.class);
    ArgumentCaptor<Map<String, String>> mdCaptor = ArgumentCaptor.forClass(Map.class);
    when(mockBlob.toBuilder()).thenReturn(mockBuilder);
    when(mockBuilder.setMetadata(mdCaptor.capture())).thenReturn(mockBuilder);
    when(mockBuilder.build()).thenReturn(updatedBlob);

    Map<String, String> newTags = Map.of("tag1", "v1", "tag2", "v2");

    gcpBlobStore.doSetTags(TEST_KEY, newTags);

    verify(mockStorage)
        .update(updatedBlob, Storage.BlobTargetOption.generationMatch(),
            Storage.BlobTargetOption.metagenerationMatch());
    Map<String, String> finalMd = mdCaptor.getValue();
    assertEquals("alice", finalMd.get("owner"));
    assertNull(finalMd.get("gcp-tag-old")); // Old tag key is set to null to remove it
    assertEquals("v1", finalMd.get("gcp-tag-tag1"));
    assertEquals("v2", finalMd.get("gcp-tag-tag2"));
  }

  @Test
  void testDoSetTags_EmptyMapRemovesAllPrefixed() {
    when(mockTransformer.toBlobId(TEST_KEY, null)).thenReturn(mockBlobId);
    when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);

    Map<String, String> existing = new HashMap<>();
    existing.put("gcp-tag-a", "1");
    existing.put("gcp-tag-b", "2");
    existing.put("keep", "x");
    when(mockBlob.getMetadata()).thenReturn(existing);

    Blob.Builder mockBuilder = mock(Blob.Builder.class);
    Blob updatedBlob = mock(Blob.class);
    ArgumentCaptor<Map<String, String>> mdCaptor = ArgumentCaptor.forClass(Map.class);
    when(mockBlob.toBuilder()).thenReturn(mockBuilder);
    when(mockBuilder.setMetadata(mdCaptor.capture())).thenReturn(mockBuilder);
    when(mockBuilder.build()).thenReturn(updatedBlob);

    gcpBlobStore.doSetTags(TEST_KEY, Collections.emptyMap());

    verify(mockStorage)
        .update(updatedBlob, Storage.BlobTargetOption.generationMatch(),
            Storage.BlobTargetOption.metagenerationMatch());
    Map<String, String> finalMd = mdCaptor.getValue();
    assertEquals("x", finalMd.get("keep"));
    assertNull(finalMd.get("gcp-tag-a")); // Old tag key is set to null to remove it
    assertNull(finalMd.get("gcp-tag-b")); // Old tag key is set to null to remove it
  }

  @Test
  void testDoSetTags_ExpirationTagStampsCustomTimeDaysFromCreation() {
    when(mockTransformer.toBlobId(TEST_KEY, null)).thenReturn(mockBlobId);
    when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);
    when(mockBlob.getMetadata()).thenReturn(new HashMap<>());
    // The object was created 5 days ago; the custom time must anchor to creation, not now
    OffsetDateTime creationTime = OffsetDateTime.now(ZoneOffset.UTC).minusDays(5);
    when(mockBlob.getCreateTimeOffsetDateTime()).thenReturn(creationTime);

    Blob.Builder mockBuilder = mock(Blob.Builder.class);
    Blob updatedBlob = mock(Blob.class);
    when(mockBlob.toBuilder()).thenReturn(mockBuilder);
    when(mockBuilder.setMetadata(anyMap())).thenReturn(mockBuilder);
    when(mockBuilder.build()).thenReturn(updatedBlob);

    gcpBlobStore.doSetTags(TEST_KEY, Map.of(GcpConstants.LIFECYCLE_EXPIRATION_TAG_KEY, "30"));

    // The reserved tag stamps a custom time 30 days after creation so the daysSinceCustomTime
    // bucket rule expires the object the tagged number of days after it was created
    verify(mockBuilder).setCustomTimeOffsetDateTime(creationTime.plusDays(30));
    verify(mockStorage)
        .update(updatedBlob, Storage.BlobTargetOption.generationMatch(),
            Storage.BlobTargetOption.metagenerationMatch());
  }

  @Test
  void testDoSetTags_NeverExpirationTagDoesNotStampCustomTime() {
    when(mockTransformer.toBlobId(TEST_KEY, null)).thenReturn(mockBlobId);
    when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);
    when(mockBlob.getMetadata()).thenReturn(new HashMap<>());

    Blob.Builder mockBuilder = mock(Blob.Builder.class);
    Blob updatedBlob = mock(Blob.class);
    when(mockBlob.toBuilder()).thenReturn(mockBuilder);
    when(mockBuilder.setMetadata(anyMap())).thenReturn(mockBuilder);
    when(mockBuilder.build()).thenReturn(updatedBlob);

    // A non-numeric "never expire" sentinel is stored verbatim but marks no expiration
    gcpBlobStore.doSetTags(TEST_KEY, Map.of(GcpConstants.LIFECYCLE_EXPIRATION_TAG_KEY, "Never"));

    verify(mockBuilder, never()).setCustomTimeOffsetDateTime(any());
    verify(mockStorage)
        .update(updatedBlob, Storage.BlobTargetOption.generationMatch(),
            Storage.BlobTargetOption.metagenerationMatch());
  }

  @Test
  void testDoSetTags_OrdinaryTagsPreserveCustomTime() {
    when(mockTransformer.toBlobId(TEST_KEY, null)).thenReturn(mockBlobId);
    when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);
    when(mockBlob.getMetadata()).thenReturn(new HashMap<>());

    Blob.Builder mockBuilder = mock(Blob.Builder.class);
    Blob updatedBlob = mock(Blob.class);
    when(mockBlob.toBuilder()).thenReturn(mockBuilder);
    when(mockBuilder.setMetadata(anyMap())).thenReturn(mockBuilder);
    when(mockBuilder.build()).thenReturn(updatedBlob);

    // New tag set no longer contains the reserved tag
    gcpBlobStore.doSetTags(TEST_KEY, Map.of("owner", "alice"));

    verify(mockBuilder, never()).setCustomTimeOffsetDateTime(any());
    verify(mockStorage)
        .update(updatedBlob, Storage.BlobTargetOption.generationMatch(),
            Storage.BlobTargetOption.metagenerationMatch());
  }

  @Test
  void testDoDeleteTags_RemovesPrefixedKeepsOthers() {
    when(mockTransformer.toBlobId(TEST_KEY, null)).thenReturn(mockBlobId);
    when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);

    Map<String, String> existing = new HashMap<>();
    existing.put("gcp-tag-a", "1");
    existing.put("gcp-tag-" + GcpConstants.LIFECYCLE_EXPIRATION_TAG_KEY, "30");
    existing.put("owner", "alice");
    when(mockBlob.getMetadata()).thenReturn(existing);

    Blob.Builder mockBuilder = mock(Blob.Builder.class);
    Blob updatedBlob = mock(Blob.class);
    ArgumentCaptor<Map<String, String>> mdCaptor = ArgumentCaptor.forClass(Map.class);
    when(mockBlob.toBuilder()).thenReturn(mockBuilder);
    when(mockBuilder.setMetadata(mdCaptor.capture())).thenReturn(mockBuilder);
    when(mockBuilder.build()).thenReturn(updatedBlob);

    gcpBlobStore.doDeleteTags(TEST_KEY);

    verify(mockStorage)
        .update(updatedBlob, Storage.BlobTargetOption.generationMatch(),
            Storage.BlobTargetOption.metagenerationMatch());
    Map<String, String> finalMd = mdCaptor.getValue();
    assertEquals("alice", finalMd.get("owner"));
    assertTrue(finalMd.containsKey("gcp-tag-a"));
    assertNull(finalMd.get("gcp-tag-a"));
    assertNull(finalMd.get("gcp-tag-" + GcpConstants.LIFECYCLE_EXPIRATION_TAG_KEY));
    verify(mockBuilder, never()).setCustomTimeOffsetDateTime(any());
  }

  @Test
  void testDoDeleteTags_NoTagsSkipsUpdate() {
    when(mockTransformer.toBlobId(TEST_KEY, null)).thenReturn(mockBlobId);
    when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);
    when(mockBlob.getMetadata()).thenReturn(Map.of("owner", "alice"));

    gcpBlobStore.doDeleteTags(TEST_KEY);

    verify(mockStorage, never()).update(any(BlobInfo.class));
  }

  @Test
  void testDoDeleteTags_NoMetadataSkipsUpdate() {
    when(mockTransformer.toBlobId(TEST_KEY, null)).thenReturn(mockBlobId);
    when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);
    when(mockBlob.getMetadata()).thenReturn(null);

    gcpBlobStore.doDeleteTags(TEST_KEY);

    verify(mockStorage, never()).update(any(BlobInfo.class));
  }

  @Test
  void testDoDeleteTags_MissingBlobThrowsResourceNotFound() {
    when(mockTransformer.toBlobId(TEST_KEY, null)).thenReturn(mockBlobId);
    when(mockStorage.get(mockBlobId)).thenReturn(null);

    assertThrows(ResourceNotFoundException.class, () -> gcpBlobStore.doDeleteTags(TEST_KEY));
    verify(mockStorage, never()).update(any(BlobInfo.class));
  }

  @Test
  void testDoSetTags_RewriteKeepsOriginalExpirationAnchor() throws Exception {
    OffsetDateTime original = OffsetDateTime.parse("2026-01-01T00:00:00Z");
    String anchorKey = "multicloudj-expiration-anchor";
    BlobId id = BlobId.of(TEST_BUCKET, TEST_KEY);
    when(mockTransformer.toBlobId(TEST_KEY, null)).thenReturn(id);
    Blob initial =
        tagLifecycleSnapshot(
            1L,
            original,
            original.plusDays(30),
            Map.of("gcp-tag-expiration-days", "30", "owner", "alice"));
    when(mockStorage.get(id)).thenReturn(initial);
    when(mockStorage.copy(any(Storage.CopyRequest.class))).thenReturn(mockCopyWriter);

    gcpBlobStore.doSetTags(TEST_KEY, Map.of("expiration-days", "10"));

    ArgumentCaptor<Storage.CopyRequest> copies = ArgumentCaptor.forClass(Storage.CopyRequest.class);
    verify(mockStorage).copy(copies.capture());
    BlobInfo shortened = copies.getValue().getTarget();
    assertEquals(original.plusDays(10), shortened.getCustomTimeOffsetDateTime());
    assertEquals(original.toString(), shortened.getMetadata().get(anchorKey));
    Blob rewritten =
        tagLifecycleSnapshot(
            2L,
            original.plusDays(5),
            shortened.getCustomTimeOffsetDateTime(),
            shortened.getMetadata());
    when(mockStorage.get(id)).thenReturn(rewritten);

    gcpBlobStore.doSetTags(TEST_KEY, Map.of("expiration-days", "10", "team", "sdk"));

    ArgumentCaptor<BlobInfo> updates = ArgumentCaptor.forClass(BlobInfo.class);
    verify(mockStorage).update(updates.capture(), any(Storage.BlobTargetOption[].class));
    assertEquals(original.plusDays(10), updates.getValue().getCustomTimeOffsetDateTime());
    assertEquals("sdk", updates.getValue().getMetadata().get("gcp-tag-team"));
    verify(mockStorage, times(1)).copy(any(Storage.CopyRequest.class));

    gcpBlobStore.doSetTags(TEST_KEY, Map.of("expiration-days", "5"));

    verify(mockStorage, times(2)).copy(copies.capture());
    BlobInfo shortenedAgain = copies.getValue().getTarget();
    assertEquals(original.plusDays(5), shortenedAgain.getCustomTimeOffsetDateTime());
    assertEquals(original.toString(), shortenedAgain.getMetadata().get(anchorKey));
  }

  @Test
  void testDoSetTags_OriginalAnchorSurvivesDeleteAndRestore() throws Exception {
    OffsetDateTime original = OffsetDateTime.parse("2026-01-01T00:00:00Z");
    String anchorKey = "multicloudj-expiration-anchor";
    BlobId id = BlobId.of(TEST_BUCKET, TEST_KEY);
    when(mockTransformer.toBlobId(TEST_KEY, null)).thenReturn(id);
    Blob rewritten =
        tagLifecycleSnapshot(
            2L,
            original.plusDays(5),
            original.plusDays(10),
            Map.of(
                anchorKey, original.toString(), "gcp-tag-expiration-days", "10", "owner", "alice"));
    when(mockStorage.get(id)).thenReturn(rewritten);

    gcpBlobStore.doDeleteTags(TEST_KEY);

    ArgumentCaptor<BlobInfo> updates = ArgumentCaptor.forClass(BlobInfo.class);
    verify(mockStorage).update(updates.capture(), any(Storage.BlobTargetOption[].class));
    BlobInfo removed = updates.getValue();
    assertEquals(original.toString(), removed.getMetadata().get(anchorKey));
    Blob withoutTags =
        tagLifecycleSnapshot(
            2L, original.plusDays(5), removed.getCustomTimeOffsetDateTime(), removed.getMetadata());
    when(mockStorage.get(id)).thenReturn(withoutTags);
    when(mockStorage.copy(any(Storage.CopyRequest.class))).thenReturn(mockCopyWriter);

    gcpBlobStore.doSetTags(TEST_KEY, Map.of("expiration-days", "30"));

    ArgumentCaptor<Storage.CopyRequest> copies = ArgumentCaptor.forClass(Storage.CopyRequest.class);
    verify(mockStorage).copy(copies.capture());
    assertEquals(
        original.plusDays(30), copies.getValue().getTarget().getCustomTimeOffsetDateTime());
    assertEquals(original.toString(), copies.getValue().getTarget().getMetadata().get(anchorKey));
  }

  @Test
  void testDoSetTags_InvalidAnchorFallsBackToCreationTime() throws Exception {
    OffsetDateTime original = OffsetDateTime.parse("2026-01-01T00:00:00Z");
    String anchorKey = "multicloudj-expiration-anchor";
    BlobId id = BlobId.of(TEST_BUCKET, TEST_KEY);
    when(mockTransformer.toBlobId(TEST_KEY, null)).thenReturn(id);
    when(mockStorage.get(id))
        .thenReturn(
            tagLifecycleSnapshot(
                1L,
                original,
                original.plusDays(30),
                Map.of(anchorKey, "invalid", "gcp-tag-expiration-days", "30")));
    when(mockStorage.copy(any(Storage.CopyRequest.class))).thenReturn(mockCopyWriter);

    gcpBlobStore.doSetTags(TEST_KEY, Map.of("expiration-days", "10"));

    ArgumentCaptor<Storage.CopyRequest> copies = ArgumentCaptor.forClass(Storage.CopyRequest.class);
    verify(mockStorage).copy(copies.capture());
    assertEquals(original.toString(), copies.getValue().getTarget().getMetadata().get(anchorKey));
    assertEquals(
        original.plusDays(10), copies.getValue().getTarget().getCustomTimeOffsetDateTime());
  }

  private Blob tagLifecycleSnapshot(
      long generation,
      OffsetDateTime creation,
      OffsetDateTime customTime,
      Map<String, String> metadata)
      throws Exception {
    Map<String, String> stored = new HashMap<>(metadata);
    stored.values().removeIf(value -> value == null);
    StorageObject object =
        new StorageObject()
            .setBucket(TEST_BUCKET)
            .setName(TEST_KEY)
            .setGeneration(generation)
            .setMetageneration(3L)
            .setMetadata(stored)
            .setTimeCreated(new DateTime(creation.toInstant().toEpochMilli(), 0))
            .setCustomTime(new DateTime(customTime.toInstant().toEpochMilli(), 0));
    MockLowLevelHttpResponse response =
        new MockLowLevelHttpResponse()
            .setContentType("application/json")
            .setContent(GsonFactory.getDefaultInstance().toString(object));
    MockHttpTransport transport =
        new MockHttpTransport.Builder().setLowLevelHttpResponse(response).build();
    try (Storage snapshotReader =
        StorageOptions.newBuilder()
            .setCredentials(NoCredentials.getInstance())
            .setTransportOptions(
                HttpTransportOptions.newBuilder().setHttpTransportFactory(() -> transport).build())
            .build()
            .getService()) {
      return snapshotReader.get(BlobId.of(TEST_BUCKET, TEST_KEY));
    }
  }

  @Test
  void testDoDoesObjectExist_WithVersionId() {
    // Given
    when(mockTransformer.toBlobId(TEST_KEY, TEST_VERSION_ID)).thenReturn(mockBlobId);
    when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);

    // When
    boolean exists = gcpBlobStore.doDoesObjectExist(TEST_KEY, TEST_VERSION_ID);

    // Then
    assertTrue(exists);
    verify(mockStorage).get(mockBlobId);
  }

  @Test
  void testDoDoesObjectExist_WithNullVersionId() {
    // Given
    when(mockTransformer.toBlobId(TEST_KEY, null)).thenReturn(mockBlobId);
    when(mockStorage.get(mockBlobId)).thenReturn(null);

    // When
    boolean exists = gcpBlobStore.doDoesObjectExist(TEST_KEY, null);

    // Then
    assertFalse(exists);
    verify(mockStorage).get(mockBlobId);
  }

  @Test
  void testDoDoesBucketExist_BucketExists() {
    // Given
    Bucket mockBucket = mock(Bucket.class);
    when(mockStorage.get(TEST_BUCKET)).thenReturn(mockBucket);

    // When
    boolean exists = gcpBlobStore.doDoesBucketExist();

    // Then
    assertTrue(exists);
    verify(mockStorage).get(TEST_BUCKET);
  }

  @Test
  void testDoDoesBucketExist_BucketDoesNotExist_ReturnsNull() {
    // Given
    when(mockStorage.get(TEST_BUCKET)).thenReturn(null);

    // When
    boolean exists = gcpBlobStore.doDoesBucketExist();

    // Then
    assertFalse(exists);
    verify(mockStorage).get(TEST_BUCKET);
  }

  @Test
  void testDoDoesBucketExist_BucketDoesNotExist_Throws404() {
    // Given
    StorageException storageException = new StorageException(404, "Not Found");
    when(mockStorage.get(TEST_BUCKET)).thenThrow(storageException);

    // When
    boolean exists = gcpBlobStore.doDoesBucketExist();

    // Then
    assertFalse(exists);
    verify(mockStorage).get(TEST_BUCKET);
  }

  @Test
  void testDoDoesBucketExist_ThrowsOtherException() {
    // Given
    StorageException storageException = new StorageException(500, "Internal Server Error");
    when(mockStorage.get(TEST_BUCKET)).thenThrow(storageException);

    // When/Then
    assertThrows(SubstrateSdkException.class, () -> gcpBlobStore.doDoesBucketExist());
    verify(mockStorage).get(TEST_BUCKET);
  }

  @Test
  void testMapException_WithSubstrateSdkException() {
    SubstrateSdkException testException = new SubstrateSdkException("Test");
    SubstrateSdkException mapped = gcpBlobStore.mapException(testException);
    assertEquals(testException, mapped);
  }

  @Test
  void testMapException_WithApiException() {
    StatusCode mockStatusCode = mock(StatusCode.class);
    when(mockStatusCode.getCode()).thenReturn(StatusCode.Code.NOT_FOUND);

    ApiException apiException = mock(ApiException.class);
    when(apiException.getStatusCode()).thenReturn(mockStatusCode);

    SubstrateSdkException mapped = gcpBlobStore.mapException(apiException);
    assertNotNull(mapped);
  }

  @Test
  void testMapException_WithStorageException() {
    StorageException storageException = mock(StorageException.class);
    when(storageException.getCode()).thenReturn(404);

    SubstrateSdkException mapped = gcpBlobStore.mapException(storageException);
    assertNotNull(mapped);
  }

  @Test
  void testMapException_WithUnknownException() {
    RuntimeException runtimeException = new RuntimeException("Test");
    SubstrateSdkException mapped = gcpBlobStore.mapException(runtimeException);
    assertInstanceOf(UnknownException.class, mapped);
  }

  @Test
  void testMapException_WithWrappedHttpResponseExceptionUsesStatusCode() {
    HttpResponseException unauthorized =
        new HttpResponseException.Builder(401, "Unauthorized", new HttpHeaders()).build();

    SubstrateSdkException mapped =
        gcpBlobStore.mapException(new SubstrateSdkException("failed", unauthorized));

    assertInstanceOf(UnAuthorizedException.class, mapped);
    assertEquals(unauthorized, mapped.getCause());
  }

  @Test
  void testMapException_ResponseStatusDecidesTypeAndRetryability() {
    Map<Integer, Class<? extends SubstrateSdkException>> types = new LinkedHashMap<>();
    types.put(301, UnknownException.class);
    types.put(400, InvalidArgumentException.class);
    types.put(404, ResourceNotFoundException.class);
    types.put(408, UnknownException.class);
    types.put(409, ResourceConflictException.class);
    types.put(412, FailedPreconditionException.class);
    types.put(416, UnknownException.class);
    types.put(429, ResourceExhaustedException.class);
    types.put(500, UnknownException.class);
    types.put(501, UnSupportedOperationException.class);
    types.put(502, UnknownException.class);
    types.put(503, UnknownException.class);
    types.put(504, DeadlineExceededException.class);
    types.put(505, UnknownException.class);
    Set<Integer> retryable = Set.of(408, 429, 500, 502, 503, 504);

    types.forEach(
        (status, type) -> {
          HttpResponseException response =
              new HttpResponseException.Builder(status, "status " + status, new HttpHeaders())
                  .build();
          for (Throwable wrapped :
              List.of(
                  new StorageException(0, status + " from multipart upload", response),
                  new SubstrateSdkException("failed", response))) {
            SubstrateSdkException mapped = gcpBlobStore.mapException(wrapped);
            String context = status + " wrapped in " + wrapped.getClass().getSimpleName();
            assertInstanceOf(type, mapped, context);
            assertEquals(retryable.contains(status), mapped.isRetryable(), context);
            assertEquals(response, mapped.getCause(), context);
          }
        });
  }

  @Test
  void testMapException_StorageExceptionWithStatusKeepsItsOwnCode() {
    HttpResponseException unavailable =
        new HttpResponseException.Builder(503, "Service Unavailable", new HttpHeaders()).build();
    StorageException conflict = new StorageException(409, "Conflict", unavailable);

    SubstrateSdkException mapped = gcpBlobStore.mapException(conflict);

    assertInstanceOf(ResourceConflictException.class, mapped);
    assertEquals(conflict, mapped.getCause());
  }

  @Test
  void testMapException_WithWrappedIoExceptionWithoutResponsePassesThrough() {
    SubstrateSdkException wrapped =
        new SubstrateSdkException("failed", new IOException("connection reset"));
    assertEquals(wrapped, gcpBlobStore.mapException(wrapped));
  }

  @Test
  void testMapException_DoesNotReclassifySpecificExceptionWithHttpCause() {
    InvalidArgumentException specific = new InvalidArgumentException("bad input",
        new HttpResponseException.Builder(401, "Unauthorized", new HttpHeaders()).build());
    assertEquals(specific, gcpBlobStore.mapException(specific));
  }

  @Test
  void testDoGeneratePresignedUrl_Upload() throws Exception {
    // Given
    Duration duration = Duration.ofHours(4);
    Map<String, String> metadata = Map.of("some-key", "some-value");
    PresignedUrlRequest presignedUrlRequest =
        PresignedUrlRequest.builder()
            .type(PresignedOperation.UPLOAD)
            .key(TEST_KEY)
            .duration(duration)
            .metadata(metadata)
            .build();

    URL expectedUrl = new URL("https://signed-url-for-upload.example.com");

    when(mockTransformer.toPresignBlobInfo(presignedUrlRequest)).thenReturn(mockBlobInfo);
    when(mockStorage.signUrl(
        eq(mockBlobInfo),
        any(Long.class),
        eq(TimeUnit.MILLISECONDS),
        any(Storage.SignUrlOption[].class)))
        .thenReturn(expectedUrl);

    // When
    PresignedUrlResponse presignedResponse = gcpBlobStore.doPresign(presignedUrlRequest);

    // Then
    assertEquals(expectedUrl, presignedResponse.getUrl());
    verify(mockTransformer).toPresignBlobInfo(presignedUrlRequest);
    verify(mockStorage)
        .signUrl(
            eq(mockBlobInfo),
            eq(duration.toMillis()),
            eq(TimeUnit.MILLISECONDS),
            any(Storage.SignUrlOption[].class));
  }

  @Test
  void testDoGeneratePresignedUrl_UploadSignsTagHeaders() throws Exception {
    PresignedUrlRequest presignedUrlRequest =
        PresignedUrlRequest.builder()
            .type(PresignedOperation.UPLOAD)
            .key(TEST_KEY)
            .duration(Duration.ofHours(1))
            .tags(Map.of(GcpConstants.LIFECYCLE_EXPIRATION_TAG_KEY, "10"))
            .build();
    Map<String, String> tagHeaders =
        Map.of(
            "x-goog-meta-gcp-tag-" + GcpConstants.LIFECYCLE_EXPIRATION_TAG_KEY, "10",
            "x-goog-custom-time", "2026-10-29T00:00:00Z");

    when(mockTransformer.toPresignBlobInfo(presignedUrlRequest)).thenReturn(mockBlobInfo);
    when(mockTransformer.toPresignTagHeaders(presignedUrlRequest)).thenReturn(tagHeaders);
    when(mockStorage.signUrl(
        eq(mockBlobInfo),
        any(Long.class),
        eq(TimeUnit.MILLISECONDS),
        any(Storage.SignUrlOption[].class)))
        .thenReturn(new URL("https://signed-url-for-upload.example.com"));

    // SignUrlOption exposes neither its value nor equals(), so the signed headers are checked at
    // the withExtHeaders call.
    try (MockedStatic<Storage.SignUrlOption> signUrlOption =
        Mockito.mockStatic(Storage.SignUrlOption.class, Mockito.CALLS_REAL_METHODS)) {
      PresignedUrlResponse presignedResponse = gcpBlobStore.doPresign(presignedUrlRequest);

      assertEquals(tagHeaders, presignedResponse.getSignedHeaders());
      signUrlOption.verify(() -> Storage.SignUrlOption.withExtHeaders(tagHeaders));
    }
    ArgumentCaptor<Storage.SignUrlOption[]> optionsCaptor =
        ArgumentCaptor.forClass(Storage.SignUrlOption[].class);
    verify(mockStorage)
        .signUrl(
            eq(mockBlobInfo), any(Long.class), eq(TimeUnit.MILLISECONDS), optionsCaptor.capture());
    assertEquals(
        3, optionsCaptor.getValue().length,
        "Upload with tags should have httpMethod, v4Signature, and extHeaders options");
  }

  @Test
  void testDoGeneratePresignedUrl_Download() throws Exception {
    // Given
    Duration duration = Duration.ofMinutes(30);
    PresignedUrlRequest presignedUrlRequest =
        PresignedUrlRequest.builder()
            .type(PresignedOperation.DOWNLOAD)
            .key(TEST_KEY)
            .duration(duration)
            .build();

    URL expectedUrl = new URL("https://signed-url-for-download.example.com");

    when(mockTransformer.toPresignBlobInfo(presignedUrlRequest)).thenReturn(mockBlobInfo);
    when(mockStorage.signUrl(
        eq(mockBlobInfo),
        any(Long.class),
        eq(TimeUnit.MILLISECONDS),
        any(Storage.SignUrlOption[].class)))
        .thenReturn(expectedUrl);

    // When
    PresignedUrlResponse presignedResponse = gcpBlobStore.doPresign(presignedUrlRequest);

    // Then
    assertEquals(expectedUrl, presignedResponse.getUrl());
    verify(mockTransformer).toPresignBlobInfo(presignedUrlRequest);
    verify(mockTransformer, never()).toPresignTagHeaders(any());
    verify(mockStorage)
        .signUrl(
            eq(mockBlobInfo),
            eq(duration.toMillis()),
            eq(TimeUnit.MILLISECONDS),
            any(Storage.SignUrlOption[].class));
  }

  @Test
  void testDoGeneratePresignedUrl_WithLongDuration() throws Exception {
    // Given
    Duration duration = Duration.ofDays(7); // Test with a longer duration
    PresignedUrlRequest presignedUrlRequest =
        PresignedUrlRequest.builder()
            .type(PresignedOperation.UPLOAD)
            .key("long-term-key")
            .duration(duration)
            .build();

    URL expectedUrl = new URL("https://long-term-signed-url.example.com");

    when(mockTransformer.toPresignBlobInfo(presignedUrlRequest)).thenReturn(mockBlobInfo);
    when(mockStorage.signUrl(
        eq(mockBlobInfo),
        any(Long.class),
        eq(TimeUnit.MILLISECONDS),
        any(Storage.SignUrlOption[].class)))
        .thenReturn(expectedUrl);

    // When
    PresignedUrlResponse presignedResponse = gcpBlobStore.doPresign(presignedUrlRequest);

    // Then
    assertEquals(expectedUrl, presignedResponse.getUrl());
    assertEquals(duration.toMillis(), Duration.ofDays(7).toMillis()); // Verify duration calculation
    verify(mockStorage)
        .signUrl(
            eq(mockBlobInfo),
            eq(duration.toMillis()),
            eq(TimeUnit.MILLISECONDS),
            any(Storage.SignUrlOption[].class));
  }

  @Test
  void testDoGeneratePresignedUrl_WithKmsKey() throws Exception {
    // Given
    Duration duration = Duration.ofHours(4);
    String kmsKeyId = "projects/my-project/locations/us-east1/keyRings/my-ring/cryptoKeys/my-key";
    PresignedUrlRequest presignedUrlRequest =
        PresignedUrlRequest.builder()
            .type(PresignedOperation.UPLOAD)
            .key(TEST_KEY)
            .duration(duration)
            .kmsKeyId(kmsKeyId)
            .build();

    URL expectedUrl = new URL("https://signed-url-with-kms.example.com");

    when(mockTransformer.toPresignBlobInfo(presignedUrlRequest)).thenReturn(mockBlobInfo);
    when(mockStorage.signUrl(
        eq(mockBlobInfo),
        any(Long.class),
        eq(TimeUnit.MILLISECONDS),
        any(Storage.SignUrlOption[].class)))
        .thenReturn(expectedUrl);

    // When
    PresignedUrlResponse presignedResponse = gcpBlobStore.doPresign(presignedUrlRequest);

    // Then
    assertEquals(expectedUrl, presignedResponse.getUrl());
    verify(mockTransformer).toPresignBlobInfo(presignedUrlRequest);
    // Verify signUrl was called with the correct parameters including KMS extension header
    verify(mockStorage)
        .signUrl(
            eq(mockBlobInfo),
            eq(duration.toMillis()),
            eq(TimeUnit.MILLISECONDS),
            any(Storage.SignUrlOption[].class));
  }

  @Test
  void testDoGeneratePresignedUrl_WithoutKmsKey() throws Exception {
    // Given
    Duration duration = Duration.ofHours(4);
    PresignedUrlRequest presignedUrlRequest =
        PresignedUrlRequest.builder()
            .type(PresignedOperation.UPLOAD)
            .key(TEST_KEY)
            .duration(duration)
            .build();

    URL expectedUrl = new URL("https://signed-url-without-kms.example.com");

    when(mockTransformer.toPresignBlobInfo(presignedUrlRequest)).thenReturn(mockBlobInfo);
    when(mockStorage.signUrl(
        eq(mockBlobInfo),
        any(Long.class),
        eq(TimeUnit.MILLISECONDS),
        any(Storage.SignUrlOption[].class)))
        .thenReturn(expectedUrl);

    // When
    PresignedUrlResponse presignedResponse = gcpBlobStore.doPresign(presignedUrlRequest);

    // Then
    assertEquals(expectedUrl, presignedResponse.getUrl());
    verify(mockTransformer).toPresignBlobInfo(presignedUrlRequest);
    verify(mockStorage)
        .signUrl(
            eq(mockBlobInfo),
            eq(duration.toMillis()),
            eq(TimeUnit.MILLISECONDS),
            any(Storage.SignUrlOption[].class));
  }

  @Test
  void testDoGeneratePresignedUrl_WithContentDisposition() throws Exception {
    Duration duration = Duration.ofHours(4);
    String contentDisposition = "attachment; filename=\"report.pdf\"";
    PresignedUrlRequest presignedUrlRequest =
        PresignedUrlRequest.builder()
            .type(PresignedOperation.DOWNLOAD)
            .key(TEST_KEY)
            .duration(duration)
            .contentDisposition(contentDisposition)
            .build();

    URL expectedUrl = new URL("https://signed-url-with-cd.example.com");

    when(mockTransformer.toPresignBlobInfo(presignedUrlRequest)).thenReturn(mockBlobInfo);
    when(mockStorage.signUrl(
            eq(mockBlobInfo),
            any(Long.class),
            eq(TimeUnit.MILLISECONDS),
            any(Storage.SignUrlOption[].class)))
        .thenReturn(expectedUrl);

    PresignedUrlResponse presignedResponse = gcpBlobStore.doPresign(presignedUrlRequest);

    assertEquals(expectedUrl, presignedResponse.getUrl());
    ArgumentCaptor<Storage.SignUrlOption[]> optionsCaptor =
        ArgumentCaptor.forClass(Storage.SignUrlOption[].class);
    verify(mockStorage)
        .signUrl(
            eq(mockBlobInfo),
            eq(duration.toMillis()),
            eq(TimeUnit.MILLISECONDS),
            optionsCaptor.capture());
    Storage.SignUrlOption[] options = optionsCaptor.getValue();
    assertEquals(
        3, options.length, "Download with contentDisposition should have httpMethod, v4Signature,"
            + " and queryParams options");
  }

  @Test
  void testDoGeneratePresignedUrl_UploadIgnoresContentDisposition() throws Exception {
    Duration duration = Duration.ofHours(4);
    String contentDisposition = "attachment; filename=\"report.pdf\"";
    PresignedUrlRequest presignedUrlRequest =
        PresignedUrlRequest.builder()
            .type(PresignedOperation.UPLOAD)
            .key(TEST_KEY)
            .duration(duration)
            .contentDisposition(contentDisposition)
            .build();

    URL expectedUrl = new URL("https://signed-url-for-upload.example.com");

    when(mockTransformer.toPresignBlobInfo(presignedUrlRequest)).thenReturn(mockBlobInfo);
    when(mockStorage.signUrl(
            eq(mockBlobInfo),
            any(Long.class),
            eq(TimeUnit.MILLISECONDS),
            any(Storage.SignUrlOption[].class)))
        .thenReturn(expectedUrl);

    PresignedUrlResponse presignedResponse = gcpBlobStore.doPresign(presignedUrlRequest);

    assertEquals(expectedUrl, presignedResponse.getUrl());
    ArgumentCaptor<Storage.SignUrlOption[]> optionsCaptor =
        ArgumentCaptor.forClass(Storage.SignUrlOption[].class);
    verify(mockStorage)
        .signUrl(
            eq(mockBlobInfo),
            eq(duration.toMillis()),
            eq(TimeUnit.MILLISECONDS),
            optionsCaptor.capture());
    Storage.SignUrlOption[] options = optionsCaptor.getValue();
    assertEquals(
        2, options.length,
        "Upload should only have httpMethod and v4Signature options, no queryParams");
  }

  // Test class to access protected methods
  private static class TestGcpBlobStore extends GcpBlobStore {
    public TestGcpBlobStore(Builder builder, Storage storage, MultipartUploadClient client) {
      super(builder, storage, client, null);
    }
  }

  @Test
  void testDoDownloadWithInputStream() {
    try (MockedStatic<ByteStreams> mockedStatic = Mockito.mockStatic(ByteStreams.class)) {
      // Given
      DownloadRequest downloadRequest = DownloadRequest.builder().withKey(TEST_KEY).build();

      DownloadResponse expectedResponse = DownloadResponse.builder().key(TEST_KEY).build();

      when(mockTransformer.toBlobId(downloadRequest)).thenReturn(mockBlobId);
      when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);
      when(mockBlob.reader()).thenReturn(mockReadChannel);
      when(mockTransformer.toDownloadResponse(eq(mockBlob), any(InputStream.class)))
          .thenReturn(expectedResponse);

      DownloadResponse response = gcpBlobStore.doDownload(downloadRequest);

      assertEquals(expectedResponse, response);
      verify(mockTransformer).toBlobId(downloadRequest);
      verify(mockStorage).get(mockBlobId);
      verify(mockBlob).reader();
      verify(mockTransformer, never()).computeRange(any(), any(), anyLong());
      verify(mockTransformer).toDownloadResponse(eq(mockBlob), any(InputStream.class));
    }
  }

  @Test
  void tesDoDownloadWithInputStreamBlobNotFound() {
    try (MockedStatic<ByteStreams> mockedStatic = Mockito.mockStatic(ByteStreams.class)) {
      // Given
      DownloadRequest downloadRequest = DownloadRequest.builder().withKey(TEST_KEY).build();

      when(mockTransformer.toBlobId(downloadRequest)).thenReturn(mockBlobId);
      when(mockStorage.get(mockBlobId)).thenReturn(null);

      // When & Then
      SubstrateSdkException exception =
          assertThrows(
              ResourceNotFoundException.class,
              () -> {
                gcpBlobStore.doDownload(downloadRequest);
              });
      assertTrue(exception.getMessage().startsWith("Blob not found"));
      verify(mockTransformer).toBlobId(downloadRequest);
      verify(mockStorage).get(mockBlobId);
    }
  }

  @Test
  void testDoDownloadWithRangeInputStream() throws IOException {
    try (MockedStatic<ByteStreams> mockedStatic = Mockito.mockStatic(ByteStreams.class)) {
      // Given
      DownloadRequest downloadRequest =
          DownloadRequest.builder().withKey(TEST_KEY).withRange(10L, 20L).build();

      DownloadResponse expectedResponse = DownloadResponse.builder().key(TEST_KEY).build();

      when(mockTransformer.toBlobId(downloadRequest)).thenReturn(mockBlobId);
      when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);
      when(mockBlob.reader()).thenReturn(mockReadChannel);
      when(mockBlob.getSize()).thenReturn(100L);
      when(mockTransformer.computeRange(10L, 20L, 100L)).thenReturn(new ImmutablePair<>(10L, 21L));
      when(mockTransformer.toDownloadResponse(eq(mockBlob), any(InputStream.class)))
          .thenReturn(expectedResponse);

      DownloadResponse response = gcpBlobStore.doDownload(downloadRequest);

      // Then
      assertEquals(expectedResponse, response);
      verify(mockTransformer).toBlobId(downloadRequest);
      verify(mockStorage).get(mockBlobId);
      verify(mockBlob).reader();
      verify(mockReadChannel).seek(10L);
      verify(mockReadChannel).limit(21L);
      verify(mockTransformer).computeRange(10L, 20L, 100L);
      verify(mockTransformer).toDownloadResponse(eq(mockBlob), any(InputStream.class));
    }
  }

  @Test
  void testDoDownload_WithRange_EdgeCases() throws IOException {
    // Test with start = 0, end = 0 (single byte)
    DownloadRequest request1 =
        DownloadRequest.builder().withKey(TEST_KEY).withRange(0L, 0L).build();

    when(mockTransformer.toBlobId(request1)).thenReturn(mockBlobId);
    when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);
    when(mockBlob.getSize()).thenReturn(100L);
    when(mockTransformer.computeRange(0L, 0L, 100L)).thenReturn(new ImmutablePair<>(0L, 1L));
    when(mockBlob.reader()).thenReturn(mockReadChannel);
    when(mockTransformer.toDownloadResponse(any(Blob.class), any(InputStream.class)))
        .thenReturn(DownloadResponse.builder().key(TEST_KEY).build());

    DownloadResponse response1 = gcpBlobStore.doDownload(request1);

    assertNotNull(response1);
    verify(mockTransformer).computeRange(0L, 0L, 100L);
  }

  @Test
  void testDoDownload_WithRange_NullEnd() throws IOException {
    // Test with start = 50, end = null (from 50 to end)
    DownloadRequest request =
        DownloadRequest.builder().withKey(TEST_KEY).withRange(50L, null).build();

    when(mockTransformer.toBlobId(request)).thenReturn(mockBlobId);
    when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);
    when(mockBlob.getSize()).thenReturn(100L);
    when(mockTransformer.computeRange(50L, null, 100L)).thenReturn(new ImmutablePair<>(50L, null));
    when(mockBlob.reader()).thenReturn(mockReadChannel);
    when(mockTransformer.toDownloadResponse(any(Blob.class), any(InputStream.class)))
        .thenReturn(DownloadResponse.builder().key(TEST_KEY).build());

    DownloadResponse response = gcpBlobStore.doDownload(request);

    assertNotNull(response);
    verify(mockTransformer).computeRange(50L, null, 100L);
  }

  @Test
  void testDoDownload_WithRange_NullStart() throws IOException {
    // Test with start = null, end = 25 (last 25 bytes)
    DownloadRequest request =
        DownloadRequest.builder().withKey(TEST_KEY).withRange(null, 25L).build();

    when(mockTransformer.toBlobId(request)).thenReturn(mockBlobId);
    when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);
    when(mockBlob.getSize()).thenReturn(100L);
    when(mockTransformer.computeRange(null, 25L, 100L)).thenReturn(new ImmutablePair<>(75L, 101L));
    when(mockBlob.reader()).thenReturn(mockReadChannel);
    when(mockTransformer.toDownloadResponse(any(Blob.class), any(InputStream.class)))
        .thenReturn(DownloadResponse.builder().key(TEST_KEY).build());

    DownloadResponse response = gcpBlobStore.doDownload(request);

    assertNotNull(response);
    verify(mockTransformer).computeRange(null, 25L, 100L);
  }

  @Test
  void testDoList_WithEmptyPrefix() {
    ListBlobsRequest request = ListBlobsRequest.builder().withPrefix("").build();

    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class)))
        .thenReturn(mockPage);
    when(mockPage.getValues()).thenReturn(Collections.emptyList());

    Iterator<com.salesforce.multicloudj.blob.driver.BlobInfo> iterator =
        gcpBlobStore.doList(request);

    assertNotNull(iterator);
    assertFalse(iterator.hasNext());
    verify(mockStorage).list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class));
  }

  @Test
  void testDoList_WithNullPrefix() {
    ListBlobsRequest request = ListBlobsRequest.builder().withPrefix(null).build();

    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class)))
        .thenReturn(mockPage);
    when(mockPage.getValues()).thenReturn(Collections.emptyList());

    Iterator<com.salesforce.multicloudj.blob.driver.BlobInfo> iterator =
        gcpBlobStore.doList(request);

    assertNotNull(iterator);
    assertFalse(iterator.hasNext());
    verify(mockStorage).list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class));
  }

  @Test
  void testDoListPage_WithMaxResults() {
    ListBlobsPageRequest request =
        ListBlobsPageRequest.builder().withPrefix("test/").withMaxResults(10).build();

    when(mockTransformer.toBlobListOptions(request)).thenReturn(new Storage.BlobListOption[0]);
    when(mockStorage.list(TEST_BUCKET)).thenReturn(mockPage);
    when(mockPage.getNextPageToken()).thenReturn(null);

    ListBlobsPageResponse response = gcpBlobStore.doListPage(request);

    assertNotNull(response);
    assertNull(response.getNextPageToken());
    verify(mockStorage).list(TEST_BUCKET);
  }

  @Test
  void testDoListPage_WithPageToken() {
    ListBlobsPageRequest request =
        ListBlobsPageRequest.builder().withPrefix("test/").withPaginationToken("token-123").build();

    when(mockTransformer.toBlobListOptions(request)).thenReturn(new Storage.BlobListOption[0]);
    when(mockStorage.list(TEST_BUCKET)).thenReturn(mockPage);
    when(mockPage.getNextPageToken()).thenReturn(null);

    ListBlobsPageResponse response = gcpBlobStore.doListPage(request);

    assertNotNull(response);
    assertNull(response.getNextPageToken());
    verify(mockStorage).list(TEST_BUCKET);
  }

  @Test
  void testDoGetMetadata_WithNullBlob() {
    when(mockTransformer.toBlobId(TEST_BUCKET, TEST_KEY, null)).thenReturn(mockBlobId);
    when(mockStorage.get(mockBlobId)).thenReturn(null);

    assertThrows(
        ResourceNotFoundException.class,
        () -> gcpBlobStore.doGetMetadata(TEST_KEY, null));

    verify(mockStorage).get(mockBlobId);
  }

  @Test
  void testDoCopy_WithNullBlob() {
    CopyRequest request = CopyRequest.builder().srcKey(TEST_KEY).destKey("dest-key").build();

    when(mockTransformer.toCopyRequest(request)).thenReturn(mockCopyRequest);
    CopyWriter mockCopyWriter = mock(CopyWriter.class);
    when(mockStorage.copy(mockCopyRequest)).thenReturn(mockCopyWriter);
    when(mockCopyWriter.getResult()).thenReturn(null);

    CopyResponse response = gcpBlobStore.doCopy(request);

    assertNull(response);
    verify(mockStorage).copy(mockCopyRequest);
  }

  @Test
  void testDoGeneratePresignedUrl_WithNullBlob() throws Exception {
    PresignedUrlRequest request =
        PresignedUrlRequest.builder()
            .key(TEST_KEY)
            .type(PresignedOperation.DOWNLOAD)
            .duration(Duration.ofHours(1))
            .build();

    when(mockTransformer.toPresignBlobInfo(request)).thenReturn(mockBlobInfo);
    when(mockStorage.signUrl(
        eq(mockBlobInfo), eq(3600000L), eq(TimeUnit.MILLISECONDS), any(), any()))
        .thenReturn(null);

    PresignedUrlResponse presignResp = gcpBlobStore.doPresign(request);

    assertNotNull(presignResp);
    verify(mockStorage)
        .signUrl(eq(mockBlobInfo), eq(3600000L), eq(TimeUnit.MILLISECONDS), any(), any());
  }

  @Test
  void testDoGeneratePresignedUrl_WithZeroExpiration() throws Exception {
    PresignedUrlRequest request =
        PresignedUrlRequest.builder()
            .key(TEST_KEY)
            .type(PresignedOperation.DOWNLOAD)
            .duration(Duration.ZERO)
            .build();

    when(mockTransformer.toPresignBlobInfo(request)).thenReturn(mockBlobInfo);
    when(mockStorage.signUrl(eq(mockBlobInfo), eq(0L), eq(TimeUnit.MILLISECONDS), any(), any()))
        .thenReturn(new URL("https://example.com"));

    PresignedUrlResponse presignResp = gcpBlobStore.doPresign(request);

    assertNotNull(presignResp);
    verify(mockStorage).signUrl(eq(mockBlobInfo), eq(0L), eq(TimeUnit.MILLISECONDS), any(), any());
  }

  @Test
  void testDoPresign_sha256Rejected() {
    PresignedUrlRequest request =
        PresignedUrlRequest.builder()
            .type(PresignedOperation.UPLOAD)
            .key(TEST_KEY)
            .duration(Duration.ofHours(1))
            .checksumValue("abc123==")
            .checksumAlgorithm(ChecksumMethod.SHA256)
            .build();

    when(mockTransformer.toPresignBlobInfo(request)).thenReturn(mockBlobInfo);

    assertThrows(
        com.salesforce.multicloudj.common.exceptions.UnSupportedOperationException.class,
        () -> gcpBlobStore.doPresign(request));
  }

  @Test
  void testDoUpload_WithPath_EmptyFile() throws IOException {
    Path tempFile = Files.createTempFile("empty", ".txt");
    try {
      UploadRequest request = UploadRequest.builder().withKey(TEST_KEY).build();

      when(mockTransformer.toBlobInfo(request)).thenReturn(mockBlobInfo);
      when(mockTransformer.getBlobWriteOptions(request)).thenReturn(new Storage.BlobWriteOption[0]);
      when(mockStorage.createFrom(
          eq(mockBlobInfo), eq(tempFile), any(Storage.BlobWriteOption[].class)))
          .thenReturn(mockBlob);
      when(mockTransformer.toUploadResponse(mockBlob)).thenReturn(mockUploadResponse);

      UploadResponse response = gcpBlobStore.doUpload(request, tempFile);

      assertNotNull(response);
      verify(mockStorage)
          .createFrom(eq(mockBlobInfo), eq(tempFile), any(Storage.BlobWriteOption[].class));
    } finally {
      Files.deleteIfExists(tempFile);
    }
  }

  @Test
  void testDoUpload_WithPath_NonExistentFile() throws IOException {
    Path nonExistentFile = Paths.get("/non/existent/file.txt");
    UploadRequest request = UploadRequest.builder().withKey(TEST_KEY).build();

    when(mockTransformer.toBlobInfo(request)).thenReturn(mockBlobInfo);
    when(mockTransformer.getBlobWriteOptions(request)).thenReturn(new Storage.BlobWriteOption[0]);
    when(mockStorage.createFrom(
        any(BlobInfo.class), any(Path.class), any(Storage.BlobWriteOption[].class)))
        .thenThrow(new IOException("File not found"));

    assertThrows(
        SubstrateSdkException.class,
        () -> {
          gcpBlobStore.doUpload(request, nonExistentFile);
        });
  }

  @Test
  void testDoUpload_WithByteArray_EmptyArray() throws IOException {
    byte[] emptyArray = new byte[0];
    UploadRequest request = UploadRequest.builder().withKey(TEST_KEY).build();

    when(mockTransformer.toBlobInfo(request)).thenReturn(mockBlobInfo);
    when(mockTransformer.getBlobWriteOptions(request)).thenReturn(new Storage.BlobWriteOption[0]);
    when(mockStorage.createFrom(
        eq(mockBlobInfo), any(InputStream.class), any(Storage.BlobWriteOption[].class)))
        .thenReturn(mockBlob);
    when(mockTransformer.toUploadResponse(mockBlob)).thenReturn(mockUploadResponse);

    UploadResponse response = gcpBlobStore.doUpload(request, emptyArray);

    assertNotNull(response);
    verify(mockStorage).createFrom(
        eq(mockBlobInfo), any(InputStream.class), any(Storage.BlobWriteOption[].class));
  }

  private GcpBlobStore singleRequestUploadStore() {
    GcpBlobStore.Builder builder =
        (GcpBlobStore.Builder)
            new GcpBlobStore.Builder()
                .withStorage(mockStorage)
                .withTransformerSupplier(mockTransformerSupplier)
                .withBucket(TEST_BUCKET)
                .withSingleRequestUploadEnabled(true);
    return new GcpBlobStore(builder, mockStorage, mpuClient, mockTransferManager);
  }

  private void stubSingleRequestUpload(UploadRequest request, byte[] content) {
    when(mockTransformer.toBlobInfo(request)).thenReturn(mockBlobInfo);
    when(mockTransformer.getBlobTargetOptions(request))
        .thenReturn(new Storage.BlobTargetOption[0]);
    when(mockStorage.create(
        eq(mockBlobInfo), eq(content), any(Storage.BlobTargetOption[].class)))
        .thenReturn(mockBlob);
    when(mockTransformer.toUploadResponse(mockBlob)).thenReturn(mockUploadResponse);
  }

  private void stubCreateFromUpload(UploadRequest request) throws IOException {
    when(mockTransformer.toBlobInfo(request)).thenReturn(mockBlobInfo);
    when(mockTransformer.getBlobWriteOptions(request)).thenReturn(new Storage.BlobWriteOption[0]);
    when(mockStorage.createFrom(
        eq(mockBlobInfo), any(InputStream.class), any(Storage.BlobWriteOption[].class)))
        .thenReturn(mockBlob);
    when(mockTransformer.toUploadResponse(mockBlob)).thenReturn(mockUploadResponse);
  }

  private void verifyCreateFromOnly() throws IOException {
    verify(mockStorage).createFrom(
        eq(mockBlobInfo), any(InputStream.class), any(Storage.BlobWriteOption[].class));
    verify(mockStorage, never()).create(
        any(BlobInfo.class), any(byte[].class), any(Storage.BlobTargetOption[].class));
  }

  @Test
  void testDoUpload_SingleRequestEnabled_WithByteArrayUsesCreate() throws IOException {
    UploadRequest request = UploadRequest.builder().withKey(TEST_KEY).build();
    stubSingleRequestUpload(request, TEST_CONTENT);

    UploadResponse response = singleRequestUploadStore().doUpload(request, TEST_CONTENT);

    assertEquals(mockUploadResponse, response);
    verify(mockStorage).create(
        eq(mockBlobInfo), eq(TEST_CONTENT), any(Storage.BlobTargetOption[].class));
    verify(mockStorage, never()).createFrom(
        any(BlobInfo.class), any(InputStream.class), any(Storage.BlobWriteOption[].class));
  }

  @Test
  void testDoUpload_SingleRequestEnabled_EmptyArrayUsesCreate() {
    byte[] emptyArray = new byte[0];
    UploadRequest request = UploadRequest.builder().withKey(TEST_KEY).build();
    stubSingleRequestUpload(request, emptyArray);

    assertEquals(mockUploadResponse, singleRequestUploadStore().doUpload(request, emptyArray));
  }

  @Test
  void testDoUpload_SingleRequestEnabled_AtThresholdUsesCreate() {
    byte[] atLimit = new byte[GcpBlobStore.SINGLE_REQUEST_UPLOAD_MAX_BYTES];
    UploadRequest request = UploadRequest.builder().withKey(TEST_KEY).build();
    stubSingleRequestUpload(request, atLimit);

    assertEquals(mockUploadResponse, singleRequestUploadStore().doUpload(request, atLimit));
  }

  @Test
  void testDoUpload_SingleRequestEnabled_AboveThresholdUsesCreateFrom() throws IOException {
    byte[] large = new byte[GcpBlobStore.SINGLE_REQUEST_UPLOAD_MAX_BYTES + 1];
    UploadRequest request = UploadRequest.builder().withKey(TEST_KEY).build();
    stubCreateFromUpload(request);

    singleRequestUploadStore().doUpload(request, large);

    verifyCreateFromOnly();
  }

  @Test
  void testDoUpload_SingleRequestEnabled_ChecksumUsesCreateFrom() throws IOException {
    UploadRequest request =
        UploadRequest.builder().withKey(TEST_KEY).withChecksumValue("AAAAAA==").build();
    stubCreateFromUpload(request);

    singleRequestUploadStore().doUpload(request, TEST_CONTENT);

    verifyCreateFromOnly();
  }

  @Test
  void testDoUpload_SingleRequestEnabled_SmallDeclaredStreamUsesCreate() {
    UploadRequest request =
        UploadRequest.builder().withKey(TEST_KEY).withContentLength(TEST_CONTENT.length).build();
    stubSingleRequestUpload(request, TEST_CONTENT);

    UploadResponse response =
        singleRequestUploadStore().doUpload(request, new ByteArrayInputStream(TEST_CONTENT));

    assertEquals(mockUploadResponse, response);
  }

  @Test
  void testDoUpload_SingleRequestEnabled_LargeDeclaredStreamUsesCreateFrom() throws IOException {
    UploadRequest request =
        UploadRequest.builder()
            .withKey(TEST_KEY)
            .withContentLength(GcpBlobStore.SINGLE_REQUEST_UPLOAD_MAX_BYTES + 1L)
            .build();
    stubCreateFromUpload(request);

    singleRequestUploadStore().doUpload(request, new ByteArrayInputStream(TEST_CONTENT));

    verifyCreateFromOnly();
  }

  @Test
  void testDoUpload_SingleRequestEnabled_StreamLongerThanDeclaredSendsWholeContent()
      throws IOException {
    byte[] large = new byte[GcpBlobStore.SINGLE_REQUEST_UPLOAD_MAX_BYTES + 10];
    large[large.length - 1] = 42;
    UploadRequest request = UploadRequest.builder().withKey(TEST_KEY).withContentLength(1).build();
    when(mockTransformer.toBlobInfo(request)).thenReturn(mockBlobInfo);
    when(mockTransformer.getBlobWriteOptions(request)).thenReturn(new Storage.BlobWriteOption[0]);
    byte[][] sent = new byte[1][];
    when(mockStorage.createFrom(
        eq(mockBlobInfo), any(InputStream.class), any(Storage.BlobWriteOption[].class)))
        .thenAnswer(
            inv -> {
              sent[0] = ((InputStream) inv.getArgument(1)).readAllBytes();
              return mockBlob;
            });
    when(mockTransformer.toUploadResponse(mockBlob)).thenReturn(mockUploadResponse);

    singleRequestUploadStore().doUpload(request, new ByteArrayInputStream(large));

    assertArrayEquals(large, sent[0]);
    verify(mockStorage, never()).create(
        any(BlobInfo.class), any(byte[].class), any(Storage.BlobTargetOption[].class));
  }

  @Test
  void testDoUpload_WithFile_EmptyFile() throws IOException {
    Path emptyFile = Files.createTempFile("empty", ".txt");
    try {
      UploadRequest request = UploadRequest.builder().withKey(TEST_KEY).build();

      when(mockTransformer.toBlobInfo(request)).thenReturn(mockBlobInfo);
      when(mockTransformer.getBlobWriteOptions(request)).thenReturn(new Storage.BlobWriteOption[0]);
      when(mockStorage.createFrom(
          eq(mockBlobInfo), eq(emptyFile), any(Storage.BlobWriteOption[].class)))
          .thenReturn(mockBlob);
      when(mockTransformer.toUploadResponse(mockBlob)).thenReturn(mockUploadResponse);

      UploadResponse response = gcpBlobStore.doUpload(request, emptyFile);

      assertNotNull(response);
      verify(mockStorage)
          .createFrom(eq(mockBlobInfo), eq(emptyFile), any(Storage.BlobWriteOption[].class));
    } finally {
      Files.deleteIfExists(emptyFile);
    }
  }

  @Test
  void testDoDelete_WithEmptyCollection() {
    Collection<BlobIdentifier> emptyCollection = Collections.emptyList();

    gcpBlobStore.doDelete(emptyCollection);

    // Should not throw exception and not call storage
    verify(mockStorage, never()).batch();
  }

  @Test
  void testDoDelete_WithNullCollection() {
    assertThrows(
        NullPointerException.class,
        () -> {
          gcpBlobStore.doDelete(null);
        });
  }

  @Test
  void testDoList_Iterator_EmptyList() {
    ListBlobsRequest request = ListBlobsRequest.builder().withPrefix("test/").build();

    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class)))
        .thenReturn(mockPage);
    when(mockPage.getValues()).thenReturn(Collections.emptyList());

    Iterator<com.salesforce.multicloudj.blob.driver.BlobInfo> iterator =
        gcpBlobStore.doList(request);

    assertNotNull(iterator);
    assertFalse(iterator.hasNext());

    // Test calling next() on empty iterator
    assertThrows(
        NoSuchElementException.class,
        () -> {
          iterator.next();
        });
  }

  @Test
  void testDoList_Iterator_SingleElement() {
    ListBlobsRequest request = ListBlobsRequest.builder().withPrefix("test/").build();

    Blob mockBlobForList = mock(Blob.class);
    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class)))
        .thenReturn(mockPage);
    when(mockPage.getValues()).thenReturn(Collections.singletonList(mockBlobForList));

    Iterator<com.salesforce.multicloudj.blob.driver.BlobInfo> iterator =
        gcpBlobStore.doList(request);

    assertNotNull(iterator);
    assertTrue(iterator.hasNext());
    assertNotNull(iterator.next()); // The actual BlobInfo will be created by the transformer
    assertFalse(iterator.hasNext());
  }

  @Test
  void testDoList_Iterator_IncludesTimestamp() {
    ListBlobsRequest request = ListBlobsRequest.builder().withPrefix("test/").build();

    java.time.OffsetDateTime updateTime = java.time.OffsetDateTime.now();
    Blob mockBlobForList = mock(Blob.class);
    when(mockBlobForList.getName()).thenReturn("test/blob-key");
    when(mockBlobForList.getSize()).thenReturn(1024L);
    when(mockBlobForList.getUpdateTimeOffsetDateTime()).thenReturn(updateTime);

    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class)))
        .thenReturn(mockPage);
    when(mockPage.getValues()).thenReturn(Collections.singletonList(mockBlobForList));

    Iterator<com.salesforce.multicloudj.blob.driver.BlobInfo> iterator =
        gcpBlobStore.doList(request);

    assertNotNull(iterator);
    assertTrue(iterator.hasNext());
    com.salesforce.multicloudj.blob.driver.BlobInfo blobInfo = iterator.next();
    assertNotNull(blobInfo);
    assertEquals("test/blob-key", blobInfo.getKey());
    assertEquals(1024L, blobInfo.getObjectSize());
    assertEquals(updateTime.toInstant(), blobInfo.getLastModified());
    assertFalse(iterator.hasNext());
  }

  @Test
  void testDoList_Iterator_WithNullTimestamp() {
    ListBlobsRequest request = ListBlobsRequest.builder().withPrefix("test/").build();

    Blob mockBlobForList = mock(Blob.class);
    when(mockBlobForList.getName()).thenReturn("test/blob-key");
    when(mockBlobForList.getSize()).thenReturn(1024L);
    when(mockBlobForList.getUpdateTimeOffsetDateTime()).thenReturn(null);

    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class)))
        .thenReturn(mockPage);
    when(mockPage.getValues()).thenReturn(Collections.singletonList(mockBlobForList));

    Iterator<com.salesforce.multicloudj.blob.driver.BlobInfo> iterator =
        gcpBlobStore.doList(request);

    assertNotNull(iterator);
    assertTrue(iterator.hasNext());
    com.salesforce.multicloudj.blob.driver.BlobInfo blobInfo = iterator.next();
    assertNotNull(blobInfo);
    assertEquals("test/blob-key", blobInfo.getKey());
    assertEquals(1024L, blobInfo.getObjectSize());
    assertNull(blobInfo.getLastModified());
    assertFalse(iterator.hasNext());
  }

  @Test
  void testProviderBuilder() {
    GcpAsyncBlobStoreProvider provider = new GcpAsyncBlobStoreProvider();
    GcpAsyncBlobStoreProvider.Builder builder = provider.builder();
    assertInstanceOf(GcpAsyncBlobStore.Builder.class, builder);

    var store =
        builder
            .withEndpoint(URI.create("https://endpoint.example.com"))
            .withProxyEndpoint(URI.create("https://proxy.example.com:443"))
            .withSocketTimeout(Duration.ofMinutes(1))
            .withIdleConnectionTimeout(Duration.ofMinutes(5))
            .withMaxConnections(100)
            .withExecutorService(ForkJoinPool.commonPool())
            .build();

    assertNotNull(store);
    assertEquals(GcpConstants.PROVIDER_ID, store.getProviderId());
  }

  @Test
  void testBuildHttpClient_inheritsGcpDefaultsWhenMaxConnectionsUnset() throws Exception {
    GcpBlobStore.Builder builder = new GcpBlobStore.Builder();

    PoolingHttpClientConnectionManager connectionManager =
        extractConnectionManager(invokeBuildHttpClient(builder));

    // GCP's ApacheHttpTransport.newDefaultHttpClientBuilder() sets 200/20; we must not
    // override those when the caller did not set maxConnections.
    assertEquals(200, connectionManager.getMaxTotal());
    assertEquals(20, connectionManager.getDefaultMaxPerRoute());
  }

  @Test
  void testBuildHttpClient_usesExplicitMaxConnections() throws Exception {
    GcpBlobStore.Builder builder =
        (GcpBlobStore.Builder) new GcpBlobStore.Builder().withMaxConnections(123);

    PoolingHttpClientConnectionManager connectionManager =
        extractConnectionManager(invokeBuildHttpClient(builder));

    assertEquals(123, connectionManager.getMaxTotal());
    assertEquals(123, connectionManager.getDefaultMaxPerRoute());
  }

  private static CloseableHttpClient invokeBuildHttpClient(GcpBlobStore.Builder builder)
      throws Exception {
    Method method =
        GcpBlobStore.Builder.class.getDeclaredMethod(
            "buildHttpClient", GcpBlobStore.Builder.class);
    method.setAccessible(true);
    return (CloseableHttpClient) method.invoke(null, builder);
  }

  private static PoolingHttpClientConnectionManager extractConnectionManager(
      CloseableHttpClient httpClient) throws Exception {
    // Apache's InternalHttpClient holds the connection manager on a private "connManager" field.
    Field field = httpClient.getClass().getDeclaredField("connManager");
    field.setAccessible(true);
    return (PoolingHttpClientConnectionManager) field.get(httpClient);
  }

  @Test
  void testShouldConfigureHttpClient_falseWhenNothingSet() throws Exception {
    GcpBlobStore.Builder builder = new GcpBlobStore.Builder();
    assertFalse(invokeShouldConfigureHttpClient(builder));
  }

  @Test
  void testShouldConfigureHttpClient_trueWhenMaxConnectionsSet() throws Exception {
    GcpBlobStore.Builder builder =
        (GcpBlobStore.Builder) new GcpBlobStore.Builder().withMaxConnections(10);
    assertTrue(invokeShouldConfigureHttpClient(builder));
  }

  @Test
  void testShouldConfigureHttpClient_trueWhenSocketTimeoutSet() throws Exception {
    GcpBlobStore.Builder builder =
        (GcpBlobStore.Builder)
            new GcpBlobStore.Builder().withSocketTimeout(Duration.ofSeconds(5));
    assertTrue(invokeShouldConfigureHttpClient(builder));
  }

  @Test
  void testShouldConfigureHttpClient_trueWhenIdleConnectionTimeoutSet() throws Exception {
    GcpBlobStore.Builder builder =
        (GcpBlobStore.Builder)
            new GcpBlobStore.Builder().withIdleConnectionTimeout(Duration.ofSeconds(5));
    assertTrue(invokeShouldConfigureHttpClient(builder));
  }

  @Test
  void testShouldConfigureHttpClient_trueWhenProxyEndpointSet() throws Exception {
    GcpBlobStore.Builder builder =
        (GcpBlobStore.Builder)
            new GcpBlobStore.Builder().withProxyEndpoint(URI.create("http://proxy.example:3128"));
    assertTrue(invokeShouldConfigureHttpClient(builder));
  }

  private static boolean invokeShouldConfigureHttpClient(GcpBlobStore.Builder builder)
      throws Exception {
    Method method =
        GcpBlobStore.Builder.class.getDeclaredMethod(
            "shouldConfigureHttpClient", GcpBlobStore.Builder.class);
    method.setAccessible(true);
    return (Boolean) method.invoke(null, builder);
  }

  private static UploadResult makeUploadResult(String key, TransferStatus status, Exception ex) {
    BlobInfo blobInfo = BlobInfo.newBuilder(TEST_BUCKET, key).build();
    UploadResult.Builder b = UploadResult.newBuilder(blobInfo, status);
    if (status == TransferStatus.SUCCESS) {
      b.setUploadedBlob(blobInfo);
    }
    if (ex != null) {
      b.setException(ex);
    }
    return b.build();
  }

  private static DownloadResult makeDownloadResult(
      String key, Path destination, TransferStatus status, Exception ex) {
    return makeDownloadResult(
        BlobInfo.newBuilder(TEST_BUCKET, key).build(), destination, status, ex);
  }

  // BlobInfo.Builder#setSize is not public, so a sized input is mocked.
  private static DownloadResult makeDownloadResult(
      String key, long size, Path destination, TransferStatus status, Exception ex) {
    BlobInfo input = mock(BlobInfo.class);
    lenient().when(input.getName()).thenReturn(key);
    lenient().when(input.getSize()).thenReturn(size);
    return makeDownloadResult(input, destination, status, ex);
  }

  private static DownloadResult makeDownloadResult(
      BlobInfo input, Path destination, TransferStatus status, Exception ex) {
    DownloadResult.Builder b = DownloadResult.newBuilder(input, status);
    if (destination != null) {
      b.setOutputDestination(destination);
    }
    if (ex != null) {
      b.setException(ex);
    }
    return b.build();
  }

  @Test
  void testUploadDirectory_Success() throws Exception {
    // Given
    DirectoryUploadRequest request =
        DirectoryUploadRequest.builder()
            .localSourceDirectory(tempDir.toString())
            .prefix("uploads/")
            .includeSubFolders(true)
            .build();

    Path file1 = tempDir.resolve("file1.txt");
    Path file2 = tempDir.resolve("subdir").resolve("file2.txt");

    List<Path> filePaths = List.of(file1, file2);
    when(mockTransformer.toFilePaths(request)).thenReturn(filePaths);

    UploadJob mockJob = mock(UploadJob.class);
    when(mockJob.getUploadResults())
        .thenReturn(
            List.of(
                makeUploadResult("uploads/file1.txt", TransferStatus.SUCCESS, null),
                makeUploadResult("uploads/subdir/file2.txt", TransferStatus.SUCCESS, null)));
    when(mockTransferManager.uploadFiles(anyList(), any(ParallelUploadConfig.class)))
        .thenReturn(mockJob);

    // When
    DirectoryUploadResponse response = gcpBlobStore.uploadDirectory(request);

    // Then
    assertNotNull(response);
    assertTrue(response.getFailedTransfers().isEmpty());
    ArgumentCaptor<ParallelUploadConfig> configCaptor =
        ArgumentCaptor.forClass(ParallelUploadConfig.class);
    verify(mockTransferManager).uploadFiles(eq(filePaths), configCaptor.capture());
    assertEquals(TEST_BUCKET, configCaptor.getValue().getBucketName());
  }

  @Test
  void testUploadDirectory_WithTags() throws Exception {
    // Given
    Map<String, String> tags = Map.of("tag1", "value1", "tag2", "value2");
    DirectoryUploadRequest request =
        DirectoryUploadRequest.builder()
            .localSourceDirectory(tempDir.toString())
            .prefix("uploads/")
            .includeSubFolders(true)
            .tags(tags)
            .build();

    Path file1 = tempDir.resolve("file1.txt");
    Path file2 = tempDir.resolve("subdir").resolve("file2.txt");

    when(mockTransformer.toFilePaths(request)).thenReturn(List.of(file1, file2));
    when(mockTransformer.toBlobKey(eq(tempDir), eq(file1), eq("uploads/")))
        .thenReturn("uploads/file1.txt");
    when(mockTransformer.toBlobKey(eq(tempDir), eq(file2), eq("uploads/")))
        .thenReturn("uploads/subdir/file2.txt");

    UploadJob mockJob = mock(UploadJob.class);
    when(mockJob.getUploadResults())
        .thenReturn(
            List.of(
                makeUploadResult("uploads/file1.txt", TransferStatus.SUCCESS, null),
                makeUploadResult("uploads/subdir/file2.txt", TransferStatus.SUCCESS, null)));
    when(mockTransferManager.uploadFiles(anyList(), any(ParallelUploadConfig.class)))
        .thenReturn(mockJob);

    // When
    gcpBlobStore.uploadDirectory(request);

    // Then - capture config and exercise the UploadBlobInfoFactory to verify tags are applied
    ArgumentCaptor<ParallelUploadConfig> configCaptor =
        ArgumentCaptor.forClass(ParallelUploadConfig.class);
    verify(mockTransferManager).uploadFiles(anyList(), configCaptor.capture());
    ParallelUploadConfig config = configCaptor.getValue();

    BlobInfo produced1 =
        config.getUploadBlobInfoFactory().apply(TEST_BUCKET, file1.toString());
    BlobInfo produced2 =
        config.getUploadBlobInfoFactory().apply(TEST_BUCKET, file2.toString());

    assertEquals("uploads/file1.txt", produced1.getName());
    assertEquals("uploads/subdir/file2.txt", produced2.getName());
    for (BlobInfo blobInfo : List.of(produced1, produced2)) {
      assertNotNull(blobInfo.getMetadata());
      assertEquals("value1", blobInfo.getMetadata().get("gcp-tag-tag1"));
      assertEquals("value2", blobInfo.getMetadata().get("gcp-tag-tag2"));
    }
  }

  @Test
  void testUploadDirectory_WithKmsKeyId() throws Exception {
    String kmsKeyId = "projects/p/locations/us/keyRings/r/cryptoKeys/k";
    DirectoryUploadRequest request =
        DirectoryUploadRequest.builder()
            .localSourceDirectory(tempDir.toString())
            .prefix("uploads/")
            .includeSubFolders(true)
            .kmsKeyId(kmsKeyId)
            .build();

    Path file1 = tempDir.resolve("file1.txt");
    when(mockTransformer.toFilePaths(request)).thenReturn(List.of(file1));

    UploadJob mockJob = mock(UploadJob.class);
    when(mockJob.getUploadResults())
        .thenReturn(List.of(makeUploadResult("uploads/file1.txt", TransferStatus.SUCCESS, null)));
    when(mockTransferManager.uploadFiles(anyList(), any(ParallelUploadConfig.class)))
        .thenReturn(mockJob);

    gcpBlobStore.uploadDirectory(request);

    ArgumentCaptor<ParallelUploadConfig> configCaptor =
        ArgumentCaptor.forClass(ParallelUploadConfig.class);
    verify(mockTransferManager).uploadFiles(anyList(), configCaptor.capture());
    List<Storage.BlobWriteOption> writeOpts = configCaptor.getValue().getWriteOptsPerRequest();
    assertNotNull(writeOpts);
    assertEquals(1, writeOpts.size());
    assertEquals(Storage.BlobWriteOption.kmsKeyName(kmsKeyId), writeOpts.get(0));
  }

  @Test
  void testUploadDirectory_WithoutKmsKeyId_NoWriteOpts() throws Exception {
    DirectoryUploadRequest request =
        DirectoryUploadRequest.builder()
            .localSourceDirectory(tempDir.toString())
            .prefix("uploads/")
            .includeSubFolders(true)
            .build();

    Path file1 = tempDir.resolve("file1.txt");
    when(mockTransformer.toFilePaths(request)).thenReturn(List.of(file1));

    UploadJob mockJob = mock(UploadJob.class);
    when(mockJob.getUploadResults())
        .thenReturn(List.of(makeUploadResult("uploads/file1.txt", TransferStatus.SUCCESS, null)));
    when(mockTransferManager.uploadFiles(anyList(), any(ParallelUploadConfig.class)))
        .thenReturn(mockJob);

    gcpBlobStore.uploadDirectory(request);

    ArgumentCaptor<ParallelUploadConfig> configCaptor =
        ArgumentCaptor.forClass(ParallelUploadConfig.class);
    verify(mockTransferManager).uploadFiles(anyList(), configCaptor.capture());
    List<Storage.BlobWriteOption> writeOpts = configCaptor.getValue().getWriteOptsPerRequest();
    assertTrue(writeOpts == null || writeOpts.isEmpty());
  }

  @Test
  void testUploadDirectory_WithEmptyKmsKeyId_NoWriteOpts() throws Exception {
    DirectoryUploadRequest request =
        DirectoryUploadRequest.builder()
            .localSourceDirectory(tempDir.toString())
            .prefix("uploads/")
            .includeSubFolders(true)
            .kmsKeyId("")
            .build();

    Path file1 = tempDir.resolve("file1.txt");
    when(mockTransformer.toFilePaths(request)).thenReturn(List.of(file1));

    UploadJob mockJob = mock(UploadJob.class);
    when(mockJob.getUploadResults())
        .thenReturn(List.of(makeUploadResult("uploads/file1.txt", TransferStatus.SUCCESS, null)));
    when(mockTransferManager.uploadFiles(anyList(), any(ParallelUploadConfig.class)))
        .thenReturn(mockJob);

    gcpBlobStore.uploadDirectory(request);

    ArgumentCaptor<ParallelUploadConfig> configCaptor =
        ArgumentCaptor.forClass(ParallelUploadConfig.class);
    verify(mockTransferManager).uploadFiles(anyList(), configCaptor.capture());
    List<Storage.BlobWriteOption> writeOpts = configCaptor.getValue().getWriteOptsPerRequest();
    assertTrue(writeOpts == null || writeOpts.isEmpty());
  }

  @Test
  void testUploadDirectory_WithUseKmsManagedKey_NoWriteOpts() throws Exception {
    // GCS uses CMEK keys only; there is no service-managed-KMS equivalent. The
    // useKmsManagedKey flag must be silently ignored so that a caller toggling it
    // does not accidentally add write options.
    DirectoryUploadRequest request =
        DirectoryUploadRequest.builder()
            .localSourceDirectory(tempDir.toString())
            .prefix("uploads/")
            .includeSubFolders(true)
            .useKmsManagedKey(true)
            .build();

    Path file1 = tempDir.resolve("file1.txt");
    when(mockTransformer.toFilePaths(request)).thenReturn(List.of(file1));

    UploadJob mockJob = mock(UploadJob.class);
    when(mockJob.getUploadResults())
        .thenReturn(List.of(makeUploadResult("uploads/file1.txt", TransferStatus.SUCCESS, null)));
    when(mockTransferManager.uploadFiles(anyList(), any(ParallelUploadConfig.class)))
        .thenReturn(mockJob);

    gcpBlobStore.uploadDirectory(request);

    ArgumentCaptor<ParallelUploadConfig> configCaptor =
        ArgumentCaptor.forClass(ParallelUploadConfig.class);
    verify(mockTransferManager).uploadFiles(anyList(), configCaptor.capture());
    List<Storage.BlobWriteOption> writeOpts = configCaptor.getValue().getWriteOptsPerRequest();
    assertTrue(writeOpts == null || writeOpts.isEmpty());
  }

  /**
   * Regression test for the relative-source-directory case. The real GCS TransferManager
   * always calls our factory with {@code sourceFile.toAbsolutePath().toString()} as the
   * filename argument (see
   * {@code com.google.cloud.storage.transfermanager.TransferManagerImpl#uploadFiles}).
   * Our factory must therefore be able to relativize against the source dir even when the
   * caller supplied a relative {@code localSourceDirectory}. This exercises the real
   * {@link GcpTransformer} (not a mock) so that {@code Path#relativize} is actually invoked.
   */
  @Test
  void testUploadDirectory_RelativeSourceDirectoryResolvedToAbsolute() throws Exception {
    // Given - a relative localSourceDirectory
    String relativeSourceDir = "./relative-test-dir-" + System.nanoTime();
    DirectoryUploadRequest request =
        DirectoryUploadRequest.builder()
            .localSourceDirectory(relativeSourceDir)
            .prefix("uploads/")
            .build();

    // Use the real transformer so Path#relativize is actually exercised. The
    // toFilePaths() list just needs to be non-empty so that the implementation
    // invokes the TransferManager; the actual Path values aren't walked because
    // the TransferManager is mocked out.
    Path dummyPath = Paths.get(relativeSourceDir, "subdir", "file.txt");
    GcpTransformer realTransformer = Mockito.spy(new GcpTransformer(TEST_BUCKET));
    doReturn(List.of(dummyPath))
        .when(realTransformer)
        .toFilePaths(any(DirectoryUploadRequest.class));
    when(mockTransformerSupplier.get(TEST_BUCKET)).thenReturn(realTransformer);
    GcpBlobStore.Builder builder =
        (GcpBlobStore.Builder)
            new GcpBlobStore.Builder()
                .withStorage(mockStorage)
                .withTransformerSupplier(mockTransformerSupplier)
                .withBucket(TEST_BUCKET);
    GcpBlobStore store = new GcpBlobStore(builder, mockStorage, mpuClient, mockTransferManager);

    UploadJob mockJob = mock(UploadJob.class);
    when(mockJob.getUploadResults()).thenReturn(List.of());
    when(mockTransferManager.uploadFiles(anyList(), any(ParallelUploadConfig.class)))
        .thenReturn(mockJob);

    // When
    store.uploadDirectory(request);

    // Then - capture the ParallelUploadConfig and simulate what the real TransferManager
    // does: pass the file's toAbsolutePath().toString() to the factory.
    ArgumentCaptor<ParallelUploadConfig> captor =
        ArgumentCaptor.forClass(ParallelUploadConfig.class);
    verify(mockTransferManager).uploadFiles(anyList(), captor.capture());

    Path absoluteFile =
        Paths.get(relativeSourceDir).toAbsolutePath().resolve("subdir").resolve("file.txt");

    // Without the toAbsolutePath() fix for sourceDir, this call would throw
    // IllegalArgumentException from Path#relativize due to relative/absolute mismatch.
    BlobInfo produced =
        captor.getValue().getUploadBlobInfoFactory().apply(TEST_BUCKET, absoluteFile.toString());
    assertEquals("uploads/subdir/file.txt", produced.getName());
  }

  @Test
  void testUploadDirectory_WithObjectLock() throws Exception {
    Instant retainUntil = Instant.now().plusSeconds(86400);
    ObjectLockConfiguration objectLock =
        ObjectLockConfiguration.builder()
            .mode(RetentionMode.GOVERNANCE)
            .retainUntilDate(retainUntil)
            .legalHold(true)
            .useEventBasedHold(false)
            .build();

    DirectoryUploadRequest request =
        DirectoryUploadRequest.builder()
            .localSourceDirectory(tempDir.toString())
            .prefix("uploads/")
            .includeSubFolders(true)
            .objectLock(objectLock)
            .build();

    Path file1 = tempDir.resolve("file1.txt");
    Files.write(file1, "content1".getBytes());
    Path absoluteSourceDir = tempDir.toAbsolutePath();
    Path absoluteFile1 = file1.toAbsolutePath();
    List<Path> filePaths = List.of(file1);

    when(mockTransformer.toFilePaths(request)).thenReturn(filePaths);
    when(mockTransformer.toBlobKey(eq(absoluteSourceDir), eq(absoluteFile1), eq("uploads/")))
        .thenReturn("uploads/file1.txt");

    BlobInfo mockFileBlobInfo = mock(BlobInfo.class);
    when(mockTransformer.toBlobInfo(
            eq("uploads/file1.txt"),
            anyMap(),
            isNull(),
            isNull(),
            nullable(ChecksumMethod.class),
            eq(objectLock),
            isNull()))
        .thenReturn(mockFileBlobInfo);

    UploadJob mockJob = mock(UploadJob.class);
    when(mockJob.getUploadResults())
        .thenReturn(List.of(makeUploadResult("uploads/file1.txt", TransferStatus.SUCCESS, null)));
    when(mockTransferManager.uploadFiles(anyList(), any(ParallelUploadConfig.class)))
        .thenReturn(mockJob);

    DirectoryUploadResponse response = gcpBlobStore.uploadDirectory(request);

    assertNotNull(response);
    assertTrue(response.getFailedTransfers().isEmpty());

    ArgumentCaptor<ParallelUploadConfig> configCaptor =
        ArgumentCaptor.forClass(ParallelUploadConfig.class);
    verify(mockTransferManager).uploadFiles(eq(filePaths), configCaptor.capture());
    BlobInfo produced =
        configCaptor
            .getValue()
            .getUploadBlobInfoFactory()
            .apply(TEST_BUCKET, absoluteFile1.toString());
    assertEquals(mockFileBlobInfo, produced);

    verify(mockStorage, never()).createFrom(any(BlobInfo.class), any(Path.class));
  }

  @Test
  void testUploadDirectory_WithFailures() throws Exception {
    // Given
    DirectoryUploadRequest request =
        DirectoryUploadRequest.builder()
            .localSourceDirectory(tempDir.toString())
            .prefix("uploads/")
            .includeSubFolders(true)
            .build();

    Path file1 = tempDir.resolve("file1.txt");

    when(mockTransformer.toFilePaths(request)).thenReturn(List.of(file1));

    UploadJob mockJob = mock(UploadJob.class);
    RuntimeException cause = new RuntimeException("Upload failed");
    when(mockJob.getUploadResults())
        .thenReturn(
            List.of(makeUploadResult("uploads/file1.txt", TransferStatus.FAILED_TO_FINISH, cause)));
    when(mockTransferManager.uploadFiles(anyList(), any(ParallelUploadConfig.class)))
        .thenReturn(mockJob);

    // When
    DirectoryUploadResponse response = gcpBlobStore.uploadDirectory(request);

    // Then
    assertNotNull(response);
    assertEquals(1, response.getFailedTransfers().size());
    FailedBlobUpload failedUpload = response.getFailedTransfers().get(0);
    assertEquals(cause, failedUpload.getException());
    assertEquals("Upload failed", failedUpload.getException().getMessage());
  }

  @Test
  void testUploadDirectory_EmptyDirectory() throws Exception {
    // Given
    DirectoryUploadRequest request =
        DirectoryUploadRequest.builder()
            .localSourceDirectory(tempDir.toString())
            .prefix("uploads/")
            .includeSubFolders(true)
            .build();

    when(mockTransformer.toFilePaths(request)).thenReturn(List.of());

    // When
    DirectoryUploadResponse response = gcpBlobStore.uploadDirectory(request);

    // Then - failedTransfers must be a non-null empty list (matches AWS contract).
    assertNotNull(response);
    assertNotNull(
        response.getFailedTransfers(),
        "failedTransfers must be a non-null empty list when nothing failed");
    assertTrue(response.getFailedTransfers().isEmpty());
    verify(mockTransferManager, never())
        .uploadFiles(anyList(), any(ParallelUploadConfig.class));
  }

  @Test
  void testDownloadDirectory_Success() throws Exception {
    // Given
    DirectoryDownloadRequest request =
        DirectoryDownloadRequest.builder()
            .prefixToDownload("uploads/")
            .localDestinationDirectory(tempDir.toString())
            .build();

    Blob blob1 = mock(Blob.class);
    Blob blob2 = mock(Blob.class);
    when(blob1.getName()).thenReturn("uploads/file1.txt");
    when(blob2.getName()).thenReturn("uploads/subdir/file2.txt");

    Page<Blob> mockPage = mock(Page.class);
    when(mockPage.iterateAll()).thenReturn(List.of(blob1, blob2));
    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class)))
        .thenReturn(mockPage);

    DownloadJob mockJob = mock(DownloadJob.class);
    when(mockJob.getDownloadResults())
        .thenReturn(
            List.of(
                makeDownloadResult(
                    "uploads/file1.txt",
                    tempDir.resolve("file1.txt"),
                    TransferStatus.SUCCESS,
                    null),
                makeDownloadResult(
                    "uploads/subdir/file2.txt",
                    tempDir.resolve("subdir/file2.txt"),
                    TransferStatus.SUCCESS,
                    null)));
    when(mockTransferManager.downloadBlobs(anyList(), any(ParallelDownloadConfig.class)))
        .thenReturn(mockJob);

    // When
    DirectoryDownloadResponse response = gcpBlobStore.downloadDirectory(request);

    // Then
    assertNotNull(response);
    assertTrue(response.getFailedTransfers().isEmpty());
    ArgumentCaptor<ParallelDownloadConfig> configCaptor =
        ArgumentCaptor.forClass(ParallelDownloadConfig.class);
    verify(mockTransferManager).downloadBlobs(anyList(), configCaptor.capture());
    ParallelDownloadConfig config = configCaptor.getValue();
    assertEquals(TEST_BUCKET, config.getBucketName());
    assertEquals("uploads/", config.getStripPrefix());
    assertEquals(tempDir, config.getDownloadDirectory());
  }

  @Test
  void testDownloadDirectory_WithFailures() throws Exception {
    // Given
    DirectoryDownloadRequest request =
        DirectoryDownloadRequest.builder()
            .prefixToDownload("uploads/")
            .localDestinationDirectory(tempDir.toString())
            .build();

    Blob blob1 = mock(Blob.class);
    Blob blob2 = mock(Blob.class);
    when(blob1.getName()).thenReturn("uploads/file1.txt");
    when(blob2.getName()).thenReturn("uploads/file2.txt");

    Page<Blob> mockPage = mock(Page.class);
    when(mockPage.iterateAll()).thenReturn(List.of(blob1, blob2));
    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class)))
        .thenReturn(mockPage);

    DownloadJob mockJob = mock(DownloadJob.class);
    when(mockJob.getDownloadResults())
        .thenReturn(
            List.of(
                makeDownloadResult(
                    "uploads/file1.txt",
                    tempDir.resolve("file1.txt"),
                    TransferStatus.SUCCESS,
                    null),
                makeDownloadResult(
                    "uploads/file2.txt",
                    tempDir.resolve("file2.txt"),
                    TransferStatus.FAILED_TO_FINISH,
                    new RuntimeException("Download failed"))));
    when(mockTransferManager.downloadBlobs(anyList(), any(ParallelDownloadConfig.class)))
        .thenReturn(mockJob);

    // When
    DirectoryDownloadResponse response = gcpBlobStore.downloadDirectory(request);

    // Then
    assertNotNull(response);
    assertEquals(1, response.getFailedTransfers().size());
    FailedBlobDownload failedDownload = response.getFailedTransfers().get(0);
    assertTrue(failedDownload.getException() instanceof RuntimeException);
    assertEquals("Download failed", failedDownload.getException().getMessage());
  }

  @Test
  void testDownloadDirectory_SkipsDirectoryMarkers() throws Exception {
    // Given
    DirectoryDownloadRequest request =
        DirectoryDownloadRequest.builder()
            .prefixToDownload("uploads/")
            .localDestinationDirectory(tempDir.toString())
            .build();

    Blob fileBlob = mock(Blob.class);
    Blob dirMarker = mock(Blob.class);
    when(fileBlob.getName()).thenReturn("uploads/file1.txt");
    when(fileBlob.getSize()).thenReturn(16L);
    when(dirMarker.getName()).thenReturn("uploads/subdir/"); // Directory marker
    when(dirMarker.getSize()).thenReturn(0L); // 0-byte marker matches AWS folder filter

    Page<Blob> mockPage = mock(Page.class);
    when(mockPage.iterateAll()).thenReturn(List.of(fileBlob, dirMarker));
    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class)))
        .thenReturn(mockPage);

    DownloadJob mockJob = mock(DownloadJob.class);
    when(mockJob.getDownloadResults())
        .thenReturn(
            List.of(
                makeDownloadResult(
                    "uploads/file1.txt",
                    tempDir.resolve("file1.txt"),
                    TransferStatus.SUCCESS,
                    null)));
    when(mockTransferManager.downloadBlobs(anyList(), any(ParallelDownloadConfig.class)))
        .thenReturn(mockJob);

    // When
    DirectoryDownloadResponse response = gcpBlobStore.downloadDirectory(request);

    // Then - only the non-marker blob should be forwarded to the TransferManager
    assertNotNull(response);
    assertTrue(response.getFailedTransfers().isEmpty());
    @SuppressWarnings("unchecked")
    ArgumentCaptor<List<BlobInfo>> blobsCaptor = ArgumentCaptor.forClass(List.class);
    verify(mockTransferManager)
        .downloadBlobs(blobsCaptor.capture(), any(ParallelDownloadConfig.class));
    assertEquals(1, blobsCaptor.getValue().size());
    assertEquals("uploads/file1.txt", blobsCaptor.getValue().get(0).getName());
  }

  @Test
  void testDeleteDirectory_Success() throws Exception {
    // Given
    String prefix = "uploads/";

    // Mock blobs to delete
    Blob blob1 = mock(Blob.class);
    Blob blob2 = mock(Blob.class);
    when(blob1.getName()).thenReturn("uploads/file1.txt");
    when(blob2.getName()).thenReturn("uploads/file2.txt");

    Page<Blob> mockPage = mock(Page.class);
    when(mockPage.iterateAll()).thenReturn(List.of(blob1, blob2));
    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class)))
        .thenReturn(mockPage);
    List<List<BlobId>> submitted = stubDeleteBatches(mockStorage, id -> Boolean.TRUE);

    // When
    gcpBlobStore.deleteDirectory(prefix);

    // Then
    verify(mockStorage).list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class));
    assertEquals(
        List.of(
            List.of(
                BlobId.of(TEST_BUCKET, "uploads/file1.txt"),
                BlobId.of(TEST_BUCKET, "uploads/file2.txt"))),
        submitted);
  }

  @Test
  void testDeleteDirectory_LargeBatch() throws Exception {
    // Given
    String prefix = "uploads/";
    List<Blob> blobs = mockBlobs(prefix, 2500);
    Page<Blob> mockPage = mock(Page.class);
    when(mockPage.iterateAll()).thenReturn(blobs);
    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class)))
        .thenReturn(mockPage);
    List<List<BlobId>> submitted = stubDeleteBatches(mockStorage, id -> Boolean.TRUE);

    // When
    gcpBlobStore.deleteDirectory(prefix);

    // Then
    verify(mockStorage).list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class));
    assertEquals(List.of(1000, 1000, 500), batchSizes(submitted));
  }

  @Test
  void testDeleteDirectory_ExactMultipleOfBatchSizeSendsNoEmptyBatch() {
    String prefix = "uploads/";
    List<Blob> blobs = mockBlobs(prefix, 2000);
    Page<Blob> mockPage = mock(Page.class);
    when(mockPage.iterateAll()).thenReturn(blobs);
    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class)))
        .thenReturn(mockPage);
    List<List<BlobId>> submitted = stubDeleteBatches(mockStorage, id -> Boolean.TRUE);

    gcpBlobStore.deleteDirectory(prefix);

    assertEquals(List.of(1000, 1000), batchSizes(submitted));
  }

  @Test
  void testDeleteDirectory_EmptyPrefix() throws Exception {
    // Given
    String prefix = null;

    Page<Blob> mockPage = mock(Page.class);
    when(mockPage.iterateAll()).thenReturn(List.of());
    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class)))
        .thenReturn(mockPage);

    // When & Then - should not throw exception
    gcpBlobStore.deleteDirectory(prefix);

    verify(mockStorage).list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class));
    verify(mockStorage, never()).batch();
  }

  @Test
  void testDeleteDirectory_DeletesBlobsFromAllListingPages() {
    String prefix = "uploads/";
    Blob firstPageBlob = mock(Blob.class);
    Blob secondPageBlob = mock(Blob.class);
    when(firstPageBlob.getName()).thenReturn("uploads/file1.txt");
    when(secondPageBlob.getName()).thenReturn("uploads/file2.txt");

    Page<Blob> mockPage = mock(Page.class);
    // getValues() holds only the first page; iterateAll() follows the page tokens.
    lenient().when(mockPage.getValues()).thenReturn(List.of(firstPageBlob));
    when(mockPage.iterateAll()).thenReturn(List.of(firstPageBlob, secondPageBlob));
    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class)))
        .thenReturn(mockPage);
    List<List<BlobId>> submitted = stubDeleteBatches(mockStorage, id -> Boolean.TRUE);

    gcpBlobStore.deleteDirectory(prefix);

    assertEquals(
        List.of(
            List.of(
                BlobId.of(TEST_BUCKET, "uploads/file1.txt"),
                BlobId.of(TEST_BUCKET, "uploads/file2.txt"))),
        submitted);
  }

  @Test
  void testDeleteDirectory_AbsentObjectsCountAsDeleted() {
    Page<Blob> mockPage = mock(Page.class);
    List<Blob> blobs = mockBlobs("uploads/", 3);
    when(mockPage.iterateAll()).thenReturn(blobs);
    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class)))
        .thenReturn(mockPage);
    List<List<BlobId>> submitted = stubDeleteBatches(mockStorage, id -> Boolean.FALSE);

    gcpBlobStore.deleteDirectory("uploads/");

    assertEquals(List.of(3), batchSizes(submitted));
  }

  @Test
  void testDeleteDirectory_CollectsFailuresAcrossAllBatchesAndThrowsOnce() {
    Page<Blob> mockPage = mock(Page.class);
    List<Blob> blobs = mockBlobs("uploads/", 2500);
    when(mockPage.iterateAll()).thenReturn(blobs);
    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class)))
        .thenReturn(mockPage);
    Set<String> failing =
        Set.of("uploads/file5.txt", "uploads/file1500.txt", "uploads/file2499.txt");
    List<List<BlobId>> submitted =
        stubDeleteBatches(
            mockStorage,
            id ->
                failing.contains(id.getName())
                    ? new StorageException(403, "denied")
                    : Boolean.TRUE);

    BatchOperationException e =
        assertThrows(
            BatchOperationException.class, () -> gcpBlobStore.deleteDirectory("uploads/"));

    // The first batch failing must not stop the later batches from being deleted.
    assertEquals(List.of(1000, 1000, 500), batchSizes(submitted));
    assertEquals(failing, new HashSet<>(e.getFailedItemIds()));
    assertEquals(3, e.getFailures().size());
    assertTrue(
        e.getFailures().stream()
            .allMatch(f -> f.getException() instanceof UnAuthorizedException));
  }

  @Test
  void testDeleteDirectory_SubmitFailurePropagatesUnwrapped() {
    Page<Blob> mockPage = mock(Page.class);
    List<Blob> blobs = mockBlobs("uploads/", 2);
    when(mockPage.iterateAll()).thenReturn(blobs);
    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class)))
        .thenReturn(mockPage);
    StorageBatch batch = mock(StorageBatch.class);
    StorageBatchResult<Boolean> result = mock(StorageBatchResult.class);
    when(batch.delete(any(BlobId.class))).thenReturn(result);
    StorageException requestFailure = new StorageException(500, "batch request failed");
    doThrow(requestFailure).when(batch).submit();
    when(mockStorage.batch()).thenReturn(batch);

    StorageException thrown =
        assertThrows(StorageException.class, () -> gcpBlobStore.deleteDirectory("uploads/"));

    assertSame(requestFailure, thrown);
  }

  @Test
  void testDeleteDirectory_ListingFailurePropagatesUnwrapped() {
    StorageException listFailure = new StorageException(403, "list denied");
    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class)))
        .thenThrow(listFailure);

    StorageException thrown =
        assertThrows(StorageException.class, () -> gcpBlobStore.deleteDirectory("uploads/"));

    assertSame(listFailure, thrown);
  }

  private static List<Blob> mockBlobs(String prefix, int count) {
    List<Blob> blobs = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      Blob blob = mock(Blob.class);
      when(blob.getName()).thenReturn(prefix + "file" + i + ".txt");
      blobs.add(blob);
    }
    return blobs;
  }

  private static List<Integer> batchSizes(List<List<BlobId>> submitted) {
    return submitted.stream().map(List::size).toList();
  }

  /**
   * Makes {@code storage.batch()} return batches that complete real {@link StorageBatchResult}
   * instances on submit: a Boolean outcome goes through {@code success} ({@code false} meaning the
   * object was absent) and a StorageException through {@code error}, so the production callbacks
   * run exactly as the client library drives them. Returns the BlobIds of every submitted batch, in
   * submission order, including duplicates.
   */
  @SuppressWarnings("unchecked")
  private static List<List<BlobId>> stubDeleteBatches(
      Storage storage, Function<BlobId, Object> outcome) {
    List<List<BlobId>> submitted = new ArrayList<>();
    when(storage.batch())
        .thenAnswer(
            batchInvocation -> {
              StorageBatch batch = mock(StorageBatch.class);
              List<BlobId> ids = new ArrayList<>();
              List<StorageBatchResult<Boolean>> results = new ArrayList<>();
              when(batch.delete(any(BlobId.class)))
                  .thenAnswer(
                      deleteInvocation -> {
                        ids.add(deleteInvocation.getArgument(0));
                        StorageBatchResult<Boolean> result = newBatchResult();
                        results.add(result);
                        return result;
                      });
              doAnswer(
                      submitInvocation -> {
                        submitted.add(new ArrayList<>(ids));
                        for (int n = 0; n < ids.size(); n++) {
                          Object result = outcome.apply(ids.get(n));
                          if (result instanceof StorageException) {
                            completeWithError(results.get(n), (StorageException) result);
                          } else {
                            completeWithSuccess(results.get(n), (Boolean) result);
                          }
                        }
                        return null;
                      })
                  .when(batch)
                  .submit();
              return batch;
            });
    return submitted;
  }

  // StorageBatchResult has a package-private constructor and protected completion methods that
  // only the client library calls, so they are reached reflectively.
  @SuppressWarnings("unchecked")
  private static StorageBatchResult<Boolean> newBatchResult() throws ReflectiveOperationException {
    Constructor<StorageBatchResult> constructor = StorageBatchResult.class.getDeclaredConstructor();
    constructor.setAccessible(true);
    return constructor.newInstance();
  }

  private static void completeWithSuccess(StorageBatchResult<Boolean> result, Boolean value)
      throws ReflectiveOperationException {
    Method success = BatchResult.class.getDeclaredMethod("success", Object.class);
    success.setAccessible(true);
    success.invoke(result, value);
  }

  private static void completeWithError(StorageBatchResult<Boolean> result, StorageException error)
      throws ReflectiveOperationException {
    Method failure = BatchResult.class.getDeclaredMethod("error", BaseServiceException.class);
    failure.setAccessible(true);
    failure.invoke(result, error);
  }

  @Test
  void testUploadDirectory_NullRequest() {
    // When & Then
    assertThrows(
        IllegalArgumentException.class,
        () -> {
          gcpBlobStore.uploadDirectory(null);
        });
  }

  @Test
  void testDownloadDirectory_NullRequest() {
    // When & Then
    assertThrows(
        IllegalArgumentException.class,
        () -> {
          gcpBlobStore.downloadDirectory(null);
        });
  }

  @Test
  void testProxyProviderId() {
    GcpAsyncBlobStoreProvider provider = new GcpAsyncBlobStoreProvider();
    assertEquals(GcpConstants.PROVIDER_ID, provider.getProviderId());
  }

  // ========== doDownloadDirectory Unit Tests ==========

  @Test
  void testDoDownloadDirectory_Success() throws Exception {
    // Given
    String prefix = "test-prefix/";
    String localDir = tempDir.toString();
    DirectoryDownloadRequest request =
        DirectoryDownloadRequest.builder()
            .prefixToDownload(prefix)
            .localDestinationDirectory(localDir)
            .build();

    Blob blob1 = mock(Blob.class);
    when(blob1.getName()).thenReturn("test-prefix/file1.txt");

    Blob blob2 = mock(Blob.class);
    when(blob2.getName()).thenReturn("test-prefix/subdir/file2.txt");

    Page<Blob> mockPage = mock(Page.class);
    when(mockPage.iterateAll()).thenReturn(List.of(blob1, blob2));
    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class)))
        .thenReturn(mockPage);

    DownloadJob mockJob = mock(DownloadJob.class);
    when(mockJob.getDownloadResults())
        .thenReturn(
            List.of(
                makeDownloadResult(
                    "test-prefix/file1.txt",
                    tempDir.resolve("file1.txt"),
                    TransferStatus.SUCCESS,
                    null),
                makeDownloadResult(
                    "test-prefix/subdir/file2.txt",
                    tempDir.resolve("subdir/file2.txt"),
                    TransferStatus.SUCCESS,
                    null)));
    when(mockTransferManager.downloadBlobs(anyList(), any(ParallelDownloadConfig.class)))
        .thenReturn(mockJob);

    // When
    DirectoryDownloadResponse response = gcpBlobStore.doDownloadDirectory(request);

    // Then
    assertNotNull(response);
    assertEquals(0, response.getFailedTransfers().size());
    verify(mockStorage).list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class));
    verify(mockTransferManager).downloadBlobs(anyList(), any(ParallelDownloadConfig.class));
  }

  @Test
  void testDoDownloadDirectory_NoBlobsReturnsEmptyFailedTransfers() throws Exception {
    // Verifies the failedTransfers contract: when there's nothing to download, the
    // response must contain a non-null empty list (matches AWS semantics).
    String localDir = tempDir.toString();
    DirectoryDownloadRequest request =
        DirectoryDownloadRequest.builder()
            .prefixToDownload("test-prefix/")
            .localDestinationDirectory(localDir)
            .build();

    Page<Blob> mockPage = mock(Page.class);
    when(mockPage.iterateAll()).thenReturn(List.of());
    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class)))
        .thenReturn(mockPage);

    DirectoryDownloadResponse response = gcpBlobStore.doDownloadDirectory(request);

    assertNotNull(response);
    assertNotNull(
        response.getFailedTransfers(),
        "failedTransfers must be a non-null empty list when nothing failed");
    assertTrue(response.getFailedTransfers().isEmpty());
    assertEquals(0L, response.getTotalBytesTransferred());
    verify(mockTransferManager, never())
        .downloadBlobs(anyList(), any(ParallelDownloadConfig.class));
  }

  private DirectoryDownloadResponse downloadDirectoryWithResults(DownloadResult... results)
      throws Exception {
    DirectoryDownloadRequest request =
        DirectoryDownloadRequest.builder()
            .prefixToDownload("test-prefix/")
            .localDestinationDirectory(tempDir.toString())
            .build();

    List<Blob> blobs = new ArrayList<>();
    for (DownloadResult result : results) {
      String name = result.getInput().getName();
      Blob blob = mock(Blob.class);
      when(blob.getName()).thenReturn(name);
      blobs.add(blob);
    }
    Page<Blob> mockPage = mock(Page.class);
    when(mockPage.iterateAll()).thenReturn(blobs);
    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class)))
        .thenReturn(mockPage);

    DownloadJob mockJob = mock(DownloadJob.class);
    when(mockJob.getDownloadResults()).thenReturn(List.of(results));
    when(mockTransferManager.downloadBlobs(anyList(), any(ParallelDownloadConfig.class)))
        .thenReturn(mockJob);

    return gcpBlobStore.doDownloadDirectory(request);
  }

  @Test
  void testDoDownloadDirectory_AllSucceededReportsTotalBytes() throws Exception {
    DirectoryDownloadResponse response =
        downloadDirectoryWithResults(
            makeDownloadResult(
                "test-prefix/a.txt", 100L, tempDir.resolve("a.txt"), TransferStatus.SUCCESS, null),
            makeDownloadResult(
                "test-prefix/b.txt", 23L, tempDir.resolve("b.txt"), TransferStatus.SUCCESS, null));

    assertEquals(123L, response.getTotalBytesTransferred());
  }

  @Test
  void testDoDownloadDirectory_PartialFailureReportsSucceededBytes() throws Exception {
    DirectoryDownloadResponse response =
        downloadDirectoryWithResults(
            makeDownloadResult(
                "test-prefix/a.txt", 100L, tempDir.resolve("a.txt"), TransferStatus.SUCCESS, null),
            makeDownloadResult(
                "test-prefix/b.txt",
                23L,
                null,
                TransferStatus.FAILED_TO_FINISH,
                new RuntimeException("boom")));

    assertEquals(1, response.getFailedTransfers().size());
    assertEquals(100L, response.getTotalBytesTransferred());
  }

  @Test
  void testDoDownloadDirectory_SkipsFolderMarkers() throws Exception {
    // Given
    String prefix = "test-prefix/";
    String localDir = tempDir.toString();
    DirectoryDownloadRequest request =
        DirectoryDownloadRequest.builder()
            .prefixToDownload(prefix)
            .localDestinationDirectory(localDir)
            .build();

    Blob folderMarker = mock(Blob.class);
    when(folderMarker.getName()).thenReturn("test-prefix/subdir/");
    when(folderMarker.getSize()).thenReturn(0L); // 0-byte marker matches AWS folder filter

    Blob realFile = mock(Blob.class);
    when(realFile.getName()).thenReturn("test-prefix/file.txt");
    when(realFile.getSize()).thenReturn(8L);

    Page<Blob> mockPage = mock(Page.class);
    when(mockPage.iterateAll()).thenReturn(List.of(folderMarker, realFile));
    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class)))
        .thenReturn(mockPage);

    DownloadJob mockJob = mock(DownloadJob.class);
    when(mockJob.getDownloadResults())
        .thenReturn(
            List.of(
                makeDownloadResult(
                    "test-prefix/file.txt",
                    tempDir.resolve("file.txt"),
                    TransferStatus.SUCCESS,
                    null)));
    when(mockTransferManager.downloadBlobs(anyList(), any(ParallelDownloadConfig.class)))
        .thenReturn(mockJob);

    // When
    DirectoryDownloadResponse response = gcpBlobStore.doDownloadDirectory(request);

    // Then - only the non-marker blob is forwarded to the TransferManager
    assertNotNull(response);
    assertEquals(0, response.getFailedTransfers().size());
    @SuppressWarnings("unchecked")
    ArgumentCaptor<List<BlobInfo>> blobsCaptor = ArgumentCaptor.forClass(List.class);
    verify(mockTransferManager)
        .downloadBlobs(blobsCaptor.capture(), any(ParallelDownloadConfig.class));
    assertEquals(1, blobsCaptor.getValue().size());
    assertEquals("test-prefix/file.txt", blobsCaptor.getValue().get(0).getName());
  }

  private List<BlobInfo> downloadDirectoryWithExclusions(
      List<String> prefixesToExclude, String... keys) throws Exception {
    DirectoryDownloadRequest request =
        DirectoryDownloadRequest.builder()
            .prefixToDownload("test-prefix/")
            .localDestinationDirectory(tempDir.toString())
            .prefixesToExclude(prefixesToExclude)
            .build();

    List<Blob> blobs = new ArrayList<>();
    for (String key : keys) {
      Blob blob = mock(Blob.class);
      when(blob.getName()).thenReturn(key);
      when(blob.getSize()).thenReturn(8L);
      blobs.add(blob);
    }
    Page<Blob> mockPage = mock(Page.class);
    when(mockPage.iterateAll()).thenReturn(blobs);
    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class)))
        .thenReturn(mockPage);

    List<BlobInfo> forwarded = new ArrayList<>();
    DownloadJob mockJob = mock(DownloadJob.class);
    // Lenient: unused when every blob is excluded and the TransferManager is never called.
    lenient().when(mockJob.getDownloadResults()).thenReturn(List.of());
    lenient()
        .when(mockTransferManager.downloadBlobs(anyList(), any(ParallelDownloadConfig.class)))
        .thenAnswer(
            invocation -> {
              forwarded.addAll(invocation.getArgument(0));
              return mockJob;
            });

    gcpBlobStore.doDownloadDirectory(request);
    return forwarded;
  }

  @Test
  void testDoDownloadDirectory_ExcludesKeysMatchingPrefixes() throws Exception {
    List<BlobInfo> forwarded =
        downloadDirectoryWithExclusions(
            List.of("test-prefix/logs/", "test-prefix/tmp"),
            "test-prefix/data.txt",
            "test-prefix/logs/app.log",
            "test-prefix/tmp-file.txt",
            "test-prefix/sub/logs/keep.txt");

    // Matching is against the full key, so only keys that *start with* an entry are dropped.
    assertEquals(
        List.of("test-prefix/data.txt", "test-prefix/sub/logs/keep.txt"),
        forwarded.stream().map(BlobInfo::getName).toList());
  }

  @Test
  void testDoDownloadDirectory_NullExclusionsKeepsAllBlobs() throws Exception {
    List<BlobInfo> forwarded =
        downloadDirectoryWithExclusions(null, "test-prefix/a.txt", "test-prefix/b.txt");

    assertEquals(2, forwarded.size());
  }

  @Test
  void testDoDownloadDirectory_EmptyExclusionsKeepsAllBlobs() throws Exception {
    List<BlobInfo> forwarded =
        downloadDirectoryWithExclusions(List.of(), "test-prefix/a.txt", "test-prefix/b.txt");

    assertEquals(2, forwarded.size());
  }

  @Test
  void testDoDownloadDirectory_AllBlobsExcludedSkipsTransferManager() throws Exception {
    List<BlobInfo> forwarded =
        downloadDirectoryWithExclusions(
            List.of("test-prefix/"), "test-prefix/a.txt", "test-prefix/b.txt");

    assertEquals(0, forwarded.size());
    verify(mockTransferManager, never())
        .downloadBlobs(anyList(), any(ParallelDownloadConfig.class));
  }

  @Test
  void testDoDownloadDirectory_DownloadFailure() throws Exception {
    // Given
    String prefix = "test-prefix/";
    String localDir = tempDir.toString();
    DirectoryDownloadRequest request =
        DirectoryDownloadRequest.builder()
            .prefixToDownload(prefix)
            .localDestinationDirectory(localDir)
            .build();

    Blob failingBlob = mock(Blob.class);
    when(failingBlob.getName()).thenReturn("test-prefix/failing-file.txt");

    Page<Blob> mockPage = mock(Page.class);
    when(mockPage.iterateAll()).thenReturn(List.of(failingBlob));
    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class)))
        .thenReturn(mockPage);

    DownloadJob mockJob = mock(DownloadJob.class);
    when(mockJob.getDownloadResults())
        .thenReturn(
            List.of(
                makeDownloadResult(
                    "test-prefix/failing-file.txt",
                    tempDir.resolve("failing-file.txt"),
                    TransferStatus.FAILED_TO_FINISH,
                    new RuntimeException("Download failed"))));
    when(mockTransferManager.downloadBlobs(anyList(), any(ParallelDownloadConfig.class)))
        .thenReturn(mockJob);

    // When
    DirectoryDownloadResponse response = gcpBlobStore.doDownloadDirectory(request);

    // Then
    assertNotNull(response);
    assertEquals(1, response.getFailedTransfers().size());
    assertEquals(
        "Download failed", response.getFailedTransfers().get(0).getException().getMessage());
  }

  @Test
  void testDoDownloadDirectory_NoPrefix() throws Exception {
    // Given
    String localDir = tempDir.toString();
    DirectoryDownloadRequest request =
        DirectoryDownloadRequest.builder().localDestinationDirectory(localDir).build(); // No prefix

    Blob blob = mock(Blob.class);
    when(blob.getName()).thenReturn("file.txt");

    Page<Blob> mockPage = mock(Page.class);
    when(mockPage.iterateAll()).thenReturn(List.of(blob));
    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class)))
        .thenReturn(mockPage);

    DownloadJob mockJob = mock(DownloadJob.class);
    when(mockJob.getDownloadResults())
        .thenReturn(
            List.of(
                makeDownloadResult(
                    "file.txt", tempDir.resolve("file.txt"), TransferStatus.SUCCESS, null)));
    when(mockTransferManager.downloadBlobs(anyList(), any(ParallelDownloadConfig.class)))
        .thenReturn(mockJob);

    // When
    DirectoryDownloadResponse response = gcpBlobStore.doDownloadDirectory(request);

    // Then
    assertNotNull(response);
    assertEquals(0, response.getFailedTransfers().size());
    ArgumentCaptor<ParallelDownloadConfig> captor =
        ArgumentCaptor.forClass(ParallelDownloadConfig.class);
    verify(mockTransferManager).downloadBlobs(anyList(), captor.capture());
    // When no prefix is supplied, stripPrefix must not strip anything. The GCS TransferManager
    // normalizes an unset prefix to an empty string.
    String strip = captor.getValue().getStripPrefix();
    assertTrue(strip == null || strip.isEmpty());
  }

  @Test
  void testDoDownloadDirectory_StorageException() throws Exception {
    // Given
    String prefix = "test-prefix/";
    String localDir = tempDir.toString();
    DirectoryDownloadRequest request =
        DirectoryDownloadRequest.builder()
            .prefixToDownload(prefix)
            .localDestinationDirectory(localDir)
            .build();

    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class)))
        .thenThrow(new RuntimeException("Storage error"));

    // When & Then
    assertThrows(
        SubstrateSdkException.class,
        () -> {
          gcpBlobStore.doDownloadDirectory(request);
        });
  }

  @Test
  void testDoInitiateMultipartUpload_Success() {
    // Given
    MultipartUploadRequest request =
        new MultipartUploadRequest.Builder()
            .withKey(TEST_KEY)
            .withMetadata(Map.of("key1", "value1"))
            .withTags(Map.of("tag1", "value1"))
            .withContentType("text/plain")
            .build();

    CreateMultipartUploadResponse mockGcpResponse =
        CreateMultipartUploadResponse.builder().uploadId("test-upload-id").build();

    when(mpuClient.createMultipartUpload(any(CreateMultipartUploadRequest.class)))
        .thenReturn(mockGcpResponse);

    // When
    MultipartUpload result = gcpBlobStore.doInitiateMultipartUpload(request);

    // Then
    assertNotNull(result);
    assertEquals(TEST_BUCKET, result.getBucket());
    assertEquals(TEST_KEY, result.getKey());
    assertEquals("test-upload-id", result.getId());
    assertEquals(Map.of("key1", "value1"), result.getMetadata());
    assertEquals(Map.of("tag1", "value1"), result.getTags());
    assertEquals("text/plain", result.getContentType());

    ArgumentCaptor<CreateMultipartUploadRequest> captor =
        ArgumentCaptor.forClass(CreateMultipartUploadRequest.class);
    verify(mpuClient).createMultipartUpload(captor.capture());
    assertEquals("text/plain", captor.getValue().contentType());
  }

  @Test
  void testDoInitiateMultipartUpload_WithKmsKey() {
    // Given
    String kmsKeyId = "projects/my-project/locations/us/keyRings/my-ring/cryptoKeys/my-key";
    MultipartUploadRequest request =
        new MultipartUploadRequest.Builder().withKey(TEST_KEY).withKmsKeyId(kmsKeyId).build();

    CreateMultipartUploadResponse mockGcpResponse =
        CreateMultipartUploadResponse.builder().uploadId("test-upload-id-kms").build();

    when(mpuClient.createMultipartUpload(any(CreateMultipartUploadRequest.class)))
        .thenReturn(mockGcpResponse);

    // When
    MultipartUpload result = gcpBlobStore.doInitiateMultipartUpload(request);

    // Then
    assertNotNull(result);
    assertEquals("test-upload-id-kms", result.getId());
    assertEquals(kmsKeyId, result.getKmsKeyId());

    ArgumentCaptor<CreateMultipartUploadRequest> captor =
        ArgumentCaptor.forClass(CreateMultipartUploadRequest.class);
    verify(mpuClient).createMultipartUpload(captor.capture());

    CreateMultipartUploadRequest capturedRequest = captor.getValue();
    assertEquals(TEST_BUCKET, capturedRequest.bucket());
    assertEquals(TEST_KEY, capturedRequest.key());
    // Don't verify kmsKeyName as it's an optional field
  }

  @Test
  void testDoInitiateMultipartUpload_stampsOperationContextOntoObjectMetadata() {
    OperationContext ctx =
        OperationContext.builder()
            .correlationId("req-abc-123")
            .serviceId("keystone-boxoffice")
            .tenantId("tenant-42")
            .build();
    MultipartUploadRequest request =
        new MultipartUploadRequest.Builder()
            .withKey(TEST_KEY)
            .withMetadata(Map.of("user-key", "user-value"))
            .withOperationContext(ctx)
            .build();

    when(mpuClient.createMultipartUpload(any(CreateMultipartUploadRequest.class)))
        .thenReturn(CreateMultipartUploadResponse.builder().uploadId("upload-ctx").build());

    MultipartUpload result = gcpBlobStore.doInitiateMultipartUpload(request);

    ArgumentCaptor<CreateMultipartUploadRequest> captor =
        ArgumentCaptor.forClass(CreateMultipartUploadRequest.class);
    verify(mpuClient).createMultipartUpload(captor.capture());
    Map<String, String> metadata = captor.getValue().metadata();

    assertEquals("user-value", metadata.get("user-key"));
    assertEquals(
        "req-abc-123",
        metadata.get(GcpTransformer.CORRELATION_ID_METADATA_KEY),
        "correlation id must be stamped onto the created object's metadata");
    assertEquals(
        "keystone-boxoffice",
        metadata.get(GcpTransformer.SERVICE_ID_METADATA_KEY),
        "service id must be stamped onto the created object's metadata");
    assertEquals(
        "tenant-42",
        metadata.get(GcpTransformer.TENANT_ID_METADATA_KEY),
        "tenant id must be stamped onto the created object's metadata");

    // The returned handle echoes the stamped metadata so it reflects what actually lands on the
    // object, matching the create request and a subsequent getMetadata read-back.
    Map<String, String> handleMetadata = result.getMetadata();
    assertEquals("user-value", handleMetadata.get("user-key"));
    assertEquals(
        "req-abc-123",
        handleMetadata.get(GcpTransformer.CORRELATION_ID_METADATA_KEY),
        "correlation id must be echoed onto the multipart upload handle metadata");
    assertEquals(
        "keystone-boxoffice",
        handleMetadata.get(GcpTransformer.SERVICE_ID_METADATA_KEY),
        "service id must be echoed onto the multipart upload handle metadata");
    assertEquals(
        "tenant-42",
        handleMetadata.get(GcpTransformer.TENANT_ID_METADATA_KEY),
        "tenant id must be echoed onto the multipart upload handle metadata");
  }

  @Test
  void testDoInitiateMultipartUpload_stampsContextEvenWhenNoUserMetadata() {
    OperationContext ctx = OperationContext.builder().serviceId("svc-only").build();
    MultipartUploadRequest request =
        new MultipartUploadRequest.Builder().withKey(TEST_KEY).withOperationContext(ctx).build();

    when(mpuClient.createMultipartUpload(any(CreateMultipartUploadRequest.class)))
        .thenReturn(CreateMultipartUploadResponse.builder().uploadId("upload-svc").build());

    gcpBlobStore.doInitiateMultipartUpload(request);

    ArgumentCaptor<CreateMultipartUploadRequest> captor =
        ArgumentCaptor.forClass(CreateMultipartUploadRequest.class);
    verify(mpuClient).createMultipartUpload(captor.capture());
    assertEquals(
        "svc-only",
        captor.getValue().metadata().get(GcpTransformer.SERVICE_ID_METADATA_KEY),
        "context must be stamped even when the caller supplied no metadata");
  }

  @Test
  void testDoInitiateMultipartUpload_userSuppliedContextKeyNotOverwritten() {
    OperationContext ctx = OperationContext.builder().correlationId("sdk-generated").build();
    MultipartUploadRequest request =
        new MultipartUploadRequest.Builder()
            .withKey(TEST_KEY)
            .withMetadata(Map.of(GcpTransformer.CORRELATION_ID_METADATA_KEY, "user-supplied"))
            .withOperationContext(ctx)
            .build();

    when(mpuClient.createMultipartUpload(any(CreateMultipartUploadRequest.class)))
        .thenReturn(CreateMultipartUploadResponse.builder().uploadId("upload-user").build());

    gcpBlobStore.doInitiateMultipartUpload(request);

    ArgumentCaptor<CreateMultipartUploadRequest> captor =
        ArgumentCaptor.forClass(CreateMultipartUploadRequest.class);
    verify(mpuClient).createMultipartUpload(captor.capture());
    assertEquals(
        "user-supplied",
        captor.getValue().metadata().get(GcpTransformer.CORRELATION_ID_METADATA_KEY),
        "an explicit metadata value from the caller must take precedence over the context");
  }

  @Test
  void testDoInitiateMultipartUpload_noContextLeavesMetadataUnstamped() {
    MultipartUploadRequest request =
        new MultipartUploadRequest.Builder()
            .withKey(TEST_KEY)
            .withMetadata(Map.of("user-key", "user-value"))
            .build();

    when(mpuClient.createMultipartUpload(any(CreateMultipartUploadRequest.class)))
        .thenReturn(CreateMultipartUploadResponse.builder().uploadId("upload-noctx").build());

    gcpBlobStore.doInitiateMultipartUpload(request);

    ArgumentCaptor<CreateMultipartUploadRequest> captor =
        ArgumentCaptor.forClass(CreateMultipartUploadRequest.class);
    verify(mpuClient).createMultipartUpload(captor.capture());
    Map<String, String> metadata = captor.getValue().metadata();
    assertEquals("user-value", metadata.get("user-key"));
    assertFalse(metadata.containsKey(GcpTransformer.CORRELATION_ID_METADATA_KEY));
    assertFalse(metadata.containsKey(GcpTransformer.SERVICE_ID_METADATA_KEY));
    assertFalse(metadata.containsKey(GcpTransformer.TENANT_ID_METADATA_KEY));
  }

  @Test
  void testDoInitiateMultipartUpload_blankContextIdsAreSkipped() {
    // Blank/whitespace ids must be treated as absent: no metadata key should be stamped for them,
    // while a non-blank id in the same context is still stamped.
    OperationContext ctx =
        OperationContext.builder()
            .correlationId("   ")
            .serviceId("")
            .tenantId("tenant-present")
            .build();
    MultipartUploadRequest request =
        new MultipartUploadRequest.Builder().withKey(TEST_KEY).withOperationContext(ctx).build();

    when(mpuClient.createMultipartUpload(any(CreateMultipartUploadRequest.class)))
        .thenReturn(CreateMultipartUploadResponse.builder().uploadId("upload-blank").build());

    gcpBlobStore.doInitiateMultipartUpload(request);

    ArgumentCaptor<CreateMultipartUploadRequest> captor =
        ArgumentCaptor.forClass(CreateMultipartUploadRequest.class);
    verify(mpuClient).createMultipartUpload(captor.capture());
    Map<String, String> metadata = captor.getValue().metadata();
    assertFalse(
        metadata.containsKey(GcpTransformer.CORRELATION_ID_METADATA_KEY),
        "a whitespace-only correlation id must not be stamped");
    assertFalse(
        metadata.containsKey(GcpTransformer.SERVICE_ID_METADATA_KEY),
        "a blank service id must not be stamped");
    assertEquals(
        "tenant-present",
        metadata.get(GcpTransformer.TENANT_ID_METADATA_KEY),
        "a non-blank id in the same context must still be stamped");
  }

  @Test
  void testDoInitiateMultipartUpload_NoMetadata() {
    // Given
    MultipartUploadRequest request = new MultipartUploadRequest.Builder().withKey(TEST_KEY).build();

    CreateMultipartUploadResponse mockGcpResponse =
        CreateMultipartUploadResponse.builder().uploadId("test-upload-id-no-metadata").build();

    when(mpuClient.createMultipartUpload(any(CreateMultipartUploadRequest.class)))
        .thenReturn(mockGcpResponse);

    // When
    MultipartUpload result = gcpBlobStore.doInitiateMultipartUpload(request);

    // Then
    assertNotNull(result);
    assertEquals("test-upload-id-no-metadata", result.getId());
    assertTrue(result.getMetadata().isEmpty());
    verify(mpuClient).createMultipartUpload(any(CreateMultipartUploadRequest.class));
  }

  @Test
  void testDoInitiateMultipartUpload_WithObjectLock() {
    Instant retainUntil = Instant.parse("2030-01-01T00:00:00Z");
    ObjectLockConfiguration objectLock =
        ObjectLockConfiguration.builder()
            .mode(RetentionMode.GOVERNANCE)
            .retainUntilDate(retainUntil)
            .legalHold(false)
            .build();

    MultipartUploadRequest request =
        new MultipartUploadRequest.Builder().withKey(TEST_KEY).withObjectLock(objectLock).build();

    CreateMultipartUploadResponse mockGcpResponse =
        CreateMultipartUploadResponse.builder().uploadId("test-upload-id-object-lock").build();
    when(mpuClient.createMultipartUpload(any(CreateMultipartUploadRequest.class)))
        .thenReturn(mockGcpResponse);

    MultipartUpload result = gcpBlobStore.doInitiateMultipartUpload(request);

    assertNotNull(result);
    assertEquals("test-upload-id-object-lock", result.getId());

    ArgumentCaptor<CreateMultipartUploadRequest> captor =
        ArgumentCaptor.forClass(CreateMultipartUploadRequest.class);
    verify(mpuClient).createMultipartUpload(captor.capture());

    CreateMultipartUploadRequest capturedRequest = captor.getValue();
    assertEquals(ObjectLockMode.GOVERNANCE, capturedRequest.objectLockMode());
    assertEquals(
        OffsetDateTime.ofInstant(retainUntil, ZoneOffset.UTC),
        capturedRequest.objectLockRetainUntilDate());
  }

  @Test
  void testDoUploadMultipartPart_Success() throws IOException {
    // Given
    MultipartUpload mpu =
        MultipartUpload.builder().bucket(TEST_BUCKET).key(TEST_KEY).id("test-upload-id").build();

    byte[] partData = "part data content".getBytes();
    InputStream inputStream = new ByteArrayInputStream(partData);
    MultipartPart mpp = new MultipartPart(1, inputStream, partData.length);

    UploadPartResponse mockGcpResponse = UploadPartResponse.builder().eTag("part-etag-1").build();

    when(mpuClient.uploadPart(any(UploadPartRequest.class), any(RequestBody.class)))
        .thenReturn(mockGcpResponse);

    // When
    com.salesforce.multicloudj.blob.driver.UploadPartResponse result =
        gcpBlobStore.doUploadMultipartPart(mpu, mpp);

    // Then
    assertNotNull(result);
    assertEquals(1, result.getPartNumber());
    assertEquals("part-etag-1", result.getEtag());
    assertEquals(-1, result.getSizeInBytes());

    ArgumentCaptor<UploadPartRequest> requestCaptor =
        ArgumentCaptor.forClass(UploadPartRequest.class);
    verify(mpuClient).uploadPart(requestCaptor.capture(), any(RequestBody.class));

    UploadPartRequest capturedRequest = requestCaptor.getValue();
    assertEquals(TEST_BUCKET, capturedRequest.bucket());
    assertEquals(TEST_KEY, capturedRequest.key());
    assertEquals("test-upload-id", capturedRequest.uploadId());
    assertEquals(1, capturedRequest.partNumber());
  }

  @Test
  void testDoUploadMultipartPart_MultiplePartNumbers() throws IOException {
    // Given
    MultipartUpload mpu =
        MultipartUpload.builder().bucket(TEST_BUCKET).key(TEST_KEY).id("test-upload-id").build();

    for (int partNum = 1; partNum <= 3; partNum++) {
      byte[] partData = ("part " + partNum).getBytes();
      InputStream inputStream = new ByteArrayInputStream(partData);
      MultipartPart mpp = new MultipartPart(partNum, inputStream, partData.length);

      UploadPartResponse mockGcpResponse =
          UploadPartResponse.builder().eTag("etag-" + partNum).build();

      when(mpuClient.uploadPart(any(UploadPartRequest.class), any(RequestBody.class)))
          .thenReturn(mockGcpResponse);

      // When
      com.salesforce.multicloudj.blob.driver.UploadPartResponse result =
          gcpBlobStore.doUploadMultipartPart(mpu, mpp);

      // Then
      assertNotNull(result);
      assertEquals(partNum, result.getPartNumber());
      assertEquals("etag-" + partNum, result.getEtag());
    }
  }

  @Test
  void testDoUploadMultipartPart_IOError() throws IOException {
    // Given
    MultipartUpload mpu =
        MultipartUpload.builder().bucket(TEST_BUCKET).key(TEST_KEY).id("test-upload-id").build();

    InputStream errorStream = mock(InputStream.class);
    MultipartPart mpp = new MultipartPart(1, errorStream, 100);

    // Mock the read method with correct signature (byte[], int, int)
    when(errorStream.read(any(byte[].class), anyInt(), anyInt()))
        .thenThrow(new IOException("Read error"));

    // When & Then
    assertThrows(
        SubstrateSdkException.class,
        () -> {
          gcpBlobStore.doUploadMultipartPart(mpu, mpp);
        });
  }

  @Test
  void testDoCompleteMultipartUpload_Success() {
    // Given
    MultipartUpload mpu =
        MultipartUpload.builder().bucket(TEST_BUCKET).key(TEST_KEY).id("test-upload-id").build();

    List<com.salesforce.multicloudj.blob.driver.UploadPartResponse> parts =
        Arrays.asList(
            new com.salesforce.multicloudj.blob.driver.UploadPartResponse(1, "etag-1", 1024L),
            new com.salesforce.multicloudj.blob.driver.UploadPartResponse(2, "etag-2", 2048L),
            new com.salesforce.multicloudj.blob.driver.UploadPartResponse(3, "etag-3", 512L));

    CompleteMultipartUploadResponse mockGcpResponse =
        CompleteMultipartUploadResponse.builder().etag("complete-etag").build();

    when(mpuClient.completeMultipartUpload(any(CompleteMultipartUploadRequest.class)))
        .thenReturn(mockGcpResponse);

    // When
    MultipartUploadResponse result = gcpBlobStore.doCompleteMultipartUpload(mpu, parts);

    // Then
    assertNotNull(result);
    assertEquals("complete-etag", result.getEtag());

    ArgumentCaptor<CompleteMultipartUploadRequest> captor =
        ArgumentCaptor.forClass(CompleteMultipartUploadRequest.class);
    verify(mpuClient).completeMultipartUpload(captor.capture());

    CompleteMultipartUploadRequest capturedRequest = captor.getValue();
    assertEquals(TEST_BUCKET, capturedRequest.bucket());
    assertEquals(TEST_KEY, capturedRequest.key());
    assertEquals("test-upload-id", capturedRequest.uploadId());
    assertEquals(3, capturedRequest.multipartUpload().parts().size());
  }

  @Test
  void testDoCompleteMultipartUpload_SortsPartsByPartNumber() {
    // Given - parts in non-sequential order
    MultipartUpload mpu =
        MultipartUpload.builder().bucket(TEST_BUCKET).key(TEST_KEY).id("test-upload-id").build();

    List<com.salesforce.multicloudj.blob.driver.UploadPartResponse> parts =
        Arrays.asList(
            new com.salesforce.multicloudj.blob.driver.UploadPartResponse(3, "etag-3", 512L),
            new com.salesforce.multicloudj.blob.driver.UploadPartResponse(1, "etag-1", 1024L),
            new com.salesforce.multicloudj.blob.driver.UploadPartResponse(2, "etag-2", 2048L));

    CompleteMultipartUploadResponse mockGcpResponse =
        CompleteMultipartUploadResponse.builder().etag("complete-etag").build();

    when(mpuClient.completeMultipartUpload(any(CompleteMultipartUploadRequest.class)))
        .thenReturn(mockGcpResponse);

    // When
    MultipartUploadResponse result = gcpBlobStore.doCompleteMultipartUpload(mpu, parts);

    // Then
    assertNotNull(result);

    ArgumentCaptor<CompleteMultipartUploadRequest> captor =
        ArgumentCaptor.forClass(CompleteMultipartUploadRequest.class);
    verify(mpuClient).completeMultipartUpload(captor.capture());

    CompleteMultipartUploadRequest capturedRequest = captor.getValue();
    List<CompletedPart> completedParts = capturedRequest.multipartUpload().parts();

    // Verify parts are sorted by part number
    assertEquals(1, completedParts.get(0).partNumber());
    assertEquals(2, completedParts.get(1).partNumber());
    assertEquals(3, completedParts.get(2).partNumber());
  }

  @Test
  void testDoCompleteMultipartUpload_EmptyParts() {
    // Given
    MultipartUpload mpu =
        MultipartUpload.builder().bucket(TEST_BUCKET).key(TEST_KEY).id("test-upload-id").build();

    List<com.salesforce.multicloudj.blob.driver.UploadPartResponse> parts = Collections.emptyList();

    CompleteMultipartUploadResponse mockGcpResponse =
        CompleteMultipartUploadResponse.builder().etag("complete-etag-empty").build();

    when(mpuClient.completeMultipartUpload(any(CompleteMultipartUploadRequest.class)))
        .thenReturn(mockGcpResponse);

    // When
    MultipartUploadResponse result = gcpBlobStore.doCompleteMultipartUpload(mpu, parts);

    // Then
    assertNotNull(result);
    assertEquals("complete-etag-empty", result.getEtag());
  }

  @Test
  void testDoListMultipartUpload_Success() {
    // Given
    MultipartUpload mpu =
        MultipartUpload.builder().bucket(TEST_BUCKET).key(TEST_KEY).id("test-upload-id").build();

    // Create mock parts
    List<Part> gcpParts = new ArrayList<>();
    for (int i = 1; i <= 3; i++) {
      Part mockPart = mock(Part.class);
      when(mockPart.partNumber()).thenReturn(i);
      when(mockPart.eTag()).thenReturn("etag-" + i);
      if (i == 1) {
        when(mockPart.size()).thenReturn(1024L);
      } else if (i == 2) {
        when(mockPart.size()).thenReturn(2048L);
      } else {
        when(mockPart.size()).thenReturn(512L);
      }
      gcpParts.add(mockPart);
    }

    ListPartsResponse mockGcpResponse = mock(ListPartsResponse.class);
    when(mockGcpResponse.parts()).thenReturn(gcpParts);

    when(mpuClient.listParts(any(ListPartsRequest.class))).thenReturn(mockGcpResponse);

    // When
    List<com.salesforce.multicloudj.blob.driver.UploadPartResponse> result =
        gcpBlobStore.doListMultipartUpload(mpu);

    // Then
    assertNotNull(result);
    assertEquals(3, result.size());

    assertEquals(1, result.get(0).getPartNumber());
    assertEquals("etag-1", result.get(0).getEtag());
    assertEquals(1024L, result.get(0).getSizeInBytes());

    assertEquals(2, result.get(1).getPartNumber());
    assertEquals("etag-2", result.get(1).getEtag());
    assertEquals(2048L, result.get(1).getSizeInBytes());

    assertEquals(3, result.get(2).getPartNumber());
    assertEquals("etag-3", result.get(2).getEtag());
    assertEquals(512L, result.get(2).getSizeInBytes());

    ArgumentCaptor<ListPartsRequest> captor = ArgumentCaptor.forClass(ListPartsRequest.class);
    verify(mpuClient).listParts(captor.capture());

    ListPartsRequest capturedRequest = captor.getValue();
    assertEquals(TEST_BUCKET, capturedRequest.bucket());
    assertEquals(TEST_KEY, capturedRequest.key());
    assertEquals("test-upload-id", capturedRequest.uploadId());
  }

  @Test
  void testDoListMultipartUpload_EmptyList() {
    // Given
    MultipartUpload mpu =
        MultipartUpload.builder().bucket(TEST_BUCKET).key(TEST_KEY).id("test-upload-id").build();

    ListPartsResponse mockGcpResponse = mock(ListPartsResponse.class);
    when(mockGcpResponse.parts()).thenReturn(Collections.emptyList());

    when(mpuClient.listParts(any(ListPartsRequest.class))).thenReturn(mockGcpResponse);

    // When
    List<com.salesforce.multicloudj.blob.driver.UploadPartResponse> result =
        gcpBlobStore.doListMultipartUpload(mpu);

    // Then
    assertNotNull(result);
    assertTrue(result.isEmpty());
  }

  @Test
  void testDoAbortMultipartUpload_Success() {
    // Given
    MultipartUpload mpu =
        MultipartUpload.builder().bucket(TEST_BUCKET).key(TEST_KEY).id("test-upload-id").build();

    // When
    gcpBlobStore.doAbortMultipartUpload(mpu);

    // Then
    ArgumentCaptor<AbortMultipartUploadRequest> captor =
        ArgumentCaptor.forClass(AbortMultipartUploadRequest.class);
    verify(mpuClient).abortMultipartUpload(captor.capture());

    AbortMultipartUploadRequest capturedRequest = captor.getValue();
    assertEquals(TEST_BUCKET, capturedRequest.bucket());
    assertEquals(TEST_KEY, capturedRequest.key());
    assertEquals("test-upload-id", capturedRequest.uploadId());
  }

  @Test
  void testDoCompleteMultipartUpload_WithChecksum() {
    // Given
    MultipartUpload mpu = MultipartUpload.builder()
        .bucket(TEST_BUCKET)
        .key(TEST_KEY)
        .id("test-upload-id")
        .checksumEnabled(true)
        .build();

    List<com.salesforce.multicloudj.blob.driver.UploadPartResponse> parts = Arrays.asList(
        new com.salesforce.multicloudj.blob.driver.UploadPartResponse(1, "etag-1", 1024L),
        new com.salesforce.multicloudj.blob.driver.UploadPartResponse(2, "etag-2", 2048L)
    );

    CompleteMultipartUploadResponse mockGcpResponse = CompleteMultipartUploadResponse.builder()
        .etag("complete-etag")
        .crc32c("composite-crc32c==")
        .build();

    when(mpuClient.completeMultipartUpload(any(CompleteMultipartUploadRequest.class)))
        .thenReturn(mockGcpResponse);

    // When
    MultipartUploadResponse result = gcpBlobStore.doCompleteMultipartUpload(mpu, parts);

    // Then
    assertNotNull(result);
    assertEquals("complete-etag", result.getEtag());
    assertEquals("composite-crc32c==", result.getChecksumValue());
  }

  @Test
  void testDoInitiateMultipartUpload_WithChecksumEnabled() {
    // Given
    MultipartUploadRequest request = new MultipartUploadRequest.Builder()
        .withKey(TEST_KEY)
        .withChecksumEnabled(true)
        .build();

    CreateMultipartUploadResponse mockGcpResponse = CreateMultipartUploadResponse.builder()
        .uploadId("test-upload-id-checksum")
        .build();

    when(mpuClient.createMultipartUpload(any(CreateMultipartUploadRequest.class)))
        .thenReturn(mockGcpResponse);

    // When
    MultipartUpload result = gcpBlobStore.doInitiateMultipartUpload(request);

    // Then
    assertNotNull(result);
    assertTrue(result.isChecksumEnabled());
    assertEquals(ChecksumMethod.CRC32C, result.getChecksumAlgorithm());
  }

  @Test
  void testDoUpload_WithSha256_ThrowsUnsupportedOperationException() {
    // Given
    UploadRequest uploadRequest = UploadRequest.builder()
        .withKey(TEST_KEY)
        .withChecksumAlgorithm(ChecksumMethod.SHA256)
        .withChecksumValue("dummychecksum")
        .build();

    // When & Then
    assertThrows(
        UnsupportedOperationException.class,
        () -> gcpBlobStore.doUpload(
            uploadRequest, new ByteArrayInputStream(TEST_CONTENT)));
  }

  @Test
  void testDoInitiateMultipartUpload_WithSha256_ThrowsUnsupportedOperationException() {
    // Given
    MultipartUploadRequest request = new MultipartUploadRequest.Builder()
        .withKey(TEST_KEY)
        .withChecksumAlgorithm(ChecksumMethod.SHA256)
        .build();

    // When & Then
    assertThrows(
        UnsupportedOperationException.class,
        () -> gcpBlobStore.doInitiateMultipartUpload(request));
  }

  @Test
  void testDoUpload_WithCrc64_ThrowsUnsupportedOperationException() {
    // GCS does not expose CRC64; an explicit CRC64 request must be rejected.
    UploadRequest uploadRequest = UploadRequest.builder()
        .withKey(TEST_KEY)
        .withChecksumAlgorithm(ChecksumMethod.CRC64)
        .withChecksumValue("dummychecksum")
        .build();

    assertThrows(
        UnsupportedOperationException.class,
        () -> gcpBlobStore.doUpload(
            uploadRequest, new ByteArrayInputStream(TEST_CONTENT)));
  }

  @Test
  void testDoInitiateMultipartUpload_WithCrc64_ThrowsUnsupportedOperationException() {
    MultipartUploadRequest request = new MultipartUploadRequest.Builder()
        .withKey(TEST_KEY)
        .withChecksumAlgorithm(ChecksumMethod.CRC64)
        .build();

    assertThrows(
        UnsupportedOperationException.class,
        () -> gcpBlobStore.doInitiateMultipartUpload(request));
  }

  @Test
  void testDoInitiateMultipartUpload_WithChecksumAlgorithm_CRC32C() {
    // Given
    MultipartUploadRequest request = new MultipartUploadRequest.Builder()
        .withKey(TEST_KEY)
        .withChecksumAlgorithm(ChecksumMethod.CRC32C)
        .build();

    CreateMultipartUploadResponse mockGcpResponse =
        CreateMultipartUploadResponse.builder()
            .uploadId("test-upload-id-crc32c")
            .build();

    when(mpuClient.createMultipartUpload(
        any(CreateMultipartUploadRequest.class)))
        .thenReturn(mockGcpResponse);

    // When
    MultipartUpload result =
        gcpBlobStore.doInitiateMultipartUpload(request);

    // Then
    assertNotNull(result);
    assertTrue(result.isChecksumEnabled());
    assertEquals(
        ChecksumMethod.CRC32C, result.getChecksumAlgorithm());
  }

  @Test
  void testDoInitiateMultipartUpload_WithObjectLockConfiguration() {
    // Given
    Instant retainUntil = Instant.parse("2100-01-01T00:00:00Z");
    ObjectLockConfiguration objectLock =
        ObjectLockConfiguration.builder()
            .mode(RetentionMode.GOVERNANCE)
            .retainUntilDate(retainUntil)
            .legalHold(true)
            .useEventBasedHold(true)
            .build();
    MultipartUploadRequest request =
        new MultipartUploadRequest.Builder().withKey(TEST_KEY).withObjectLock(objectLock).build();

    CreateMultipartUploadResponse mockGcpResponse =
        CreateMultipartUploadResponse.builder().uploadId("test-upload-id").build();
    when(mpuClient.createMultipartUpload(any(CreateMultipartUploadRequest.class)))
        .thenReturn(mockGcpResponse);

    // When
    MultipartUpload result = gcpBlobStore.doInitiateMultipartUpload(request);

    // Then
    assertEquals(objectLock, result.getObjectLock());

    ArgumentCaptor<CreateMultipartUploadRequest> captor =
        ArgumentCaptor.forClass(CreateMultipartUploadRequest.class);
    verify(mpuClient).createMultipartUpload(captor.capture());
    CreateMultipartUploadRequest capturedRequest = captor.getValue();
    assertEquals(ObjectLockMode.GOVERNANCE, capturedRequest.objectLockMode());
    assertEquals(
        OffsetDateTime.ofInstant(retainUntil, ZoneOffset.UTC),
        capturedRequest.objectLockRetainUntilDate());
  }

  @Test
  void testDoCompleteMultipartUpload_WritesTagsAndExpirationFromCreationTime() {
    Map<String, String> tags = new HashMap<>();
    tags.put("Env", "Prod");
    tags.put("owner", "a b/c&d=e");
    tags.put(GcpConstants.LIFECYCLE_EXPIRATION_TAG_KEY, "30");
    MultipartUpload mpu =
        MultipartUpload.builder()
            .bucket(TEST_BUCKET)
            .key(TEST_KEY)
            .id("test-upload-id")
            .tags(tags)
            .build();
    when(mpuClient.completeMultipartUpload(any(CompleteMultipartUploadRequest.class)))
        .thenReturn(CompleteMultipartUploadResponse.builder().etag("complete-etag").build());

    OffsetDateTime creationTime = OffsetDateTime.now(ZoneOffset.UTC).minusDays(2);
    when(mockTransformer.toBlobId(TEST_BUCKET, TEST_KEY, null)).thenReturn(mockBlobId);
    when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);
    when(mockBlob.getMetadata()).thenReturn(Map.of("key1", "value1"));
    when(mockBlob.getCreateTimeOffsetDateTime()).thenReturn(creationTime);
    Blob.Builder mockBuilder = mock(Blob.Builder.class);
    Blob updatedBlob = mock(Blob.class);
    when(mockBlob.toBuilder()).thenReturn(mockBuilder);
    when(mockBuilder.setMetadata(anyMap())).thenReturn(mockBuilder);
    when(mockBuilder.build()).thenReturn(updatedBlob);

    gcpBlobStore.doCompleteMultipartUpload(
        mpu,
        List.of(new com.salesforce.multicloudj.blob.driver.UploadPartResponse(1, "etag-1", 1024L)));

    ArgumentCaptor<Map<String, String>> metadataCaptor = ArgumentCaptor.forClass(Map.class);
    verify(mockBuilder).setMetadata(metadataCaptor.capture());
    assertEquals(
        Map.of(
            "key1", "value1",
            "gcp-tag-Env", "Prod",
            "gcp-tag-owner", "a b/c&d=e",
            "gcp-tag-" + GcpConstants.LIFECYCLE_EXPIRATION_TAG_KEY, "30"),
        metadataCaptor.getValue());
    verify(mockBuilder).setCustomTimeOffsetDateTime(creationTime.plusDays(30));
    verify(mockStorage).update(updatedBlob, Storage.BlobTargetOption.generationMatch());
  }

  @Test
  void testDoCompleteMultipartUpload_WithoutTagsOrLegalHoldDoesNotReadOrUpdateObject() {
    MultipartUpload mpu =
        MultipartUpload.builder().bucket(TEST_BUCKET).key(TEST_KEY).id("test-upload-id").build();
    when(mpuClient.completeMultipartUpload(any(CompleteMultipartUploadRequest.class)))
        .thenReturn(CompleteMultipartUploadResponse.builder().etag("complete-etag").build());

    gcpBlobStore.doCompleteMultipartUpload(
        mpu,
        List.of(new com.salesforce.multicloudj.blob.driver.UploadPartResponse(1, "etag-1", 1024L)));

    verify(mockStorage, never()).get(any(BlobId.class));
    verify(mockStorage, never()).update(any(BlobInfo.class));
    verify(mockStorage, never()).update(any(BlobInfo.class), any(Storage.BlobTargetOption.class));
  }

  @Test
  void testDoCompleteMultipartUpload_MatchingCrc32cAppliesTagsToCompletedObject() {
    MultipartUpload mpu =
        MultipartUpload.builder()
            .bucket(TEST_BUCKET)
            .key(TEST_KEY)
            .id("test-upload-id")
            .tags(Map.of("Env", "Prod"))
            .build();
    when(mpuClient.completeMultipartUpload(any(CompleteMultipartUploadRequest.class)))
        .thenReturn(
            CompleteMultipartUploadResponse.builder()
                .etag("complete-etag")
                .crc32c("jaLPjA==")
                .build());

    Blob.Builder tagBuilder = mock(Blob.Builder.class);
    Blob taggedBlob = mock(Blob.class);
    when(mockTransformer.toBlobId(TEST_BUCKET, TEST_KEY, null)).thenReturn(mockBlobId);
    when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);
    when(mockBlob.getCrc32c()).thenReturn("jaLPjA==");
    when(mockBlob.toBuilder()).thenReturn(tagBuilder);
    when(tagBuilder.setMetadata(anyMap())).thenReturn(tagBuilder);
    when(tagBuilder.build()).thenReturn(taggedBlob);

    gcpBlobStore.doCompleteMultipartUpload(
        mpu,
        List.of(new com.salesforce.multicloudj.blob.driver.UploadPartResponse(1, "etag-1", 1024L)));

    verify(mockStorage).update(taggedBlob, Storage.BlobTargetOption.generationMatch());
  }

  @Test
  void testDoCompleteMultipartUpload_ReplacedObjectIsNotTaggedOrHeld() {
    ObjectLockConfiguration objectLock =
        ObjectLockConfiguration.builder().legalHold(true).useEventBasedHold(true).build();
    MultipartUpload mpu =
        MultipartUpload.builder()
            .bucket(TEST_BUCKET)
            .key(TEST_KEY)
            .id("test-upload-id")
            .tags(Map.of("Env", "Prod"))
            .objectLock(objectLock)
            .build();
    when(mpuClient.completeMultipartUpload(any(CompleteMultipartUploadRequest.class)))
        .thenReturn(
            CompleteMultipartUploadResponse.builder()
                .etag("complete-etag")
                .crc32c("jaLPjA==")
                .build());

    when(mockTransformer.toBlobId(TEST_BUCKET, TEST_KEY, null)).thenReturn(mockBlobId);
    when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);
    when(mockBlob.getCrc32c()).thenReturn("OGE8Qg==");

    assertThrows(
        FailedPreconditionException.class,
        () ->
            gcpBlobStore.doCompleteMultipartUpload(
                mpu,
                List.of(
                    new com.salesforce.multicloudj.blob.driver.UploadPartResponse(
                        1, "etag-1", 1024L))));

    verify(mockBlob, never()).toBuilder();
    verify(mockStorage, never()).update(any(BlobInfo.class));
    verify(mockStorage, never()).update(any(BlobInfo.class), any(Storage.BlobTargetOption.class));
  }

  @Test
  void testDoCompleteMultipartUpload_AppliesEventBasedLegalHold() {
    // Given
    ObjectLockConfiguration objectLock =
        ObjectLockConfiguration.builder().legalHold(true).useEventBasedHold(true).build();
    MultipartUpload mpu =
        MultipartUpload.builder()
            .bucket(TEST_BUCKET)
            .key(TEST_KEY)
            .id("test-upload-id")
            .objectLock(objectLock)
            .build();
    List<com.salesforce.multicloudj.blob.driver.UploadPartResponse> parts =
        List.of(new com.salesforce.multicloudj.blob.driver.UploadPartResponse(1, "etag-1", 1024L));

    CompleteMultipartUploadResponse mockGcpResponse =
        CompleteMultipartUploadResponse.builder().etag("complete-etag").build();
    when(mpuClient.completeMultipartUpload(any(CompleteMultipartUploadRequest.class)))
        .thenReturn(mockGcpResponse);

    Blob blob = mock(Blob.class);
    Blob.Builder blobBuilder = mock(Blob.Builder.class);
    Blob updatedBlobInfo = mock(Blob.class);
    when(mockTransformer.toBlobId(TEST_BUCKET, TEST_KEY, null)).thenReturn(mockBlobId);
    when(mockStorage.get(mockBlobId)).thenReturn(blob);
    when(blob.toBuilder()).thenReturn(blobBuilder);
    when(blobBuilder.setEventBasedHold(true)).thenReturn(blobBuilder);
    when(blobBuilder.setTemporaryHold(false)).thenReturn(blobBuilder);
    when(blobBuilder.build()).thenReturn(updatedBlobInfo);

    // When
    gcpBlobStore.doCompleteMultipartUpload(mpu, parts);

    // Then
    verify(blobBuilder).setEventBasedHold(true);
    verify(blobBuilder).setTemporaryHold(false);
    verify(mockStorage).update(updatedBlobInfo, Storage.BlobTargetOption.generationMatch());
  }

  @Test
  void testDoCompleteMultipartUpload_AppliesTemporaryLegalHoldByDefault() {
    // Given
    ObjectLockConfiguration objectLock =
        ObjectLockConfiguration.builder().legalHold(true).useEventBasedHold(null).build();
    MultipartUpload mpu =
        MultipartUpload.builder()
            .bucket(TEST_BUCKET)
            .key(TEST_KEY)
            .id("test-upload-id")
            .objectLock(objectLock)
            .build();
    List<com.salesforce.multicloudj.blob.driver.UploadPartResponse> parts =
        List.of(new com.salesforce.multicloudj.blob.driver.UploadPartResponse(1, "etag-1", 1024L));

    CompleteMultipartUploadResponse mockGcpResponse =
        CompleteMultipartUploadResponse.builder().etag("complete-etag").build();
    when(mpuClient.completeMultipartUpload(any(CompleteMultipartUploadRequest.class)))
        .thenReturn(mockGcpResponse);

    Blob blob = mock(Blob.class);
    Blob.Builder blobBuilder = mock(Blob.Builder.class);
    Blob updatedBlobInfo = mock(Blob.class);
    when(mockTransformer.toBlobId(TEST_BUCKET, TEST_KEY, null)).thenReturn(mockBlobId);
    when(mockStorage.get(mockBlobId)).thenReturn(blob);
    when(blob.toBuilder()).thenReturn(blobBuilder);
    when(blobBuilder.setTemporaryHold(true)).thenReturn(blobBuilder);
    when(blobBuilder.setEventBasedHold(false)).thenReturn(blobBuilder);
    when(blobBuilder.build()).thenReturn(updatedBlobInfo);

    // When
    gcpBlobStore.doCompleteMultipartUpload(mpu, parts);

    // Then
    verify(blobBuilder).setTemporaryHold(true);
    verify(blobBuilder).setEventBasedHold(false);
    verify(mockStorage).update(updatedBlobInfo, Storage.BlobTargetOption.generationMatch());
  }

  @Test
  void testDoCompleteMultipartUpload_LegalHoldFailurePropagates() {
    ObjectLockConfiguration objectLock =
        ObjectLockConfiguration.builder().legalHold(true).useEventBasedHold(true).build();
    MultipartUpload mpu =
        MultipartUpload.builder()
            .bucket(TEST_BUCKET)
            .key(TEST_KEY)
            .id("test-upload-id")
            .objectLock(objectLock)
            .build();
    List<com.salesforce.multicloudj.blob.driver.UploadPartResponse> parts =
        List.of(new com.salesforce.multicloudj.blob.driver.UploadPartResponse(1, "etag-1", 1024L));

    CompleteMultipartUploadResponse mockGcpResponse =
        CompleteMultipartUploadResponse.builder().etag("complete-etag").build();
    when(mpuClient.completeMultipartUpload(any(CompleteMultipartUploadRequest.class)))
        .thenReturn(mockGcpResponse);

    Blob blob = mock(Blob.class);
    Blob.Builder blobBuilder = mock(Blob.Builder.class);
    when(mockTransformer.toBlobId(TEST_BUCKET, TEST_KEY, null)).thenReturn(mockBlobId);
    when(mockStorage.get(mockBlobId)).thenReturn(blob);
    when(blob.toBuilder()).thenReturn(blobBuilder);
    when(blobBuilder.setEventBasedHold(true)).thenReturn(blobBuilder);
    when(blobBuilder.setTemporaryHold(false)).thenReturn(blobBuilder);
    Blob heldBlob = mock(Blob.class);
    when(blobBuilder.build()).thenReturn(heldBlob);
    RuntimeException holdFailure = new RuntimeException("legal hold update failed");
    when(mockStorage.update(heldBlob, Storage.BlobTargetOption.generationMatch()))
        .thenThrow(holdFailure);

    RuntimeException thrown =
        assertThrows(
            RuntimeException.class, () -> gcpBlobStore.doCompleteMultipartUpload(mpu, parts));

    assertSame(holdFailure, thrown);
    assertEquals(0, thrown.getSuppressed().length);
  }

  @Test
  void testDoCompleteMultipartUpload_TagAndLegalHoldFailureThrowsLegalHoldWithTagSuppressed() {
    ObjectLockConfiguration objectLock =
        ObjectLockConfiguration.builder().legalHold(true).useEventBasedHold(true).build();
    MultipartUpload mpu =
        MultipartUpload.builder()
            .bucket(TEST_BUCKET)
            .key(TEST_KEY)
            .id("test-upload-id")
            .tags(Map.of("Env", "Prod"))
            .objectLock(objectLock)
            .build();
    List<com.salesforce.multicloudj.blob.driver.UploadPartResponse> parts =
        List.of(new com.salesforce.multicloudj.blob.driver.UploadPartResponse(1, "etag-1", 1024L));
    when(mpuClient.completeMultipartUpload(any(CompleteMultipartUploadRequest.class)))
        .thenReturn(CompleteMultipartUploadResponse.builder().etag("complete-etag").build());

    Blob blob = mock(Blob.class);
    Blob.Builder tagBuilder = mock(Blob.Builder.class);
    Blob.Builder holdBuilder = mock(Blob.Builder.class);
    Blob taggedBlob = mock(Blob.class);
    Blob heldBlob = mock(Blob.class);
    RuntimeException tagFailure = new RuntimeException("tag update failed");
    RuntimeException holdFailure = new RuntimeException("legal hold update failed");
    when(mockTransformer.toBlobId(TEST_BUCKET, TEST_KEY, null)).thenReturn(mockBlobId);
    when(mockStorage.get(mockBlobId)).thenReturn(blob);
    when(blob.toBuilder()).thenReturn(tagBuilder, holdBuilder);
    when(tagBuilder.setMetadata(anyMap())).thenReturn(tagBuilder);
    when(tagBuilder.build()).thenReturn(taggedBlob);
    when(holdBuilder.setEventBasedHold(true)).thenReturn(holdBuilder);
    when(holdBuilder.setTemporaryHold(false)).thenReturn(holdBuilder);
    when(holdBuilder.build()).thenReturn(heldBlob);
    when(mockStorage.update(taggedBlob, Storage.BlobTargetOption.generationMatch()))
        .thenThrow(tagFailure);
    when(mockStorage.update(heldBlob, Storage.BlobTargetOption.generationMatch()))
        .thenThrow(holdFailure);

    RuntimeException thrown =
        assertThrows(
            RuntimeException.class, () -> gcpBlobStore.doCompleteMultipartUpload(mpu, parts));

    assertSame(holdFailure, thrown);
    assertArrayEquals(new Throwable[] {tagFailure}, thrown.getSuppressed());
  }

  @Test
  void testDoCompleteMultipartUpload_TagFailureStillAppliesLegalHold() {
    ObjectLockConfiguration objectLock =
        ObjectLockConfiguration.builder().legalHold(true).useEventBasedHold(true).build();
    MultipartUpload mpu =
        MultipartUpload.builder()
            .bucket(TEST_BUCKET)
            .key(TEST_KEY)
            .id("test-upload-id")
            .tags(Map.of("Env", "Prod"))
            .objectLock(objectLock)
            .build();
    List<com.salesforce.multicloudj.blob.driver.UploadPartResponse> parts =
        List.of(new com.salesforce.multicloudj.blob.driver.UploadPartResponse(1, "etag-1", 1024L));
    when(mpuClient.completeMultipartUpload(any(CompleteMultipartUploadRequest.class)))
        .thenReturn(CompleteMultipartUploadResponse.builder().etag("complete-etag").build());

    Blob blob = mock(Blob.class);
    Blob.Builder tagBuilder = mock(Blob.Builder.class);
    Blob.Builder holdBuilder = mock(Blob.Builder.class);
    Blob taggedBlob = mock(Blob.class);
    Blob heldBlob = mock(Blob.class);
    RuntimeException tagFailure = new RuntimeException("tag update failed");
    when(mockTransformer.toBlobId(TEST_BUCKET, TEST_KEY, null)).thenReturn(mockBlobId);
    when(mockStorage.get(mockBlobId)).thenReturn(blob);
    when(blob.toBuilder()).thenReturn(tagBuilder, holdBuilder);
    when(tagBuilder.setMetadata(anyMap())).thenReturn(tagBuilder);
    when(tagBuilder.build()).thenReturn(taggedBlob);
    when(holdBuilder.setEventBasedHold(true)).thenReturn(holdBuilder);
    when(holdBuilder.setTemporaryHold(false)).thenReturn(holdBuilder);
    when(holdBuilder.build()).thenReturn(heldBlob);
    when(mockStorage.update(taggedBlob, Storage.BlobTargetOption.generationMatch()))
        .thenThrow(tagFailure);

    RuntimeException thrown =
        assertThrows(
            RuntimeException.class, () -> gcpBlobStore.doCompleteMultipartUpload(mpu, parts));

    assertSame(tagFailure, thrown);
    verify(holdBuilder).setEventBasedHold(true);
    verify(mockStorage).update(heldBlob, Storage.BlobTargetOption.generationMatch());
    verify(mockStorage, times(1)).get(mockBlobId);
  }

  @Test
  void testGetObjectLock_WithRetentionGovernance() {
    // Given
    String key = "test-key";
    java.time.OffsetDateTime retainUntilTime = java.time.OffsetDateTime.now().plusDays(10);

    com.google.cloud.storage.BlobInfo.Retention retention =
        com.google.cloud.storage.BlobInfo.Retention.newBuilder()
            .setMode(com.google.cloud.storage.BlobInfo.Retention.Mode.UNLOCKED)
            .setRetainUntilTime(retainUntilTime)
            .build();

    Blob mockBlob = mock(Blob.class);
    when(mockBlob.getRetention()).thenReturn(retention);
    when(mockBlob.getTemporaryHold()).thenReturn(false);
    when(mockBlob.getEventBasedHold()).thenReturn(false);

    when(mockTransformer.toBlobId(eq(TEST_BUCKET), eq(key), any())).thenReturn(mockBlobId);
    when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);

    // When
    ObjectLockInfo result = gcpBlobStore.getObjectLock(key, null);

    // Then
    assertNotNull(result);
    assertEquals(RetentionMode.GOVERNANCE, result.getMode());
    assertEquals(retainUntilTime.toInstant(), result.getRetainUntilDate());
    assertFalse(result.isLegalHold());
  }

  @Test
  void testGetObjectLock_WithRetentionCompliance() {
    // Given
    String key = "test-key";
    java.time.OffsetDateTime retainUntilTime = java.time.OffsetDateTime.now().plusDays(10);

    com.google.cloud.storage.BlobInfo.Retention retention =
        com.google.cloud.storage.BlobInfo.Retention.newBuilder()
            .setMode(com.google.cloud.storage.BlobInfo.Retention.Mode.LOCKED)
            .setRetainUntilTime(retainUntilTime)
            .build();

    Blob mockBlob = mock(Blob.class);
    when(mockBlob.getRetention()).thenReturn(retention);
    when(mockBlob.getTemporaryHold()).thenReturn(false);
    when(mockBlob.getEventBasedHold()).thenReturn(false);

    when(mockTransformer.toBlobId(eq(TEST_BUCKET), eq(key), any())).thenReturn(mockBlobId);
    when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);

    // When
    ObjectLockInfo result = gcpBlobStore.getObjectLock(key, null);

    // Then
    assertNotNull(result);
    assertEquals(RetentionMode.COMPLIANCE, result.getMode());
    assertEquals(retainUntilTime.toInstant(), result.getRetainUntilDate());
    assertFalse(result.isLegalHold());
  }

  @Test
  void testGetObjectLock_WithRetentionAndHold() {
    // Given
    String key = "test-key";
    java.time.OffsetDateTime retainUntilTime = java.time.OffsetDateTime.now().plusDays(10);

    com.google.cloud.storage.BlobInfo.Retention retention =
        com.google.cloud.storage.BlobInfo.Retention.newBuilder()
            .setMode(com.google.cloud.storage.BlobInfo.Retention.Mode.UNLOCKED)
            .setRetainUntilTime(retainUntilTime)
            .build();

    Blob mockBlob = mock(Blob.class);
    when(mockBlob.getRetention()).thenReturn(retention);
    when(mockBlob.getTemporaryHold()).thenReturn(true);
    when(mockBlob.getEventBasedHold()).thenReturn(false);

    when(mockTransformer.toBlobId(eq(TEST_BUCKET), eq(key), any())).thenReturn(mockBlobId);
    when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);

    // When
    ObjectLockInfo result = gcpBlobStore.getObjectLock(key, null);

    // Then
    assertNotNull(result);
    assertEquals(RetentionMode.GOVERNANCE, result.getMode());
    assertEquals(retainUntilTime.toInstant(), result.getRetainUntilDate());
    assertTrue(result.isLegalHold());
    assertFalse(result.getUseEventBasedHold());
  }

  @Test
  void testGetObjectLock_NoRetentionOrHold() {
    // Given
    String key = "test-key";

    Blob mockBlob = mock(Blob.class);
    when(mockBlob.getRetention()).thenReturn(null);
    when(mockBlob.getTemporaryHold()).thenReturn(false);
    when(mockBlob.getEventBasedHold()).thenReturn(false);

    when(mockTransformer.toBlobId(eq(TEST_BUCKET), eq(key), any())).thenReturn(mockBlobId);
    when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);

    // When
    ObjectLockInfo result = gcpBlobStore.getObjectLock(key, null);

    // Then
    assertNull(result);
  }

  @Test
  void testGetObjectLock_ObjectNotFound() {
    // Given
    String key = "non-existent-key";

    when(mockTransformer.toBlobId(eq(TEST_BUCKET), eq(key), any())).thenReturn(mockBlobId);
    when(mockStorage.get(mockBlobId)).thenReturn(null);

    // When/Then
    assertThrows(
        ResourceNotFoundException.class,
        () -> {
          gcpBlobStore.getObjectLock(key, null);
        });
  }

  @Test
  void testUpdateObjectRetention_GovernanceMode_Success() {
    // Given - shortening retention (newRetainUntil is before currentRetainUntil)
    // This requires the overrideUnlockedRetention option
    String key = "test-key";
    java.time.OffsetDateTime currentRetainUntil =
        java.time.OffsetDateTime.now().plusSeconds(7200); // 2 hours
    java.time.Instant newRetainUntil =
        java.time.Instant.now().plusSeconds(3600); // 1 hour (shortening)

    com.google.cloud.storage.BlobInfo.Retention currentRetention =
        com.google.cloud.storage.BlobInfo.Retention.newBuilder()
            .setMode(com.google.cloud.storage.BlobInfo.Retention.Mode.UNLOCKED)
            .setRetainUntilTime(currentRetainUntil)
            .build();

    Blob mockBlob = mock(Blob.class);
    when(mockBlob.getRetention()).thenReturn(currentRetention);
    // Mock the transformer to return a BlobId, and then mock storage.get() with that BlobId
    when(mockTransformer.toBlobId(eq(TEST_BUCKET), eq(key), any())).thenReturn(mockBlobId);
    when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);

    // Mock the builder chain - use lenient to avoid strict stubbing issues
    com.google.cloud.storage.Blob.Builder blobBuilder =
        mock(com.google.cloud.storage.Blob.Builder.class);
    lenient().when(mockBlob.toBuilder()).thenReturn(blobBuilder);
    lenient()
        .when(blobBuilder.setRetention(any(com.google.cloud.storage.BlobInfo.Retention.class)))
        .thenReturn(blobBuilder);
    // The code expects build() to return BlobInfo, but Blob.Builder.build() returns Blob
    // We'll use lenient mocking and verify the final storage.update() call instead
    Blob mockBuiltBlob = mock(Blob.class);
    lenient().when(blobBuilder.build()).thenReturn(mockBuiltBlob);

    Blob mockUpdatedBlob = mock(Blob.class);
    // Mock storage.update() to accept either BlobInfo or Blob (the code passes BlobInfo)
    lenient()
        .when(
            mockStorage.update(
                any(com.google.cloud.storage.BlobInfo.class), any(Storage.BlobTargetOption.class)))
        .thenReturn(mockUpdatedBlob);
    lenient()
        .when(mockStorage.update(any(com.google.cloud.storage.BlobInfo.class)))
        .thenReturn(mockUpdatedBlob);

    // When
    gcpBlobStore.updateObjectRetention(key, null, newRetainUntil);

    // Then - verify storage.update() was called with the override option for shortening retention
    ArgumentCaptor<com.google.cloud.storage.BlobInfo> blobInfoCaptor =
        ArgumentCaptor.forClass(com.google.cloud.storage.BlobInfo.class);
    ArgumentCaptor<Storage.BlobTargetOption> optionCaptor =
        ArgumentCaptor.forClass(Storage.BlobTargetOption.class);
    verify(mockStorage).update(blobInfoCaptor.capture(), optionCaptor.capture());

    // Verify the override option was used for shortening retention
    assertEquals(Storage.BlobTargetOption.overrideUnlockedRetention(true), optionCaptor.getValue());

    // Verify the BlobInfo has the correct retention time
    com.google.cloud.storage.BlobInfo capturedBlobInfo = blobInfoCaptor.getValue();
    assertNotNull(capturedBlobInfo, "BlobInfo should not be null");
    if (capturedBlobInfo.getRetention() != null) {
      assertEquals(
          newRetainUntil, capturedBlobInfo.getRetention().getRetainUntilTime().toInstant());
    }
  }

  @Test
  void testUpdateObjectRetention_GovernanceMode_IncreaseRetention() {
    // Given
    String key = "test-key";
    java.time.Instant newRetainUntil =
        java.time.Instant.now().plusSeconds(10800); // 3 hours (increasing)
    java.time.OffsetDateTime currentRetainUntil =
        java.time.OffsetDateTime.now().plusSeconds(3600); // 1 hour

    com.google.cloud.storage.BlobInfo.Retention currentRetention =
        com.google.cloud.storage.BlobInfo.Retention.newBuilder()
            .setMode(com.google.cloud.storage.BlobInfo.Retention.Mode.UNLOCKED)
            .setRetainUntilTime(currentRetainUntil)
            .build();

    Blob mockBlob = mock(Blob.class);
    when(mockBlob.getRetention()).thenReturn(currentRetention);
    // blob.toBuilder() returns Blob.Builder (matching the GCP SDK signature)
    // We'll mock the builder chain but focus on verifying the final storage.update() call
    com.google.cloud.storage.Blob.Builder blobBuilder =
        mock(com.google.cloud.storage.Blob.Builder.class);
    lenient().when(mockBlob.toBuilder()).thenReturn(blobBuilder);
    lenient()
        .when(blobBuilder.setRetention(any(com.google.cloud.storage.BlobInfo.Retention.class)))
        .thenReturn(blobBuilder);
    // Note: In the actual code, build() returns BlobInfo, but for mocking we'll use a Blob mock
    // The storage.update() method will accept the BlobInfo that gets created internally
    Blob mockBuiltBlob = mock(Blob.class);
    lenient().when(blobBuilder.build()).thenReturn(mockBuiltBlob);

    Blob mockUpdatedBlob = mock(Blob.class);
    // Mock the transformer to return a BlobId, and then mock storage.get() with that BlobId
    when(mockTransformer.toBlobId(eq(TEST_BUCKET), eq(key), any())).thenReturn(mockBlobId);
    when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);
    when(mockStorage.update(any(com.google.cloud.storage.BlobInfo.class)))
        .thenReturn(mockUpdatedBlob);

    // When
    gcpBlobStore.updateObjectRetention(key, null, newRetainUntil);

    // Then
    ArgumentCaptor<com.google.cloud.storage.BlobInfo> blobInfoCaptor =
        ArgumentCaptor.forClass(com.google.cloud.storage.BlobInfo.class);
    verify(mockStorage).update(blobInfoCaptor.capture());

    com.google.cloud.storage.BlobInfo capturedBlobInfo = blobInfoCaptor.getValue();
    assertNotNull(capturedBlobInfo, "BlobInfo should not be null");
    if (capturedBlobInfo.getRetention() != null) {
      assertEquals(
          newRetainUntil, capturedBlobInfo.getRetention().getRetainUntilTime().toInstant());
    }
  }

  @Test
  void testUpdateObjectRetention_ComplianceMode_IncreaseRetention() {
    // Given
    String key = "test-key";
    java.time.Instant newRetainUntil =
        java.time.Instant.now().plusSeconds(10800); // 3 hours (increasing)
    java.time.OffsetDateTime currentRetainUntil =
        java.time.OffsetDateTime.now().plusSeconds(3600); // 1 hour

    com.google.cloud.storage.BlobInfo.Retention currentRetention =
        com.google.cloud.storage.BlobInfo.Retention.newBuilder()
            .setMode(com.google.cloud.storage.BlobInfo.Retention.Mode.LOCKED)
            .setRetainUntilTime(currentRetainUntil)
            .build();

    Blob mockBlob = mock(Blob.class);
    when(mockBlob.getRetention()).thenReturn(currentRetention);
    // blob.toBuilder() returns Blob.Builder (matching the GCP SDK signature)
    // We'll mock the builder chain but focus on verifying the final storage.update() call
    com.google.cloud.storage.Blob.Builder blobBuilder =
        mock(com.google.cloud.storage.Blob.Builder.class);
    lenient().when(mockBlob.toBuilder()).thenReturn(blobBuilder);
    lenient()
        .when(blobBuilder.setRetention(any(com.google.cloud.storage.BlobInfo.Retention.class)))
        .thenReturn(blobBuilder);
    // Note: In the actual code, build() returns BlobInfo, but for mocking we'll use a Blob mock
    // The storage.update() method will accept the BlobInfo that gets created internally
    Blob mockBuiltBlob = mock(Blob.class);
    lenient().when(blobBuilder.build()).thenReturn(mockBuiltBlob);

    Blob mockUpdatedBlob = mock(Blob.class);
    // Mock the transformer to return a BlobId, and then mock storage.get() with that BlobId
    when(mockTransformer.toBlobId(eq(TEST_BUCKET), eq(key), any())).thenReturn(mockBlobId);
    when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);
    when(mockStorage.update(any(com.google.cloud.storage.BlobInfo.class)))
        .thenReturn(mockUpdatedBlob);

    // When
    gcpBlobStore.updateObjectRetention(key, null, newRetainUntil);

    // Then
    ArgumentCaptor<com.google.cloud.storage.BlobInfo> blobInfoCaptor =
        ArgumentCaptor.forClass(com.google.cloud.storage.BlobInfo.class);
    verify(mockStorage).update(blobInfoCaptor.capture());

    com.google.cloud.storage.BlobInfo capturedBlobInfo = blobInfoCaptor.getValue();
    assertNotNull(capturedBlobInfo, "BlobInfo should not be null");
    if (capturedBlobInfo.getRetention() != null) {
      assertEquals(
          newRetainUntil, capturedBlobInfo.getRetention().getRetainUntilTime().toInstant());
    }
  }

  @Test
  void testUpdateObjectRetention_ComplianceMode_CannotReduce() {
    // Given
    String key = "test-key";
    java.time.Instant newRetainUntil =
        java.time.Instant.now().plusSeconds(1800); // 30 minutes (reducing)
    java.time.OffsetDateTime currentRetainUntil =
        java.time.OffsetDateTime.now().plusSeconds(3600); // 1 hour

    com.google.cloud.storage.BlobInfo.Retention currentRetention =
        com.google.cloud.storage.BlobInfo.Retention.newBuilder()
            .setMode(com.google.cloud.storage.BlobInfo.Retention.Mode.LOCKED)
            .setRetainUntilTime(currentRetainUntil)
            .build();

    Blob mockBlob = mock(Blob.class);
    when(mockBlob.getRetention()).thenReturn(currentRetention);

    when(mockTransformer.toBlobId(eq(TEST_BUCKET), eq(key), any())).thenReturn(mockBlobId);
    when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);

    // When/Then
    assertThrows(
        FailedPreconditionException.class,
        () -> {
          gcpBlobStore.updateObjectRetention(key, null, newRetainUntil);
        });
  }

  @Test
  void testUpdateObjectRetention_NoRetentionConfigured() {
    // Given
    String key = "test-key";
    java.time.Instant newRetainUntil = java.time.Instant.now().plusSeconds(7200);

    Blob mockBlob = mock(Blob.class);
    when(mockBlob.getRetention()).thenReturn(null);

    when(mockTransformer.toBlobId(eq(TEST_BUCKET), eq(key), any())).thenReturn(mockBlobId);
    when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);

    // When/Then
    assertThrows(
        FailedPreconditionException.class,
        () -> {
          gcpBlobStore.updateObjectRetention(key, null, newRetainUntil);
        });
  }

  @Test
  void testUpdateObjectRetention_ObjectNotFound() {
    // Given
    String key = "non-existent-key";
    java.time.Instant newRetainUntil = java.time.Instant.now().plusSeconds(7200);

    when(mockTransformer.toBlobId(eq(TEST_BUCKET), eq(key), any())).thenReturn(mockBlobId);
    when(mockStorage.get(mockBlobId)).thenReturn(null);

    // When/Then
    assertThrows(
        ResourceNotFoundException.class,
        () -> {
          gcpBlobStore.updateObjectRetention(key, null, newRetainUntil);
        });
  }

  @Test
  void testBuild_EndpointWithoutTrailingSlash() {
    // Given - endpoint without trailing slash
    URI endpointWithoutSlash = URI.create("https://storage.googleapis.com");

    GcpBlobStore.Builder builder =
        (GcpBlobStore.Builder)
            new GcpBlobStore.Builder().withBucket(TEST_BUCKET).withEndpoint(endpointWithoutSlash);

    // When - build the GcpBlobStore (this will call buildStorage and buildMultipartUploadClient)
    GcpBlobStore store = builder.build();

    // Then - verify the store was created successfully
    assertNotNull(store);
    assertEquals(TEST_BUCKET, store.getBucket());
  }

  @Test
  void testBuild_EndpointWithTrailingSlash() {
    // Given - endpoint with trailing slash
    URI endpointWithSlash = URI.create("https://storage.googleapis.com/");

    GcpBlobStore.Builder builder =
        (GcpBlobStore.Builder)
            new GcpBlobStore.Builder().withBucket(TEST_BUCKET).withEndpoint(endpointWithSlash);

    // When - build the GcpBlobStore (this will call buildStorage and buildMultipartUploadClient)
    GcpBlobStore store = builder.build();

    // Then - verify the store was created successfully
    assertNotNull(store);
    assertEquals(TEST_BUCKET, store.getBucket());
  }

  @Test
  void testBuild_WithQuotaProjectId() {
    GcpBlobStore.Builder builder =
        (GcpBlobStore.Builder)
            new GcpBlobStore.Builder()
                .withBucket(TEST_BUCKET)
                .withQuotaProjectId("my-quota-project");

    assertEquals("my-quota-project", builder.getQuotaProjectId());

    GcpBlobStore store = builder.build();
    assertNotNull(store);
    assertEquals(TEST_BUCKET, store.getBucket());
  }

  @Test
  void testBuild_WithoutQuotaProjectId() {
    GcpBlobStore.Builder builder =
        (GcpBlobStore.Builder) new GcpBlobStore.Builder().withBucket(TEST_BUCKET);

    assertNull(builder.getQuotaProjectId());

    GcpBlobStore store = builder.build();
    assertNotNull(store);
  }

  @Test
  void testDoDownload_checkArchived_archivedObject() {
    try (MockedStatic<ByteStreams> mockedStatic = Mockito.mockStatic(ByteStreams.class)) {
      DownloadRequest downloadRequest = DownloadRequest.builder()
          .withKey(TEST_KEY)
          .withCheckArchived(true)
          .build();

      BlobId blobId = BlobId.of(TEST_BUCKET, TEST_KEY);
      when(mockTransformer.toBlobId(downloadRequest)).thenReturn(blobId);
      when(mockStorage.get(blobId)).thenReturn(null);

      Blob archivedBlob = mock(Blob.class);
      when(archivedBlob.getName()).thenReturn(TEST_KEY);
      when(archivedBlob.getGeneration()).thenReturn(98765L);

      @SuppressWarnings("unchecked")
      Page<Blob> versionsPage = mock(Page.class);
      when(versionsPage.iterateAll()).thenReturn(List.of(archivedBlob));
      when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class)))
          .thenReturn(versionsPage);

      ByteArrayOutputStream outputStream = new ByteArrayOutputStream();

      ResourceNotFoundException thrown = assertThrows(
          ResourceNotFoundException.class,
          () -> gcpBlobStore.doDownload(downloadRequest, outputStream));

      ArchiveInfo archiveInfo = thrown.getArchiveInfo();
      assertNotNull(archiveInfo);
      assertTrue(archiveInfo.isArchived());
      assertEquals("98765", archiveInfo.getVersionId());
    }
  }

  @Test
  void testDoDownload_checkArchived_neverExisted() {
    try (MockedStatic<ByteStreams> mockedStatic = Mockito.mockStatic(ByteStreams.class)) {
      DownloadRequest downloadRequest = DownloadRequest.builder()
          .withKey(TEST_KEY)
          .withCheckArchived(true)
          .build();

      BlobId blobId = BlobId.of(TEST_BUCKET, TEST_KEY);
      when(mockTransformer.toBlobId(downloadRequest)).thenReturn(blobId);
      when(mockStorage.get(blobId)).thenReturn(null);

      @SuppressWarnings("unchecked")
      Page<Blob> versionsPage = mock(Page.class);
      when(versionsPage.iterateAll()).thenReturn(Collections.emptyList());
      when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class)))
          .thenReturn(versionsPage);

      ByteArrayOutputStream outputStream = new ByteArrayOutputStream();

      ResourceNotFoundException thrown = assertThrows(
          ResourceNotFoundException.class,
          () -> gcpBlobStore.doDownload(downloadRequest, outputStream));

      assertNull(thrown.getArchiveInfo());
      assertTrue(thrown.getMessage().startsWith("Blob not found"));
    }
  }

  @Test
  void testDoDownload_checkArchivedFalse_noListCall() {
    try (MockedStatic<ByteStreams> mockedStatic = Mockito.mockStatic(ByteStreams.class)) {
      DownloadRequest downloadRequest = DownloadRequest.builder()
          .withKey(TEST_KEY)
          .withCheckArchived(false)
          .build();

      BlobId blobId = BlobId.of(TEST_BUCKET, TEST_KEY);
      when(mockTransformer.toBlobId(downloadRequest)).thenReturn(blobId);
      when(mockStorage.get(blobId)).thenReturn(null);

      ByteArrayOutputStream outputStream = new ByteArrayOutputStream();

      ResourceNotFoundException thrown = assertThrows(
          ResourceNotFoundException.class,
          () -> gcpBlobStore.doDownload(downloadRequest, outputStream));

      assertNull(thrown.getArchiveInfo());
      verify(mockStorage, never()).list(anyString(), any(Storage.BlobListOption[].class));
    }
  }

  // ---- New overload: updateObjectRetention(String, String, ObjectRetentionConfig) ----

  /** Minimal helper to mock the Blob → Builder → BlobInfo chain consistently for retention. */
  private Blob mockBlobWithRetention(
      com.google.cloud.storage.BlobInfo.Retention.Mode mode,
      java.time.OffsetDateTime currentRetainUntil) {
    com.google.cloud.storage.BlobInfo.Retention currentRetention =
        com.google.cloud.storage.BlobInfo.Retention.newBuilder()
            .setMode(mode)
            .setRetainUntilTime(currentRetainUntil)
            .build();
    Blob mockBlob = mock(Blob.class);
    when(mockBlob.getRetention()).thenReturn(currentRetention);
    com.google.cloud.storage.Blob.Builder blobBuilder =
        mock(com.google.cloud.storage.Blob.Builder.class);
    lenient().when(mockBlob.toBuilder()).thenReturn(blobBuilder);
    lenient()
        .when(blobBuilder.setRetention(any(com.google.cloud.storage.BlobInfo.Retention.class)))
        .thenReturn(blobBuilder);
    Blob mockBuiltBlob = mock(Blob.class);
    lenient().when(blobBuilder.build()).thenReturn(mockBuiltBlob);
    Blob mockUpdatedBlob = mock(Blob.class);
    lenient()
        .when(
            mockStorage.update(
                any(com.google.cloud.storage.BlobInfo.class), any(Storage.BlobTargetOption.class)))
        .thenReturn(mockUpdatedBlob);
    lenient()
        .when(mockStorage.update(any(com.google.cloud.storage.BlobInfo.class)))
        .thenReturn(mockUpdatedBlob);
    return mockBlob;
  }

  @Test
  void testUpdateObjectRetentionConfig_governanceExtend_callsUpdateWithoutOverride() {
    String key = "test-key";
    java.time.OffsetDateTime currentRetainUntil =
        java.time.OffsetDateTime.now().plusSeconds(3600);
    java.time.Instant newRetainUntil = currentRetainUntil.toInstant().plusSeconds(3600);
    Blob mockBlob =
        mockBlobWithRetention(
            com.google.cloud.storage.BlobInfo.Retention.Mode.UNLOCKED, currentRetainUntil);
    when(mockTransformer.toBlobId(eq(TEST_BUCKET), eq(key), any())).thenReturn(mockBlobId);
    when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);

    ObjectRetentionConfig cfg =
        ObjectRetentionConfig.builder()
            .mode(RetentionMode.GOVERNANCE)
            .retainUntilDate(newRetainUntil)
            .build();

    gcpBlobStore.updateObjectRetention(key, null, cfg);

    verify(mockStorage).update(any(com.google.cloud.storage.BlobInfo.class));
  }

  @Test
  void testUpdateObjectRetentionConfig_governanceShortenWithBypass_callsUpdateWithOverride() {
    String key = "test-key";
    java.time.OffsetDateTime currentRetainUntil =
        java.time.OffsetDateTime.now().plusSeconds(7200);
    java.time.Instant newRetainUntil = currentRetainUntil.toInstant().minusSeconds(3600);
    Blob mockBlob =
        mockBlobWithRetention(
            com.google.cloud.storage.BlobInfo.Retention.Mode.UNLOCKED, currentRetainUntil);
    when(mockTransformer.toBlobId(eq(TEST_BUCKET), eq(key), any())).thenReturn(mockBlobId);
    when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);

    ObjectRetentionConfig cfg =
        ObjectRetentionConfig.builder()
            .mode(RetentionMode.GOVERNANCE)
            .retainUntilDate(newRetainUntil)
            .bypassGovernanceRetention(Boolean.TRUE)
            .build();

    gcpBlobStore.updateObjectRetention(key, null, cfg);

    ArgumentCaptor<Storage.BlobTargetOption> captor =
        ArgumentCaptor.forClass(Storage.BlobTargetOption.class);
    verify(mockStorage)
        .update(any(com.google.cloud.storage.BlobInfo.class), captor.capture());
    assertEquals(Storage.BlobTargetOption.overrideUnlockedRetention(true), captor.getValue());
  }

  @Test
  void testUpdateObjectRetentionConfig_governanceShortenNoBypass_throws() {
    String key = "test-key";
    java.time.OffsetDateTime currentRetainUntil =
        java.time.OffsetDateTime.now().plusSeconds(7200);
    java.time.Instant newRetainUntil = currentRetainUntil.toInstant().minusSeconds(3600);
    Blob mockBlob =
        mockBlobWithRetention(
            com.google.cloud.storage.BlobInfo.Retention.Mode.UNLOCKED, currentRetainUntil);
    when(mockTransformer.toBlobId(eq(TEST_BUCKET), eq(key), any())).thenReturn(mockBlobId);
    when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);

    ObjectRetentionConfig cfg =
        ObjectRetentionConfig.builder()
            .mode(RetentionMode.GOVERNANCE)
            .retainUntilDate(newRetainUntil)
            .build();

    org.junit.jupiter.api.Assertions.assertThrows(
        FailedPreconditionException.class,
        () -> gcpBlobStore.updateObjectRetention(key, null, cfg));
  }

  @Test
  void testUpdateObjectRetentionConfig_complianceShortenEvenWithBypass_throws() {
    String key = "test-key";
    java.time.OffsetDateTime currentRetainUntil =
        java.time.OffsetDateTime.now().plusSeconds(7200);
    java.time.Instant newRetainUntil = currentRetainUntil.toInstant().minusSeconds(3600);
    Blob mockBlob =
        mockBlobWithRetention(
            com.google.cloud.storage.BlobInfo.Retention.Mode.LOCKED, currentRetainUntil);
    when(mockTransformer.toBlobId(eq(TEST_BUCKET), eq(key), any())).thenReturn(mockBlobId);
    when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);

    ObjectRetentionConfig cfg =
        ObjectRetentionConfig.builder()
            .mode(RetentionMode.COMPLIANCE)
            .retainUntilDate(newRetainUntil)
            .bypassGovernanceRetention(Boolean.TRUE)
            .build();

    org.junit.jupiter.api.Assertions.assertThrows(
        FailedPreconditionException.class,
        () -> gcpBlobStore.updateObjectRetention(key, null, cfg));
  }

  @Test
  void testUpdateObjectRetentionConfig_modeDowngrade_throws() {
    String key = "test-key";
    java.time.OffsetDateTime currentRetainUntil =
        java.time.OffsetDateTime.now().plusSeconds(3600);
    java.time.Instant newRetainUntil = currentRetainUntil.toInstant().plusSeconds(3600);
    Blob mockBlob =
        mockBlobWithRetention(
            com.google.cloud.storage.BlobInfo.Retention.Mode.LOCKED, currentRetainUntil);
    when(mockTransformer.toBlobId(eq(TEST_BUCKET), eq(key), any())).thenReturn(mockBlobId);
    when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);

    ObjectRetentionConfig cfg =
        ObjectRetentionConfig.builder()
            .mode(RetentionMode.GOVERNANCE)
            .retainUntilDate(newRetainUntil)
            .build();

    org.junit.jupiter.api.Assertions.assertThrows(
        FailedPreconditionException.class,
        () -> gcpBlobStore.updateObjectRetention(key, null, cfg));
  }

  @Test
  void testUpdateObjectRetentionConfig_noCurrentRetention_throws() {
    String key = "test-key";
    Blob mockBlob = mock(Blob.class);
    when(mockBlob.getRetention()).thenReturn(null);
    when(mockTransformer.toBlobId(eq(TEST_BUCKET), eq(key), any())).thenReturn(mockBlobId);
    when(mockStorage.get(mockBlobId)).thenReturn(mockBlob);

    ObjectRetentionConfig cfg =
        ObjectRetentionConfig.builder()
            .mode(RetentionMode.GOVERNANCE)
            .retainUntilDate(java.time.Instant.now().plusSeconds(3600))
            .build();

    org.junit.jupiter.api.Assertions.assertThrows(
        FailedPreconditionException.class,
        () -> gcpBlobStore.updateObjectRetention(key, null, cfg));
  }


  @Test
  void testDoListBlobVersions() {
    String key = TEST_KEY;

    Blob matchingBlob = mock(Blob.class);
    when(matchingBlob.getName()).thenReturn(TEST_KEY);
    when(matchingBlob.getGeneration()).thenReturn(12345L);
    when(matchingBlob.getEtag()).thenReturn(TEST_ETAG);
    when(matchingBlob.getSize()).thenReturn(100L);

    Blob nonMatchingBlob = mock(Blob.class);
    when(nonMatchingBlob.getName()).thenReturn(TEST_KEY + "-extra");

    @SuppressWarnings("unchecked")
    Page<Blob> page = mock(Page.class);
    when(page.iterateAll()).thenReturn(List.of(matchingBlob, nonMatchingBlob));
    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class))).thenReturn(page);

    Iterator<BlobMetadata> versions = gcpBlobStore.listBlobVersions(
        ListBlobVersionsRequest.builder()
            .withKey(key).build());

    assertTrue(versions.hasNext());
    BlobMetadata metadata = versions.next();
    assertEquals(TEST_KEY, metadata.getKey());
    assertEquals("12345", metadata.getVersionId());
    assertEquals(TEST_ETAG, metadata.getETag());
    assertEquals(100L, metadata.getObjectSize());
    assertFalse(versions.hasNext());
  }

  @Test
  void testDoListBlobVersions_multipleVersions() {
    String key = TEST_KEY;

    Blob version1 = mock(Blob.class);
    when(version1.getName()).thenReturn(TEST_KEY);
    when(version1.getGeneration()).thenReturn(1000L);
    when(version1.getEtag()).thenReturn("etag-v1");
    when(version1.getSize()).thenReturn(100L);

    Blob version2 = mock(Blob.class);
    when(version2.getName()).thenReturn(TEST_KEY);
    when(version2.getGeneration()).thenReturn(2000L);
    when(version2.getEtag()).thenReturn("etag-v2");
    when(version2.getSize()).thenReturn(200L);

    Blob version3 = mock(Blob.class);
    when(version3.getName()).thenReturn(TEST_KEY);
    when(version3.getGeneration()).thenReturn(3000L);
    when(version3.getEtag()).thenReturn("etag-v3");
    when(version3.getSize()).thenReturn(300L);

    @SuppressWarnings("unchecked")
    Page<Blob> page = mock(Page.class);
    when(page.iterateAll()).thenReturn(List.of(version1, version2, version3));
    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class))).thenReturn(page);

    Iterator<BlobMetadata> versions = gcpBlobStore.listBlobVersions(
        ListBlobVersionsRequest.builder()
            .withKey(key).build());

    List<BlobMetadata> allVersions = new java.util.ArrayList<>();
    versions.forEachRemaining(allVersions::add);

    assertEquals(3, allVersions.size());
    assertEquals("1000", allVersions.get(0).getVersionId());
    assertEquals("2000", allVersions.get(1).getVersionId());
    assertEquals("3000", allVersions.get(2).getVersionId());
  }

  @Test
  void testDoListBlobVersions_emptyResult() {
    String key = TEST_KEY;

    @SuppressWarnings("unchecked")
    Page<Blob> page = mock(Page.class);
    when(page.iterateAll()).thenReturn(List.of());
    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class))).thenReturn(page);

    Iterator<BlobMetadata> versions = gcpBlobStore.listBlobVersions(
        ListBlobVersionsRequest.builder()
            .withKey(key).build());

    assertFalse(versions.hasNext());
  }

  @Test
  void testDoListBlobVersions_noSuchElementException() {
    String key = TEST_KEY;

    @SuppressWarnings("unchecked")
    Page<Blob> page = mock(Page.class);
    when(page.iterateAll()).thenReturn(List.of());
    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class))).thenReturn(page);

    Iterator<BlobMetadata> versions = gcpBlobStore.listBlobVersions(
        ListBlobVersionsRequest.builder()
            .withKey(key).build());

    assertThrows(NoSuchElementException.class, versions::next);
  }

  @Test
  void testDoGetBucketVersioning_delegatesToTransformer() {
    Bucket mockBucket = mock(Bucket.class);
    when(mockStorage.get(TEST_BUCKET)).thenReturn(mockBucket);
    when(mockBucket.versioningEnabled()).thenReturn(true);
    when(mockTransformer.toBucketVersioningConfiguration(true))
        .thenReturn(BucketVersioningConfiguration.of(BucketVersioningStatus.ENABLED));

    BucketVersioningConfiguration result = gcpBlobStore.getBucketVersioning();

    assertEquals(BucketVersioningStatus.ENABLED, result.getStatus());
    verify(mockBucket).versioningEnabled();
    verify(mockTransformer).toBucketVersioningConfiguration(true);
  }

  @Test
  void testDoGetBucketVersioning_unversionedWhenFlagAbsent() {
    Bucket mockBucket = mock(Bucket.class);
    when(mockStorage.get(TEST_BUCKET)).thenReturn(mockBucket);
    when(mockBucket.versioningEnabled()).thenReturn(null);
    when(mockTransformer.toBucketVersioningConfiguration(null))
        .thenReturn(BucketVersioningConfiguration.of(BucketVersioningStatus.UNVERSIONED));

    BucketVersioningConfiguration result = gcpBlobStore.getBucketVersioning();

    assertEquals(BucketVersioningStatus.UNVERSIONED, result.getStatus());
  }

  @Test
  void testDoGetBucketVersioning_missingBucketThrows() {
    when(mockStorage.get(TEST_BUCKET)).thenReturn(null);

    assertThrows(ResourceNotFoundException.class, () -> gcpBlobStore.getBucketVersioning());
  }

}
