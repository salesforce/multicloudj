package com.salesforce.multicloudj.blob.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.salesforce.multicloudj.blob.driver.AbstractBlobStore;
import com.salesforce.multicloudj.blob.driver.BlobIdentifier;
import com.salesforce.multicloudj.blob.driver.BlobMetadata;
import com.salesforce.multicloudj.blob.driver.ByteArray;
import com.salesforce.multicloudj.blob.driver.Checksum;
import com.salesforce.multicloudj.blob.driver.ChecksumMethod;
import com.salesforce.multicloudj.blob.driver.CopyRequest;
import com.salesforce.multicloudj.blob.driver.CopyResponse;
import com.salesforce.multicloudj.blob.driver.DownloadRequest;
import com.salesforce.multicloudj.blob.driver.DownloadResponse;
import com.salesforce.multicloudj.blob.driver.ListBlobVersionsRequest;
import com.salesforce.multicloudj.blob.driver.ListBlobsPageRequest;
import com.salesforce.multicloudj.blob.driver.ListBlobsPageResponse;
import com.salesforce.multicloudj.blob.driver.ListBlobsRequest;
import com.salesforce.multicloudj.blob.driver.MultipartPart;
import com.salesforce.multicloudj.blob.driver.MultipartUpload;
import com.salesforce.multicloudj.blob.driver.MultipartUploadRequest;
import com.salesforce.multicloudj.blob.driver.ObjectLockConfiguration;
import com.salesforce.multicloudj.blob.driver.ObjectLockInfo;
import com.salesforce.multicloudj.blob.driver.PresignedOperation;
import com.salesforce.multicloudj.blob.driver.PresignedUrlRequest;
import com.salesforce.multicloudj.blob.driver.PresignedUrlResponse;
import com.salesforce.multicloudj.blob.driver.RetentionMode;
import com.salesforce.multicloudj.blob.driver.UploadPartResponse;
import com.salesforce.multicloudj.blob.driver.UploadRequest;
import com.salesforce.multicloudj.blob.driver.UploadResponse;
import com.salesforce.multicloudj.common.exceptions.BatchOperationException;
import com.salesforce.multicloudj.common.exceptions.ExceptionHandler;
import com.salesforce.multicloudj.common.exceptions.FailedPreconditionException;
import com.salesforce.multicloudj.common.exceptions.ItemFailure;
import com.salesforce.multicloudj.common.exceptions.ResourceAlreadyExistsException;
import com.salesforce.multicloudj.common.exceptions.ResourceConflictException;
import com.salesforce.multicloudj.common.exceptions.UnAuthorizedException;
import com.salesforce.multicloudj.common.exceptions.UnknownException;
import com.salesforce.multicloudj.common.observability.OperationContext;
import com.salesforce.multicloudj.common.retries.RetryConfig;
import com.salesforce.multicloudj.sts.model.CredentialsOverrider;
import com.salesforce.multicloudj.sts.model.CredentialsType;
import com.salesforce.multicloudj.sts.model.StsCredentials;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URI;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.slf4j.MDC;

public class BucketClientTest {

  private AbstractBlobStore mockBlobStore;
  private StsCredentials creds;
  private BucketClient client;

  private MockedStatic<ProviderSupplier> providerSupplier;

  @BeforeEach
  void setup() {
    mockBlobStore = mock(AbstractBlobStore.class);
    doReturn(new UnAuthorizedException()).when(mockBlobStore).mapException(any());
    providerSupplier = mockStatic(ProviderSupplier.class);
    AbstractBlobStore.Builder mockBuilder = mock(AbstractBlobStore.Builder.class);
    when(mockBuilder.build()).thenReturn(mockBlobStore);
    providerSupplier
        .when(() -> ProviderSupplier.findProviderBuilder("test"))
        .thenReturn(mockBuilder);
    creds = new StsCredentials("keyId", "keySecret", "token");
    CredentialsOverrider credsOverrider =
        new CredentialsOverrider.Builder(CredentialsType.SESSION)
            .withSessionCredentials(creds)
            .build();
    client =
        BucketClient.builder("test")
            .withBucket("bucket-1")
            .withRegion("us-west-1")
            .withCredentialsOverrider(credsOverrider)
            .withEndpoint(URI.create("https://blob.endpoint.com"))
            .withProxyEndpoint(URI.create("https://proxy.endpoint.com"))
            .withMaxConnections(100)
            .withSocketTimeout(Duration.ofSeconds(60))
            .withIdleConnectionTimeout(Duration.ofMinutes(10))
            .build();
  }

  @AfterEach
  void teardown() {
    if (providerSupplier != null) {
      providerSupplier.close();
    }
  }

  private UploadResponse getTestUploadResponse() {
    return UploadResponse.builder().key("object-1").versionId("version-1").eTag("eTag-1").build();
  }

  @Test
  void testUploadInputStream() {
    UploadResponse expectedResponse = getTestUploadResponse();
    when(mockBlobStore.upload(any(), any(InputStream.class))).thenReturn(expectedResponse);

    var content = mock(InputStream.class);
    UploadRequest request = new UploadRequest.Builder().withKey("object-1").build();
    UploadResponse actualResponse = client.upload(request, content);
    verify(mockBlobStore, times(1))
        .upload(argThat(uploadRequestEnrichedWith("object-1")), eq(content));
    assertEquals(expectedResponse, actualResponse);
  }

  @Test
  void testUploadByteArray() {
    UploadResponse expectedResponse = getTestUploadResponse();
    when(mockBlobStore.upload(any(), any(byte[].class))).thenReturn(expectedResponse);

    byte[] content = "test data".getBytes();
    UploadRequest request = new UploadRequest.Builder().withKey("object-1").build();
    UploadResponse actualResponse = client.upload(request, content);
    verify(mockBlobStore, times(1))
        .upload(argThat(uploadRequestEnrichedWith("object-1")), eq(content));
    assertEquals(expectedResponse, actualResponse);
  }

  @Test
  void testUploadFile() {
    UploadResponse expectedResponse = getTestUploadResponse();
    when(mockBlobStore.upload(any(), any(File.class))).thenReturn(expectedResponse);

    File content = new File("fake.txt");
    UploadRequest request = new UploadRequest.Builder().withKey("object-1").build();
    UploadResponse actualResponse = client.upload(request, content);
    verify(mockBlobStore, times(1))
        .upload(argThat(uploadRequestEnrichedWith("object-1")), eq(content));
    assertEquals(expectedResponse, actualResponse);
  }

  @Test
  void testUploadPath() {
    UploadResponse expectedResponse = getTestUploadResponse();
    when(mockBlobStore.upload(any(), any(Path.class))).thenReturn(expectedResponse);

    Path content = Paths.get("fake.txt");
    UploadRequest request = new UploadRequest.Builder().withKey("object-1").build();
    UploadResponse actualResponse = client.upload(request, content);
    verify(mockBlobStore, times(1))
        .upload(argThat(uploadRequestEnrichedWith("object-1")), eq(content));
    assertEquals(expectedResponse, actualResponse);
  }

  /**
   * Matches an {@link UploadRequest} whose key matches and whose {@link
   * com.salesforce.multicloudj.common.observability.OperationContext} has been populated by the
   * SDK with a non-null correlation id (so the provider's transformer can persist it on the
   * blob's stored metadata under {@code BlobMetadataKeys.CORRELATION_ID}).
   */
  private static org.mockito.ArgumentMatcher<UploadRequest> uploadRequestEnrichedWith(String key) {
    return req ->
        req != null
            && key.equals(req.getKey())
            && req.getOperationContext() != null
            && req.getOperationContext().getCorrelationId() != null;
  }

  @Test
  void testUploadThrowsException() throws IOException {
    when(mockBlobStore.upload(any(), any(InputStream.class))).thenThrow(RuntimeException.class);
    when(mockBlobStore.upload(any(), any(byte[].class))).thenThrow(RuntimeException.class);
    when(mockBlobStore.upload(any(), any(File.class))).thenThrow(RuntimeException.class);
    when(mockBlobStore.upload(any(), any(Path.class))).thenThrow(RuntimeException.class);
    UploadRequest request = UploadRequest.builder().withKey("object-1").build();

    try (InputStream inputStream = mock(InputStream.class)) {
      assertThrows(
          UnAuthorizedException.class,
          () -> {
            client.upload(request, inputStream);
          });
    }
    assertThrows(
        UnAuthorizedException.class,
        () -> {
          client.upload(request, "Test data".getBytes());
        });
    assertThrows(
        UnAuthorizedException.class,
        () -> {
          client.upload(request, new File("testfile.txt"));
        });
    assertThrows(
        UnAuthorizedException.class,
        () -> {
          client.upload(request, Paths.get("testfile.txt"));
        });
  }

  @Test
  void testCreateIfAbsentMapsFailedPreconditionAtClientBoundary() {
    RuntimeException nativeFailure = new RuntimeException("precondition failed");
    doThrow(nativeFailure).when(mockBlobStore).upload(any(), any(byte[].class));
    doReturn(new FailedPreconditionException(nativeFailure))
        .when(mockBlobStore)
        .mapException(nativeFailure);
    UploadRequest request =
        UploadRequest.builder().withKey("object-1").withCreateIfAbsent(true).build();

    ResourceAlreadyExistsException exception =
        assertThrows(
            ResourceAlreadyExistsException.class,
            () -> client.upload(request, "content".getBytes()));

    assertSame(nativeFailure, exception.getCause());
    assertFalse(exception.isRetryable());
  }

  @Test
  void testCreateIfAbsentMakesConditionalConflictRetryableAtClientBoundary() {
    RuntimeException nativeFailure = new RuntimeException("conditional request conflict");
    doThrow(nativeFailure).when(mockBlobStore).upload(any(), any(byte[].class));
    doReturn(new ResourceConflictException(nativeFailure))
        .when(mockBlobStore)
        .mapException(nativeFailure);
    UploadRequest request =
        UploadRequest.builder().withKey("object-1").withCreateIfAbsent(true).build();

    ResourceConflictException exception =
        assertThrows(
            ResourceConflictException.class,
            () -> client.upload(request, "content".getBytes()));

    assertSame(nativeFailure, exception.getCause());
    assertTrue(exception.isRetryable());
  }

  @Test
  void testDownloadOutputStream() {
    OutputStream mockContent = mock(OutputStream.class);
    DownloadRequest request = new DownloadRequest.Builder().withKey("object-1").build();
    client.download(request, mockContent);
    verify(mockBlobStore, times(1)).download(eq(request), eq(mockContent));
  }

  @Test
  void testDownloadByteArray() {
    ByteArray byteArray = new ByteArray();
    DownloadRequest request = new DownloadRequest.Builder().withKey("object-1").build();
    client.download(request, byteArray);
    verify(mockBlobStore, times(1)).download(eq(request), eq(byteArray));
  }

  @Test
  void testDownloadFile() {
    File file = new File("fake.txt");
    DownloadRequest request = new DownloadRequest.Builder().withKey("object-1").build();
    client.download(request, file);
    verify(mockBlobStore, times(1)).download(eq(request), eq(file));
  }

  @Test
  void testDownloadPath() {
    Path path = Paths.get("fake.txt");
    DownloadRequest request = new DownloadRequest.Builder().withKey("object-1").build();
    client.download(request, path);
    verify(mockBlobStore, times(1)).download(eq(request), eq(path));
  }

  @Test
  void testDownloadInputStream() {
    DownloadRequest request = new DownloadRequest.Builder().withKey("object-1").build();
    client.download(request);
    verify(mockBlobStore, times(1)).download(eq(request));
  }

  @Test
  void testDownloadThrowsException() throws IOException {
    doThrow(RuntimeException.class).when(mockBlobStore).download(any(), any(OutputStream.class));
    doThrow(RuntimeException.class).when(mockBlobStore).download(any(), any(ByteArray.class));
    doThrow(RuntimeException.class).when(mockBlobStore).download(any(), any(File.class));
    doThrow(RuntimeException.class).when(mockBlobStore).download(any(), any(Path.class));
    doThrow(RuntimeException.class).when(mockBlobStore).download(any());

    DownloadRequest request = mock(DownloadRequest.class);
    try (OutputStream outputStream = mock(OutputStream.class)) {
      assertThrows(
          UnAuthorizedException.class,
          () -> {
            client.download(request, outputStream);
          });
    }
    assertThrows(
        UnAuthorizedException.class,
        () -> {
          client.download(request, new ByteArray());
        });
    assertThrows(
        UnAuthorizedException.class,
        () -> {
          client.download(request, new File("testfile.txt"));
        });
    assertThrows(
        UnAuthorizedException.class,
        () -> {
          client.download(request, Paths.get("testfile.txt"));
        });
    assertThrows(
        UnAuthorizedException.class,
        () -> {
          client.download(request);
        });
  }

  @Test
  void testDelete() {
    client.delete("object-1", "version-1");
    verify(mockBlobStore, times(1)).delete(eq("object-1"), eq("version-1"));
  }

  @Test
  void testBulkDelete() {
    List<BlobIdentifier> objects =
        List.of(
            new BlobIdentifier("object-1", "version-1"),
            new BlobIdentifier("object-2", "version-2"),
            new BlobIdentifier("object-3", "version-3"));
    client.delete(objects);
    verify(mockBlobStore, times(1)).delete(eq(objects));
  }

  @Test
  void testDeleteThrowsException() {
    doThrow(RuntimeException.class).when(mockBlobStore).delete(anyString(), anyString());
    doThrow(RuntimeException.class).when(mockBlobStore).delete(any());

    assertThrows(
        UnAuthorizedException.class,
        () -> {
          client.delete("object-1", "version-1");
        });
    assertThrows(
        UnAuthorizedException.class,
        () -> {
          client.delete(Collections.emptyList());
        });
  }

  @Test
  void testBulkDeletePassesBatchOperationExceptionThroughProviderMapping() {
    BatchOperationException failure =
        new BatchOperationException(
            List.of(new ItemFailure("object-1", new UnAuthorizedException("denied"))));
    List<BlobIdentifier> objects = List.of(new BlobIdentifier("object-1", null));
    doThrow(failure).when(mockBlobStore).delete(objects);
    doAnswer(
            invocation ->
                ExceptionHandler.build(
                    UnknownException.class, invocation.getArgument(0, Throwable.class), null))
        .when(mockBlobStore)
        .mapException(any());

    BatchOperationException thrown =
        assertThrows(BatchOperationException.class, () -> client.delete(objects));

    assertSame(failure, thrown);
    assertEquals(List.of("object-1"), thrown.getFailedItemIds());
    assertEquals(
        UnAuthorizedException.class, thrown.getFailures().get(0).getException().getClass());
  }

  @Test
  void testCopy() {
    String destKey = "dest-object-1";
    CopyResponse expectedResponse =
        CopyResponse.builder()
            .key(destKey)
            .versionId("dest-version-1")
            .eTag("eTag-1")
            .lastModified(Instant.now())
            .build();
    when(mockBlobStore.copy(any())).thenReturn(expectedResponse);

    CopyRequest request =
        CopyRequest.builder()
            .srcKey("src-object-1")
            .srcVersionId("version-1")
            .destBucket("dest-bucket-1")
            .destKey(destKey)
            .build();

    CopyResponse actualResponse = client.copy(request);
    verify(mockBlobStore, times(1)).copy(eq(request));
    assertEquals(expectedResponse, actualResponse);
  }

  @Test
  void testCopyThrowsException() {
    when(mockBlobStore.copy(any())).thenThrow(RuntimeException.class);

    CopyRequest request =
        CopyRequest.builder()
            .srcKey("src-object-1")
            .srcVersionId("version-1")
            .destBucket("dest-bucket-1")
            .destKey("dest-object-1")
            .build();

    assertThrows(
        UnAuthorizedException.class,
        () -> {
          client.copy(request);
        });
  }

  @Test
  void testGetMetadata() {
    Instant now = Instant.now();
    BlobMetadata expectedBlobInfo =
        BlobMetadata.builder()
            .key("object-1")
            .versionId("v1")
            .eTag("eTag-1")
            .objectSize(10)
            .metadata(Map.of("key-1", "value-1"))
            .lastModified(now)
            .build();
    when(mockBlobStore.getMetadata(any(), any())).thenReturn(expectedBlobInfo);
    BlobMetadata actualBlobMetadata = client.getMetadata("object-1", "v1");
    verify(mockBlobStore, times(1)).getMetadata(eq("object-1"), eq("v1"));
    assertEquals("object-1", actualBlobMetadata.getKey());
    assertEquals("v1", actualBlobMetadata.getVersionId());
    assertEquals("eTag-1", actualBlobMetadata.getETag());
    assertEquals(10, actualBlobMetadata.getObjectSize());
    assertEquals("value-1", actualBlobMetadata.getMetadata().get("key-1"));
    assertEquals(now, actualBlobMetadata.getLastModified());
  }

  @Test
  void testGetMetadataThrowsException() {
    when(mockBlobStore.getMetadata(any(), any())).thenThrow(RuntimeException.class);

    assertThrows(
        UnAuthorizedException.class,
        () -> {
          client.getMetadata("object-1", "version-1");
        });
  }

  @Test
  void testList() {
    ListBlobsRequest request = new ListBlobsRequest.Builder().build();
    client.list(request);
    verify(mockBlobStore, times(1)).list(request);
  }

  @Test
  void testListThrowsException() {
    ListBlobsRequest request = new ListBlobsRequest.Builder().build();
    when(mockBlobStore.list(request)).thenThrow(RuntimeException.class);

    assertThrows(
        UnAuthorizedException.class,
        () -> {
          client.list(request);
        });
  }

  @Test
  void testListBlobVersions() {
    ListBlobVersionsRequest request =
        ListBlobVersionsRequest.builder().withKey("object-1").build();
    @SuppressWarnings("unchecked")
    Iterator<BlobMetadata> expectedIterator = mock(Iterator.class);
    when(mockBlobStore.listBlobVersions(any(ListBlobVersionsRequest.class)))
        .thenReturn(expectedIterator);

    Iterator<BlobMetadata> actualIterator = client.listBlobVersions(request);
    verify(mockBlobStore, times(1)).listBlobVersions(eq(request));
    assertEquals(expectedIterator, actualIterator);
  }

  @Test
  void testListBlobVersionsThrowsException() {
    ListBlobVersionsRequest request =
        ListBlobVersionsRequest.builder().withKey("object-1").build();
    when(mockBlobStore.listBlobVersions(any(ListBlobVersionsRequest.class)))
        .thenThrow(RuntimeException.class);

    assertThrows(
        UnAuthorizedException.class,
        () -> {
          client.listBlobVersions(request);
        });
  }

  @Test
  void testInitiateMultipartUpload() {
    MultipartUploadRequest request =
        new MultipartUploadRequest.Builder().withKey("object-1").build();
    client.initiateMultipartUpload(request);
    // The client forwards a request enriched with the resolved OperationContext, so match by key
    // rather than by object identity.
    verify(mockBlobStore, times(1))
        .initiateMultipartUpload(
            argThat((MultipartUploadRequest req) -> "object-1".equals(req.getKey())));
  }

  @Test
  void testInitiateMultipartUploadException() {
    MultipartUploadRequest request =
        new MultipartUploadRequest.Builder().withKey("object-1").build();
    when(mockBlobStore.initiateMultipartUpload(any(MultipartUploadRequest.class)))
        .thenThrow(RuntimeException.class);

    assertThrows(
        UnAuthorizedException.class,
        () -> {
          client.initiateMultipartUpload(request);
        });
  }

  @Test
  void testUploadMultipartPart() {
    MultipartUpload multipartUpload =
        MultipartUpload.builder().bucket("bucket-1").key("object-1").id("mpu-id").build();
    MultipartPart multipartPart = new MultipartPart(1, null, 0);
    client.uploadMultipartPart(multipartUpload, multipartPart);
    verify(mockBlobStore, times(1)).uploadMultipartPart(multipartUpload, multipartPart);
  }

  @Test
  void testUploadMultipartPartException() {
    MultipartUpload multipartUpload =
        MultipartUpload.builder().bucket("bucket-1").key("object-1").id("mpu-id").build();
    MultipartPart multipartPart = new MultipartPart(1, null, 0);
    when(mockBlobStore.uploadMultipartPart(multipartUpload, multipartPart))
        .thenThrow(RuntimeException.class);

    assertThrows(
        UnAuthorizedException.class,
        () -> {
          client.uploadMultipartPart(multipartUpload, multipartPart);
        });
  }

  @Test
  void testCompleteMultipartUpload() {
    MultipartUpload multipartUpload =
        MultipartUpload.builder().bucket("bucket-1").key("object-1").id("mpu-id").build();
    List<UploadPartResponse> listOfParts = List.of(new UploadPartResponse(1, "etag", 0));
    client.completeMultipartUpload(multipartUpload, listOfParts);
    verify(mockBlobStore, times(1)).completeMultipartUpload(multipartUpload, listOfParts);
  }

  @Test
  void testCompleteMultipartUploadException() {
    MultipartUpload multipartUpload =
        MultipartUpload.builder().bucket("bucket-1").key("object-1").id("mpu-id").build();
    List<UploadPartResponse> listOfParts = List.of(new UploadPartResponse(1, "etag", 0));
    when(mockBlobStore.completeMultipartUpload(multipartUpload, listOfParts))
        .thenThrow(RuntimeException.class);

    assertThrows(
        UnAuthorizedException.class,
        () -> {
          client.completeMultipartUpload(multipartUpload, listOfParts);
        });
  }

  @Test
  void testListMultipartUpload() {
    MultipartUpload multipartUpload =
        MultipartUpload.builder().bucket("bucket-1").key("object-1").id("mpu-id").build();
    client.listMultipartUpload(multipartUpload);
    verify(mockBlobStore, times(1)).listMultipartUpload(multipartUpload);
  }

  @Test
  void testListMultipartUploadException() {
    MultipartUpload multipartUpload =
        MultipartUpload.builder().bucket("bucket-1").key("object-1").id("mpu-id").build();
    when(mockBlobStore.listMultipartUpload(multipartUpload)).thenThrow(RuntimeException.class);

    assertThrows(
        UnAuthorizedException.class,
        () -> {
          client.listMultipartUpload(multipartUpload);
        });
  }

  @Test
  void testAbortMultipartUpload() {
    MultipartUpload multipartUpload =
        MultipartUpload.builder().bucket("bucket-1").key("object-1").id("mpu-id").build();
    client.abortMultipartUpload(multipartUpload);
    verify(mockBlobStore, times(1)).abortMultipartUpload(multipartUpload);
  }

  @Test
  void testAbortMultipartUploadException() {
    MultipartUpload multipartUpload =
        MultipartUpload.builder().bucket("bucket-1").key("object-1").id("mpu-id").build();
    doThrow(RuntimeException.class).when(mockBlobStore).abortMultipartUpload(eq(multipartUpload));

    assertThrows(
        UnAuthorizedException.class,
        () -> {
          client.abortMultipartUpload(multipartUpload);
        });
  }

  @Test
  void testGetTags() {
    client.getTags("object-1");
    verify(mockBlobStore, times(1)).getTags("object-1");
  }

  @Test
  void testGetTagsException() {
    doThrow(RuntimeException.class).when(mockBlobStore).getTags("object-1");

    assertThrows(
        UnAuthorizedException.class,
        () -> {
          client.getTags("object-1");
        });
  }

  /**
   * Builds an OperationContext carrying all three observability ids. Using distinct, non-blank
   * values for each lets a test assert that every id — not just correlationId — is propagated.
   */
  private static OperationContext fullContext() {
    return OperationContext.builder()
        .correlationId("req-abc-123")
        .serviceId("svc-42")
        .tenantId("tenant-7")
        .build();
  }

  /**
   * Snapshots the three SDK observability MDC keys. The client threads the OperationContext only
   * into the internally-created logger (never onto the driver call itself), so the sole place a
   * test can observe propagation is the MDC the logger populates while the driver lambda runs.
   * Capturing MDC at driver-invocation time and asserting it matches the passed context proves the
   * context reached the tracer — a regression that dropped the context to {@code null} would yield
   * an empty correlationId and absent service/tenant ids.
   */
  private static Map<String, String> snapshotObservabilityMdc() {
    Map<String, String> snapshot = new HashMap<>();
    snapshot.put("correlation_id", MDC.get("correlation_id"));
    snapshot.put("service_id", MDC.get("service_id"));
    snapshot.put("tenant_id", MDC.get("tenant_id"));
    return snapshot;
  }

  private static void assertContextPropagated(Map<String, String> capturedMdc) {
    assertEquals("req-abc-123", capturedMdc.get("correlation_id"));
    assertEquals("svc-42", capturedMdc.get("service_id"));
    assertEquals("tenant-7", capturedMdc.get("tenant_id"));
  }

  @Test
  void testDeleteWithOperationContext() {
    Map<String, String> captured = new HashMap<>();
    doAnswer(invocation -> {
      captured.putAll(snapshotObservabilityMdc());
      return null;
    }).when(mockBlobStore).delete(eq("object-1"), eq("version-1"));
    client.delete("object-1", "version-1", fullContext());
    verify(mockBlobStore, times(1)).delete(eq("object-1"), eq("version-1"));
    assertContextPropagated(captured);
  }

  @Test
  void testBulkDeleteWithOperationContext() {
    List<BlobIdentifier> objects =
        List.of(new BlobIdentifier("object-1", "version-1"));
    Map<String, String> captured = new HashMap<>();
    doAnswer(invocation -> {
      captured.putAll(snapshotObservabilityMdc());
      return null;
    }).when(mockBlobStore).delete(eq(objects));
    client.delete(objects, fullContext());
    verify(mockBlobStore, times(1)).delete(eq(objects));
    assertContextPropagated(captured);
  }

  @Test
  void testGetMetadataWithOperationContext() {
    BlobMetadata expectedBlobInfo =
        BlobMetadata.builder().key("object-1").versionId("v1").build();
    Map<String, String> captured = new HashMap<>();
    doAnswer(invocation -> {
      captured.putAll(snapshotObservabilityMdc());
      return expectedBlobInfo;
    }).when(mockBlobStore).getMetadata(eq("object-1"), eq("v1"));
    BlobMetadata actual = client.getMetadata("object-1", "v1", fullContext());
    verify(mockBlobStore, times(1)).getMetadata(eq("object-1"), eq("v1"));
    assertEquals("object-1", actual.getKey());
    assertContextPropagated(captured);
  }

  /**
   * The client stamps the resolved correlationId onto the {@link BlobMetadata} returned by the
   * driver by rebuilding via {@code toBuilder()}. Populate every field to a distinct non-default
   * value and assert that every field survives the rebuild — the only field that should differ
   * is {@code correlationId}, which is overwritten with the caller's OperationContext value.
   * Guards against a field being silently dropped from the rebuild path.
   */
  @Test
  void testGetMetadataPreservesAllFieldsWhenStampingCorrelationId() {
    Instant lastModified = Instant.parse("2026-01-15T10:30:00Z");
    Instant createdTime = Instant.parse("2026-01-10T08:00:00Z");
    Instant retainUntil = Instant.parse("2027-01-01T00:00:00Z");
    byte[] md5 = new byte[] {1, 2, 3, 4};
    Map<String, String> userMetadata = Map.of("meta-a", "value-a", "meta-b", "value-b");
    ObjectLockInfo lockInfo =
        ObjectLockInfo.builder()
            .mode(RetentionMode.GOVERNANCE)
            .retainUntilDate(retainUntil)
            .legalHold(true)
            .useEventBasedHold(true)
            .build();
    Checksum checksum =
        Checksum.builder().algorithm(ChecksumMethod.CRC32C).value("chk-value").build();
    BlobMetadata fromDriver =
        BlobMetadata.builder()
            .key("object-1")
            .versionId("v1")
            .eTag("etag-1")
            .objectSize(42L)
            .metadata(userMetadata)
            .lastModified(lastModified)
            .createdTime(createdTime)
            .md5(md5)
            .contentType("application/octet-stream")
            .objectLockInfo(lockInfo)
            .checksum(checksum)
            .correlationId("driver-supplied-id")
            .build();
    when(mockBlobStore.getMetadata("object-1", "v1")).thenReturn(fromDriver);

    BlobMetadata actual = client.getMetadata("object-1", "v1", fullContext());

    assertEquals(fromDriver.getKey(), actual.getKey());
    assertEquals(fromDriver.getVersionId(), actual.getVersionId());
    assertEquals(fromDriver.getETag(), actual.getETag());
    assertEquals(fromDriver.getObjectSize(), actual.getObjectSize());
    assertEquals(fromDriver.getMetadata(), actual.getMetadata());
    assertEquals(fromDriver.getLastModified(), actual.getLastModified());
    assertEquals(fromDriver.getCreatedTime(), actual.getCreatedTime());
    assertEquals(fromDriver.getMd5(), actual.getMd5());
    assertEquals(fromDriver.getContentType(), actual.getContentType());
    assertEquals(fromDriver.getObjectLockInfo(), actual.getObjectLockInfo());
    assertEquals(fromDriver.getChecksum(), actual.getChecksum());
    assertEquals("req-abc-123", actual.getCorrelationId());
  }

  /**
   * The client stamps the resolved correlationId onto the {@link UploadResponse} returned by the
   * driver by rebuilding via {@code toBuilder()}. Populate every field to a distinct non-default
   * value and assert that every field survives the rebuild — the only field that should differ is
   * {@code correlationId}, which is overwritten with the caller's OperationContext value. Guards
   * against a field being silently dropped from the rebuild path.
   */
  @Test
  void testUploadPreservesAllFieldsWhenStampingCorrelationId() {
    UploadResponse fromDriver =
        UploadResponse.builder()
            .key("object-1")
            .versionId("v1")
            .eTag("etag-1")
            .checksumValue("chk-value")
            .correlationId("driver-supplied-id")
            .build();
    when(mockBlobStore.upload(any(), any(byte[].class))).thenReturn(fromDriver);
    UploadRequest request =
        UploadRequest.builder().withKey("object-1").withOperationContext(fullContext()).build();

    UploadResponse actual = client.upload(request, "test data".getBytes());

    assertEquals(fromDriver.getKey(), actual.getKey());
    assertEquals(fromDriver.getVersionId(), actual.getVersionId());
    assertEquals(fromDriver.getETag(), actual.getETag());
    assertEquals(fromDriver.getChecksumValue(), actual.getChecksumValue());
    assertEquals("req-abc-123", actual.getCorrelationId());
  }

  /**
   * The client stamps the resolved correlationId onto the {@link DownloadResponse} returned by
   * the driver — both at the top level and on the nested {@link BlobMetadata}. Populate every
   * field to a distinct non-default value and assert that every field survives the rebuild, that
   * the top-level correlationId is overwritten with the caller's OperationContext value, and that
   * the nested metadata's correlationId is also stamped. The nested rebuild is intentional — a
   * plain {@code toBuilder().correlationId(...)} would shallow-copy the driver's original
   * (unstamped) metadata. Guards against a field being silently dropped from the rebuild path.
   */
  @Test
  void testDownloadPreservesAllFieldsWhenStampingCorrelationId() {
    BlobMetadata nestedMetadata =
        BlobMetadata.builder()
            .key("object-1")
            .versionId("v1")
            .eTag("etag-1")
            .correlationId("driver-supplied-md-id")
            .build();
    InputStream inputStream = mock(InputStream.class);
    DownloadResponse fromDriver =
        DownloadResponse.builder()
            .key("object-1")
            .metadata(nestedMetadata)
            .inputStream(inputStream)
            .correlationId("driver-supplied-dl-id")
            .build();
    when(mockBlobStore.download(any(DownloadRequest.class))).thenReturn(fromDriver);
    DownloadRequest request =
        new DownloadRequest.Builder()
            .withKey("object-1")
            .withOperationContext(fullContext())
            .build();

    DownloadResponse actual = client.download(request);

    assertEquals(fromDriver.getKey(), actual.getKey());
    assertNotNull(actual.getMetadata());
    assertEquals(nestedMetadata.getKey(), actual.getMetadata().getKey());
    assertEquals(nestedMetadata.getVersionId(), actual.getMetadata().getVersionId());
    assertEquals(nestedMetadata.getETag(), actual.getMetadata().getETag());
    assertEquals("req-abc-123", actual.getMetadata().getCorrelationId());
    assertEquals(inputStream, actual.getInputStream());
    assertEquals("req-abc-123", actual.getCorrelationId());
  }

  @Test
  void testGetTagsWithOperationContext() {
    Map<String, String> captured = new HashMap<>();
    doAnswer(invocation -> {
      captured.putAll(snapshotObservabilityMdc());
      return Collections.emptyMap();
    }).when(mockBlobStore).getTags("object-1");
    client.getTags("object-1", fullContext());
    verify(mockBlobStore, times(1)).getTags("object-1");
    assertContextPropagated(captured);
  }

  @Test
  void testUploadMultipartPartWithOperationContext() {
    MultipartUpload multipartUpload =
        MultipartUpload.builder().bucket("bucket-1").key("object-1").id("mpu-id").build();
    MultipartPart multipartPart = new MultipartPart(1, null, 0);
    Map<String, String> captured = new HashMap<>();
    doAnswer(invocation -> {
      captured.putAll(snapshotObservabilityMdc());
      return new UploadPartResponse(1, "etag", 0);
    }).when(mockBlobStore).uploadMultipartPart(multipartUpload, multipartPart);
    client.uploadMultipartPart(multipartUpload, multipartPart, fullContext());
    verify(mockBlobStore, times(1)).uploadMultipartPart(multipartUpload, multipartPart);
    assertContextPropagated(captured);
  }

  @Test
  void testCompleteMultipartUploadWithOperationContext() {
    MultipartUpload multipartUpload =
        MultipartUpload.builder().bucket("bucket-1").key("object-1").id("mpu-id").build();
    List<UploadPartResponse> listOfParts = List.of(new UploadPartResponse(1, "etag", 0));
    Map<String, String> captured = new HashMap<>();
    doAnswer(invocation -> {
      captured.putAll(snapshotObservabilityMdc());
      return null;
    }).when(mockBlobStore).completeMultipartUpload(multipartUpload, listOfParts);
    client.completeMultipartUpload(multipartUpload, listOfParts, fullContext());
    verify(mockBlobStore, times(1)).completeMultipartUpload(multipartUpload, listOfParts);
    assertContextPropagated(captured);
  }

  @Test
  void testListMultipartUploadWithOperationContext() {
    MultipartUpload multipartUpload =
        MultipartUpload.builder().bucket("bucket-1").key("object-1").id("mpu-id").build();
    Map<String, String> captured = new HashMap<>();
    doAnswer(invocation -> {
      captured.putAll(snapshotObservabilityMdc());
      return Collections.emptyList();
    }).when(mockBlobStore).listMultipartUpload(multipartUpload);
    client.listMultipartUpload(multipartUpload, fullContext());
    verify(mockBlobStore, times(1)).listMultipartUpload(multipartUpload);
    assertContextPropagated(captured);
  }

  @Test
  void testAbortMultipartUploadWithOperationContext() {
    MultipartUpload multipartUpload =
        MultipartUpload.builder().bucket("bucket-1").key("object-1").id("mpu-id").build();
    Map<String, String> captured = new HashMap<>();
    doAnswer(invocation -> {
      captured.putAll(snapshotObservabilityMdc());
      return null;
    }).when(mockBlobStore).abortMultipartUpload(multipartUpload);
    client.abortMultipartUpload(multipartUpload, fullContext());
    verify(mockBlobStore, times(1)).abortMultipartUpload(multipartUpload);
    assertContextPropagated(captured);
  }

  @Test
  void testListPageWithOperationContext() {
    ListBlobsPageRequest request =
        ListBlobsPageRequest.builder()
            .withPrefix("prefix/")
            .withOperationContext(fullContext())
            .build();
    ListBlobsPageResponse expected =
        new ListBlobsPageResponse(Collections.emptyList(), false, null);
    Map<String, String> captured = new HashMap<>();
    doAnswer(invocation -> {
      captured.putAll(snapshotObservabilityMdc());
      return expected;
    }).when(mockBlobStore).listPage(request);
    ListBlobsPageResponse actual = client.listPage(request);
    verify(mockBlobStore, times(1)).listPage(request);
    assertEquals(expected, actual);
    assertContextPropagated(captured);
  }

  /**
   * The initiateMultipartUpload path carries the resolved OperationContext into the request that is
   * forwarded to the driver, so the driver observes a request whose context correlationId has been
   * populated by the logger.
   */
  @Test
  void testInitiateMultipartUploadEnrichesRequestWithResolvedContext() {
    OperationContext ctx = OperationContext.builder().correlationId("req-abc-123").build();
    MultipartUploadRequest request =
        new MultipartUploadRequest.Builder().withKey("object-1").withOperationContext(ctx).build();
    client.initiateMultipartUpload(request);
    verify(mockBlobStore, times(1))
        .initiateMultipartUpload(
            argThat(
                (MultipartUploadRequest req) ->
                    "object-1".equals(req.getKey())
                        && req.getOperationContext() != null
                        && req.getOperationContext().getCorrelationId() != null));
  }

  /**
   * Directly exercises the rebuild branch of {@link BucketClient#withResolvedContext(UploadRequest,
   * OperationContext)}: when the resolved context differs from the request's own, the request is
   * rebuilt via {@link UploadRequest#toBuilder()}. Populates every field to a distinct non-default
   * value and asserts each survives — a dropped field in the hand-written {@code toBuilder} would
   * silently lose upload configuration (KMS keys, checksum, object-lock retention) on every
   * enriched upload call.
   */
  @Test
  void testWithResolvedContextUploadRebuildPreservesAllFields() {
    Map<String, String> metadata = Map.of("meta-1", "meta-value-1");
    Map<String, String> tags = Map.of("tag-1", "tag-value-1");
    ObjectLockConfiguration objectLock =
        ObjectLockConfiguration.builder()
            .mode(RetentionMode.GOVERNANCE)
            .retainUntilDate(Instant.parse("2030-01-01T00:00:00Z"))
            .legalHold(true)
            .build();
    UploadRequest request =
        UploadRequest.builder()
            .withKey("object-1")
            .withContentLength(1024L)
            .withMetadata(metadata)
            .withTags(tags)
            .withStorageClass("NEARLINE")
            .withKmsKeyId("kms-key-1")
            .withUseKmsManagedKey(true)
            .withCreateIfAbsent(true)
            .withObjectLock(objectLock)
            .withChecksumValue("chk-value")
            .withChecksumAlgorithm(ChecksumMethod.SHA256)
            .withContentType("application/json")
            .withOperationContext(OperationContext.builder().correlationId("original").build())
            .build();

    // A distinct context instance forces the rebuild branch (not the identity short-circuit).
    OperationContext resolved = fullContext();
    UploadRequest rebuilt = BucketClient.withResolvedContext(request, resolved);

    assertSame(resolved, rebuilt.getOperationContext());
    assertEquals("object-1", rebuilt.getKey());
    assertEquals(1024L, rebuilt.getContentLength());
    assertEquals(metadata, rebuilt.getMetadata());
    assertEquals(tags, rebuilt.getTags());
    assertEquals("NEARLINE", rebuilt.getStorageClass());
    assertEquals("kms-key-1", rebuilt.getKmsKeyId());
    assertTrue(rebuilt.isUseKmsManagedKey());
    assertTrue(rebuilt.isCreateIfAbsent());
    assertSame(objectLock, rebuilt.getObjectLock());
    assertEquals("chk-value", rebuilt.getChecksumValue());
    assertEquals(ChecksumMethod.SHA256, rebuilt.getChecksumAlgorithm());
    assertEquals("application/json", rebuilt.getContentType());
  }

  /**
   * Directly exercises the rebuild branch of {@link
   * BucketClient#withResolvedContext(MultipartUploadRequest, OperationContext)}: when the resolved
   * context differs from the request's own, the request is rebuilt via
   * {@link MultipartUploadRequest#toBuilder()}. Populates every field to a distinct non-default
   * value and asserts each survives.
   */
  @Test
  void testWithResolvedContextMultipartRebuildPreservesAllFields() {
    Map<String, String> metadata = Map.of("meta-1", "meta-value-1");
    Map<String, String> tags = Map.of("tag-1", "tag-value-1");
    ObjectLockConfiguration objectLock =
        ObjectLockConfiguration.builder()
            .mode(RetentionMode.GOVERNANCE)
            .retainUntilDate(Instant.parse("2030-01-01T00:00:00Z"))
            .legalHold(true)
            .build();
    MultipartUploadRequest request =
        new MultipartUploadRequest.Builder()
            .withKey("object-1")
            .withMetadata(metadata)
            .withTags(tags)
            .withKmsKeyId("kms-key-1")
            .withUseKmsManagedKey(true)
            .withChecksumEnabled(true)
            .withChecksumAlgorithm(ChecksumMethod.SHA256)
            .withObjectLock(objectLock)
            .withContentType("application/json")
            .withOperationContext(OperationContext.builder().correlationId("original").build())
            .build();

    OperationContext resolved = fullContext();
    MultipartUploadRequest rebuilt = BucketClient.withResolvedContext(request, resolved);

    assertSame(resolved, rebuilt.getOperationContext());
    assertEquals("object-1", rebuilt.getKey());
    assertEquals(metadata, rebuilt.getMetadata());
    assertEquals(tags, rebuilt.getTags());
    assertEquals("kms-key-1", rebuilt.getKmsKeyId());
    assertTrue(rebuilt.isUseKmsManagedKey());
    assertTrue(rebuilt.isChecksumEnabled());
    assertEquals(ChecksumMethod.SHA256, rebuilt.getChecksumAlgorithm());
    assertSame(objectLock, rebuilt.getObjectLock());
    assertEquals("application/json", rebuilt.getContentType());
  }

  @Test
  void testSetTags() {
    Map<String, String> tags = Map.of("key1", "value1", "key2", "value2");
    client.setTags("object-1", tags);
    verify(mockBlobStore, times(1)).setTags("object-1", tags);
  }

  @Test
  void testSetTagsException() {
    Map<String, String> tags = Map.of("key1", "value1", "key2", "value2");
    doThrow(RuntimeException.class).when(mockBlobStore).setTags("object-1", tags);

    assertThrows(
        UnAuthorizedException.class,
        () -> {
          client.setTags("object-1", tags);
        });
  }

  @Test
  void testDeleteTags() {
    client.deleteTags("object-1");
    verify(mockBlobStore, times(1)).deleteTags("object-1");
  }

  @Test
  void testDeleteTagsException() {
    doThrow(RuntimeException.class).when(mockBlobStore).deleteTags("object-1");
    assertThrows(UnAuthorizedException.class, () -> client.deleteTags("object-1"));
  }

  @Test
  void testGeneratePresignedUrl() {
    PresignedUrlRequest presignedUrlRequest =
        PresignedUrlRequest.builder()
            .type(PresignedOperation.DOWNLOAD)
            .key("object-1")
            .duration(Duration.ofMinutes(10))
            .build();

    doThrow(RuntimeException.class).when(mockBlobStore).generatePresignedUrl(presignedUrlRequest);

    assertThrows(
        UnAuthorizedException.class,
        () -> {
          client.generatePresignedUrl(presignedUrlRequest);
        });
  }

  @Test
  void testPresign() {
    PresignedUrlRequest request =
        PresignedUrlRequest.builder()
            .type(PresignedOperation.UPLOAD)
            .key("object-1")
            .duration(Duration.ofMinutes(10))
            .contentLength(100)
            .build();

    PresignedUrlResponse mockResponse =
        PresignedUrlResponse.builder()
            .url(null)
            .signedHeaders(Map.of("Content-Length", "100"))
            .build();
    when(mockBlobStore.presign(request)).thenReturn(mockResponse);

    PresignedUrlResponse result = client.presign(request);
    assertEquals(mockResponse, result);
    verify(mockBlobStore, times(1)).presign(request);
  }

  @Test
  void testDoesObjectExist() {
    client.doesObjectExist("object-1", "version-1");
    verify(mockBlobStore, times(1)).doesObjectExist("object-1", "version-1");

    doThrow(RuntimeException.class).when(mockBlobStore).doesObjectExist(any(), any());
    assertThrows(
        UnAuthorizedException.class,
        () -> {
          client.doesObjectExist("object-1", "version-1");
        });
  }

  @Test
  void testDoesBucketExist_ReturnsTrue() {
    when(mockBlobStore.doesBucketExist()).thenReturn(true);
    boolean result = client.doesBucketExist();
    verify(mockBlobStore, times(1)).doesBucketExist();
    assertTrue(result);
  }

  @Test
  void testDoesBucketExist_ReturnsFalse() {
    when(mockBlobStore.doesBucketExist()).thenReturn(false);
    boolean result = client.doesBucketExist();
    verify(mockBlobStore, times(1)).doesBucketExist();
    assertFalse(result);
  }

  @Test
  void testDoesBucketExist_ThrowsException() {
    doThrow(RuntimeException.class).when(mockBlobStore).doesBucketExist();
    assertThrows(
        UnAuthorizedException.class,
        () -> {
          client.doesBucketExist();
        });
    verify(mockBlobStore, times(1)).doesBucketExist();
  }

  @Test
  void testBucketClientBuilderWithRetryConfig() {
    RetryConfig retryConfig =
        RetryConfig.builder().maxAttempts(5).attemptTimeout(3000L).totalTimeout(10000L).build();

    AbstractBlobStore.Builder mockBuilder2 = mock(AbstractBlobStore.Builder.class);
    when(mockBuilder2.withBucket(any())).thenReturn(mockBuilder2);
    when(mockBuilder2.withRegion(any())).thenReturn(mockBuilder2);
    when(mockBuilder2.withRetryConfig(any())).thenReturn(mockBuilder2);
    when(mockBuilder2.build()).thenReturn(mockBlobStore);

    providerSupplier
        .when(() -> ProviderSupplier.findProviderBuilder("test2"))
        .thenReturn(mockBuilder2);

    BucketClient testClient =
        BucketClient.builder("test2")
            .withBucket("test-bucket")
            .withRegion("us-east-1")
            .withRetryConfig(retryConfig)
            .build();

    verify(mockBuilder2, times(1)).withRetryConfig(retryConfig);
    assertNotNull(testClient);
  }

  @Test
  void testBucketClientBuilderWithUseSystemPropertyProxyValues() {
    AbstractBlobStore.Builder mockBuilder2 = mock(AbstractBlobStore.Builder.class);
    when(mockBuilder2.withBucket(any())).thenReturn(mockBuilder2);
    when(mockBuilder2.withRegion(any())).thenReturn(mockBuilder2);
    when(mockBuilder2.withUseSystemPropertyProxyValues(any())).thenReturn(mockBuilder2);
    when(mockBuilder2.build()).thenReturn(mockBlobStore);

    providerSupplier
        .when(() -> ProviderSupplier.findProviderBuilder("test3"))
        .thenReturn(mockBuilder2);

    BucketClient testClient =
        BucketClient.builder("test3")
            .withBucket("test-bucket")
            .withRegion("us-east-1")
            .withUseSystemPropertyProxyValues(false)
            .build();

    verify(mockBuilder2, times(1)).withUseSystemPropertyProxyValues(false);
    assertNotNull(testClient);
  }

  @Test
  void testBucketClientBuilderWithUseEnvironmentVariableProxyValues() {
    AbstractBlobStore.Builder mockBuilder2 = mock(AbstractBlobStore.Builder.class);
    when(mockBuilder2.withBucket(any())).thenReturn(mockBuilder2);
    when(mockBuilder2.withRegion(any())).thenReturn(mockBuilder2);
    when(mockBuilder2.withUseEnvironmentVariableProxyValues(any())).thenReturn(mockBuilder2);
    when(mockBuilder2.build()).thenReturn(mockBlobStore);

    providerSupplier
        .when(() -> ProviderSupplier.findProviderBuilder("test4"))
        .thenReturn(mockBuilder2);

    BucketClient testClient =
        BucketClient.builder("test4")
            .withBucket("test-bucket")
            .withRegion("us-east-1")
            .withUseEnvironmentVariableProxyValues(false)
            .build();

    verify(mockBuilder2, times(1)).withUseEnvironmentVariableProxyValues(false);
    assertNotNull(testClient);
  }

  @Test
  void testBucketClientBuilderWithProxyEndpointAndOverrideFlags() {
    AbstractBlobStore.Builder mockBuilder2 = mock(AbstractBlobStore.Builder.class);
    when(mockBuilder2.withBucket(any())).thenReturn(mockBuilder2);
    when(mockBuilder2.withRegion(any())).thenReturn(mockBuilder2);
    when(mockBuilder2.withProxyEndpoint(any())).thenReturn(mockBuilder2);
    when(mockBuilder2.withUseSystemPropertyProxyValues(any())).thenReturn(mockBuilder2);
    when(mockBuilder2.withUseEnvironmentVariableProxyValues(any())).thenReturn(mockBuilder2);
    when(mockBuilder2.build()).thenReturn(mockBlobStore);

    providerSupplier
        .when(() -> ProviderSupplier.findProviderBuilder("test5"))
        .thenReturn(mockBuilder2);

    BucketClient testClient =
        BucketClient.builder("test5")
            .withBucket("test-bucket")
            .withRegion("us-east-1")
            .withProxyEndpoint(URI.create("https://proxy.example.com:443"))
            .withUseSystemPropertyProxyValues(true)
            .withUseEnvironmentVariableProxyValues(false)
            .build();

    verify(mockBuilder2, times(1)).withProxyEndpoint(URI.create("https://proxy.example.com:443"));
    verify(mockBuilder2, times(1)).withUseSystemPropertyProxyValues(true);
    verify(mockBuilder2, times(1)).withUseEnvironmentVariableProxyValues(false);
    assertNotNull(testClient);
  }

  @Test
  void testBucketClientBuilderWithQuotaProjectId() {
    AbstractBlobStore.Builder mockBuilder2 = mock(AbstractBlobStore.Builder.class);
    when(mockBuilder2.withBucket(any())).thenReturn(mockBuilder2);
    when(mockBuilder2.withRegion(any())).thenReturn(mockBuilder2);
    when(mockBuilder2.withQuotaProjectId(any())).thenReturn(mockBuilder2);
    when(mockBuilder2.build()).thenReturn(mockBlobStore);

    providerSupplier
        .when(() -> ProviderSupplier.findProviderBuilder("test6"))
        .thenReturn(mockBuilder2);

    BucketClient testClient =
        BucketClient.builder("test6")
            .withBucket("test-bucket")
            .withRegion("us-east-1")
            .withQuotaProjectId("my-quota-project")
            .build();

    verify(mockBuilder2, times(1)).withQuotaProjectId("my-quota-project");
    assertNotNull(testClient);
  }

  @Test
  void testBucketClientBuilderWithGrpcEnabled() {
    AbstractBlobStore.Builder mockBuilder2 = mock(AbstractBlobStore.Builder.class);
    when(mockBuilder2.withBucket(any())).thenReturn(mockBuilder2);
    when(mockBuilder2.withRegion(any())).thenReturn(mockBuilder2);
    when(mockBuilder2.withGrpcEnabled(any())).thenReturn(mockBuilder2);
    when(mockBuilder2.build()).thenReturn(mockBlobStore);

    providerSupplier
        .when(() -> ProviderSupplier.findProviderBuilder("test7"))
        .thenReturn(mockBuilder2);

    BucketClient testClient =
        BucketClient.builder("test7")
            .withBucket("test-bucket")
            .withRegion("us-east-1")
            .withGrpcEnabled(true)
            .build();

    verify(mockBuilder2, times(1)).withGrpcEnabled(true);
    assertNotNull(testClient);
  }

  @Test
  void testBucketClientBuilderWithSingleRequestUploadEnabled() {
    AbstractBlobStore.Builder mockBuilder2 = mock(AbstractBlobStore.Builder.class);
    when(mockBuilder2.withBucket(any())).thenReturn(mockBuilder2);
    when(mockBuilder2.withRegion(any())).thenReturn(mockBuilder2);
    when(mockBuilder2.withSingleRequestUploadEnabled(any())).thenReturn(mockBuilder2);
    when(mockBuilder2.build()).thenReturn(mockBlobStore);

    providerSupplier
        .when(() -> ProviderSupplier.findProviderBuilder("test-single-request"))
        .thenReturn(mockBuilder2);

    BucketClient testClient =
        BucketClient.builder("test-single-request")
            .withBucket("test-bucket")
            .withRegion("us-east-1")
            .withSingleRequestUploadEnabled(true)
            .build();

    verify(mockBuilder2, times(1)).withSingleRequestUploadEnabled(true);
    assertNotNull(testClient);
  }

  @Test
  void testClose() throws Exception {
    // Test that close() calls blobStore.close()
    client.close();
    verify(mockBlobStore, times(1)).close();
  }

  @Test
  void testClose_WithNullBlobStore() throws Exception {
    // Test that close() handles null blobStore gracefully
    BucketClient clientWithNullStore = new BucketClient(null);
    // Should not throw exception
    clientWithNullStore.close();
  }

  @Test
  void testClose_ThrowsException() throws Exception {
    // Test that close() propagates exceptions from blobStore.close()
    doThrow(new IOException("Close failed")).when(mockBlobStore).close();
    assertThrows(
        IOException.class,
        () -> {
          client.close();
        });
    verify(mockBlobStore, times(1)).close();
  }

  @Test
  void testGetObjectLock() {
    // Given
    ObjectLockInfo expectedLockInfo =
        ObjectLockInfo.builder().mode(RetentionMode.GOVERNANCE).legalHold(true).build();
    doReturn(expectedLockInfo).when(mockBlobStore).getObjectLock("key1", null);

    // When
    ObjectLockInfo result = client.getObjectLock("key1", null);

    // Then
    assertEquals(expectedLockInfo, result);
    verify(mockBlobStore, times(1)).getObjectLock("key1", null);
  }

  @Test
  void testGetObjectLock_ThrowsException() {
    doThrow(RuntimeException.class).when(mockBlobStore).getObjectLock(anyString(), any());
    assertThrows(
        UnAuthorizedException.class,
        () -> {
          client.getObjectLock("key1", null);
        });
    verify(mockBlobStore, times(1)).getObjectLock("key1", null);
  }

  @Test
  void testUpdateObjectRetention() {
    Instant retainUntil = Instant.now().plusSeconds(3600);
    client.updateObjectRetention("key1", null, retainUntil);
    verify(mockBlobStore, times(1)).updateObjectRetention("key1", null, retainUntil);
  }

  @Test
  void testUpdateObjectRetention_ThrowsException() {
    Instant retainUntil = Instant.now().plusSeconds(3600);
    doThrow(RuntimeException.class)
        .when(mockBlobStore)
        .updateObjectRetention(anyString(), any(), any(Instant.class));
    assertThrows(
        UnAuthorizedException.class,
        () -> {
          client.updateObjectRetention("key1", null, retainUntil);
        });
  }

  @Test
  void testUpdateLegalHold() {
    client.updateLegalHold("key1", null, true);
    verify(mockBlobStore, times(1)).updateLegalHold("key1", null, true);
  }

  @Test
  void testUpdateLegalHold_ThrowsException() {
    doThrow(RuntimeException.class)
        .when(mockBlobStore)
        .updateLegalHold(anyString(), any(), anyBoolean());
    assertThrows(
        UnAuthorizedException.class,
        () -> {
          client.updateLegalHold("key1", null, true);
        });
  }
}
