package com.salesforce.multicloudj.blob.ali;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.aliyun.sdk.service.oss2.OSSClient;
import com.aliyun.sdk.service.oss2.OperationOptions;
import com.aliyun.sdk.service.oss2.PresignOptions;
import com.aliyun.sdk.service.oss2.exceptions.OperationException;
import com.aliyun.sdk.service.oss2.exceptions.ServiceException;
import com.aliyun.sdk.service.oss2.models.AbortMultipartUploadRequest;
import com.aliyun.sdk.service.oss2.models.CommonPrefix;
import com.aliyun.sdk.service.oss2.models.CompleteMultipartUploadRequest;
import com.aliyun.sdk.service.oss2.models.CompleteMultipartUploadResult;
import com.aliyun.sdk.service.oss2.models.CompleteMultipartUploadResultXml;
import com.aliyun.sdk.service.oss2.models.CopyObjectRequest;
import com.aliyun.sdk.service.oss2.models.CopyObjectResult;
import com.aliyun.sdk.service.oss2.models.DeleteMultipleObjectsRequest;
import com.aliyun.sdk.service.oss2.models.DeleteMultipleObjectsResult;
import com.aliyun.sdk.service.oss2.models.DeleteObjectRequest;
import com.aliyun.sdk.service.oss2.models.DeleteObjectTaggingRequest;
import com.aliyun.sdk.service.oss2.models.DeletedInfo;
import com.aliyun.sdk.service.oss2.models.GetBucketVersioningRequest;
import com.aliyun.sdk.service.oss2.models.GetBucketVersioningResult;
import com.aliyun.sdk.service.oss2.models.GetObjectLegalHoldResult;
import com.aliyun.sdk.service.oss2.models.GetObjectMetaRequest;
import com.aliyun.sdk.service.oss2.models.GetObjectRequest;
import com.aliyun.sdk.service.oss2.models.GetObjectResult;
import com.aliyun.sdk.service.oss2.models.GetObjectRetentionResult;
import com.aliyun.sdk.service.oss2.models.GetObjectTaggingRequest;
import com.aliyun.sdk.service.oss2.models.GetObjectTaggingResult;
import com.aliyun.sdk.service.oss2.models.HeadObjectRequest;
import com.aliyun.sdk.service.oss2.models.HeadObjectResult;
import com.aliyun.sdk.service.oss2.models.InitiateMultipartUpload;
import com.aliyun.sdk.service.oss2.models.InitiateMultipartUploadRequest;
import com.aliyun.sdk.service.oss2.models.InitiateMultipartUploadResult;
import com.aliyun.sdk.service.oss2.models.LegalHold;
import com.aliyun.sdk.service.oss2.models.ListObjectVersionsRequest;
import com.aliyun.sdk.service.oss2.models.ListObjectVersionsResult;
import com.aliyun.sdk.service.oss2.models.ListObjectsV2Request;
import com.aliyun.sdk.service.oss2.models.ListObjectsV2Result;
import com.aliyun.sdk.service.oss2.models.ListPartsRequest;
import com.aliyun.sdk.service.oss2.models.ListPartsResult;
import com.aliyun.sdk.service.oss2.models.ObjectIdentifier;
import com.aliyun.sdk.service.oss2.models.ObjectLegalHoldStatusType;
import com.aliyun.sdk.service.oss2.models.ObjectRetentionModeType;
import com.aliyun.sdk.service.oss2.models.ObjectSummary;
import com.aliyun.sdk.service.oss2.models.ObjectVersion;
import com.aliyun.sdk.service.oss2.models.Part;
import com.aliyun.sdk.service.oss2.models.PresignResult;
import com.aliyun.sdk.service.oss2.models.PutObjectLegalHoldResult;
import com.aliyun.sdk.service.oss2.models.PutObjectRequest;
import com.aliyun.sdk.service.oss2.models.PutObjectResult;
import com.aliyun.sdk.service.oss2.models.PutObjectRetentionResult;
import com.aliyun.sdk.service.oss2.models.PutObjectTaggingRequest;
import com.aliyun.sdk.service.oss2.models.Retention;
import com.aliyun.sdk.service.oss2.models.Tag;
import com.aliyun.sdk.service.oss2.models.TagSet;
import com.aliyun.sdk.service.oss2.models.Tagging;
import com.aliyun.sdk.service.oss2.models.UploadPartRequest;
import com.aliyun.sdk.service.oss2.models.UploadPartResult;
import com.aliyun.sdk.service.oss2.models.VersioningConfiguration;
import com.aliyun.sdk.service.oss2.paginator.ListObjectVersionsIterable;
import com.salesforce.multicloudj.blob.driver.BlobIdentifier;
import com.salesforce.multicloudj.blob.driver.BlobInfo;
import com.salesforce.multicloudj.blob.driver.BlobMetadata;
import com.salesforce.multicloudj.blob.driver.BucketVersioningConfiguration;
import com.salesforce.multicloudj.blob.driver.BucketVersioningStatus;
import com.salesforce.multicloudj.blob.driver.ByteArray;
import com.salesforce.multicloudj.blob.driver.CopyFromRequest;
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
import com.salesforce.multicloudj.blob.driver.MultipartUploadResponse;
import com.salesforce.multicloudj.blob.driver.ObjectLockConfiguration;
import com.salesforce.multicloudj.blob.driver.ObjectLockInfo;
import com.salesforce.multicloudj.blob.driver.ObjectRetentionConfig;
import com.salesforce.multicloudj.blob.driver.PresignedOperation;
import com.salesforce.multicloudj.blob.driver.PresignedUrlRequest;
import com.salesforce.multicloudj.blob.driver.PresignedUrlResponse;
import com.salesforce.multicloudj.blob.driver.RetentionMode;
import com.salesforce.multicloudj.blob.driver.UploadPartResponse;
import com.salesforce.multicloudj.blob.driver.UploadRequest;
import com.salesforce.multicloudj.blob.driver.UploadResponse;
import com.salesforce.multicloudj.common.ali.AliConstants;
import com.salesforce.multicloudj.common.exceptions.ArchiveInfo;
import com.salesforce.multicloudj.common.exceptions.BatchOperationException;
import com.salesforce.multicloudj.common.exceptions.FailedPreconditionException;
import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.exceptions.ItemFailure;
import com.salesforce.multicloudj.common.exceptions.ResourceAlreadyExistsException;
import com.salesforce.multicloudj.common.exceptions.ResourceNotFoundException;
import com.salesforce.multicloudj.common.exceptions.SubstrateSdkException;
import com.salesforce.multicloudj.common.exceptions.UnAuthorizedException;
import com.salesforce.multicloudj.common.exceptions.UnSupportedOperationException;
import com.salesforce.multicloudj.common.exceptions.UnknownException;
import com.salesforce.multicloudj.common.observability.OperationContext;
import com.salesforce.multicloudj.common.retries.RetryConfig;
import com.salesforce.multicloudj.sts.model.CredentialsOverrider;
import com.salesforce.multicloudj.sts.model.CredentialsType;
import com.salesforce.multicloudj.sts.model.StsCredentials;
import java.io.BufferedWriter;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URI;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Date;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

public class AliBlobStoreTest {

  private OSSClient mockOssClient;
  private AliBlobStore ali;

  @BeforeEach
  void setup() {
    mockOssClient = mock(OSSClient.class);

    StsCredentials creds = new StsCredentials("key-1", "secret-1", "token-1");
    CredentialsOverrider credsOverrider =
        new CredentialsOverrider.Builder(CredentialsType.SESSION)
            .withSessionCredentials(creds)
            .build();
    ali =
        new AliBlobStore.Builder()
            .withClient(mockOssClient)
            .withBucket("bucket-1")
            .withRegion("cn-shanghai")
            .withEndpoint(URI.create("https://test.example.com"))
            .withProxyEndpoint(URI.create("http://proxy.example.com:80"))
            .withCredentialsOverrider(credsOverrider)
            .build();
  }

  @Test
  void testClose() throws Exception {
    ali.close();
    verify(mockOssClient, times(1)).close();
  }

  @Test
  void testProviderId() {
    assertEquals(AliConstants.PROVIDER_ID, ali.getProviderId());
  }

  @Test
  void testExceptionHandling() {
    ServiceException serviceException = mock(ServiceException.class);
    when(serviceException.errorCode()).thenReturn("AccessDenied");
    OperationException operationException = mock(OperationException.class);
    when(operationException.getCause()).thenReturn(serviceException);
    assertInstanceOf(
        UnAuthorizedException.class, ali.mapException(operationException));

    assertInstanceOf(
        UnAuthorizedException.class, ali.mapException(serviceException));

    assertInstanceOf(
        InvalidArgumentException.class, ali.mapException(new IllegalArgumentException("bad arg")));

    assertInstanceOf(
        UnknownException.class, ali.mapException(new IOException("Channel is closed")));

    ServiceException collision = mock(ServiceException.class);
    when(collision.errorCode()).thenReturn("FileAlreadyExists");
    when(collision.statusCode()).thenReturn(409);
    assertInstanceOf(ResourceAlreadyExistsException.class, ali.mapException(collision));
  }

  @Test
  void testMapExceptionFileImmutableIsNonRetryableFailedPrecondition() {
    ServiceException immutable = mock(ServiceException.class);
    when(immutable.errorCode()).thenReturn("FileImmutable");
    when(immutable.statusCode()).thenReturn(409);
    SubstrateSdkException immutableMapped = ali.mapException(immutable);
    assertInstanceOf(FailedPreconditionException.class, immutableMapped);
    assertFalse(immutableMapped.isRetryable());

    ServiceException exists = mock(ServiceException.class);
    when(exists.errorCode()).thenReturn("FileAlreadyExists");
    when(exists.statusCode()).thenReturn(409);
    SubstrateSdkException existsMapped = ali.mapException(exists);
    assertInstanceOf(ResourceAlreadyExistsException.class, existsMapped);
    assertFalse(existsMapped.isRetryable());
  }

  @Test
  void testMapExceptionNoSuchVersionIsNonRetryableResourceNotFound() {
    ServiceException missingVersion = mock(ServiceException.class);
    when(missingVersion.errorCode()).thenReturn("NoSuchVersion");
    when(missingVersion.statusCode()).thenReturn(404);
    SubstrateSdkException mapped = ali.mapException(missingVersion);
    assertInstanceOf(ResourceNotFoundException.class, mapped);
    assertFalse(mapped.isRetryable());
  }

  @Test
  void testDoUploadInputStream() {
    doReturn(buildTestPutObjectResult())
        .when(mockOssClient).putObject(
            any(PutObjectRequest.class), any());
    verifyUploadTestResults(ali.doUpload(getTestUploadRequest(), mock(InputStream.class)));
  }

  @Test
  void testDoUploadByteArray() {
    doReturn(buildTestPutObjectResult())
        .when(mockOssClient).putObject(
            any(PutObjectRequest.class), any());
    verifyUploadTestResults(ali.doUpload(getTestUploadRequest(), new byte[1024]));
  }

  @Test
  void testDoUploadFile() throws IOException {
    doReturn(buildTestPutObjectResult())
        .when(mockOssClient).putObject(
            any(PutObjectRequest.class), any());
    Path path = null;
    try {
      path = Files.createTempFile("tempFile", ".txt");
      try (BufferedWriter writer = Files.newBufferedWriter(path)) {
        writer.write(new char[1024]);
      }
      verifyUploadTestResults(ali.doUpload(getTestUploadRequest(), path.toFile()));
    } finally {
      if (path != null) {
        try {
          Files.deleteIfExists(path);
        } catch (IOException e) {
          Assertions.fail(e);
        }
      }
    }
  }

  @Test
  void testDoUploadPath() throws IOException {
    doReturn(buildTestPutObjectResult())
        .when(mockOssClient).putObject(
            any(PutObjectRequest.class), any());
    Path path = Files.createTempFile("tempFile", ".txt");
    try (BufferedWriter writer = Files.newBufferedWriter(path)) {
      writer.write(new char[1024]);
    }
    verifyUploadTestResults(ali.doUpload(getTestUploadRequest(), path));
  }

  void verifyUploadTestResults(UploadResponse uploadResponse) {

    // Verify the parameters passed into the OSS SDK
    ArgumentCaptor<PutObjectRequest> putObjectRequestCaptor =
        ArgumentCaptor.forClass(PutObjectRequest.class);
    verify(mockOssClient, times(1)).putObject(putObjectRequestCaptor.capture(), any());
    PutObjectRequest actualRequest =
        putObjectRequestCaptor.getValue();
    assertEquals("object-1", actualRequest.key());
    assertEquals("bucket-1", actualRequest.bucket());
    assertEquals("tag-1=tag-value-1", actualRequest.tagging());
    assertEquals("value-1", actualRequest.metadata().get("key-1"));

    // Verify the mapping of the response into the UploadResponse object
    assertEquals("object-1", uploadResponse.getKey());
    assertEquals("version-1", uploadResponse.getVersionId());
    assertEquals("etag", uploadResponse.getETag());
  }

  @Test
  void testDoDownloadOutputStream() {
    Instant now = Instant.now().truncatedTo(ChronoUnit.SECONDS);
    doReturn(buildTestGetObjectResult(now))
        .when(mockOssClient).getObject(
            any(GetObjectRequest.class), any());
    verifyDownloadTestResults(
        ali.doDownload(getTestDownloadRequest(), mock(OutputStream.class)), now);
  }

  @Test
  void testDoDownloadInputStream() {
    Instant now = Instant.now().truncatedTo(ChronoUnit.SECONDS);
    doReturn(buildTestGetObjectResult(now))
        .when(mockOssClient).getObject(
            any(GetObjectRequest.class), any());
    verifyDownloadTestResults(ali.doDownload(getTestDownloadRequest()), now);
  }

  @Test
  void testDoDownloadByteArrayWrapper() {
    Instant now = Instant.now().truncatedTo(ChronoUnit.SECONDS);
    doReturn(buildTestGetObjectResult(now))
        .when(mockOssClient).getObject(
            any(GetObjectRequest.class), any());
    ByteArray byteArray = new ByteArray();
    verifyDownloadTestResults(ali.doDownload(getTestDownloadRequest(), byteArray), now);
    assertEquals("downloadedData", new String(byteArray.getBytes()));
  }

  @Test
  void testDoDownloadFile() {
    Instant now = Instant.now().truncatedTo(ChronoUnit.SECONDS);
    doReturn(buildTestGetObjectResult(now))
        .when(mockOssClient).getObject(
            any(GetObjectRequest.class), any());
    Path path = Path.of("tempFile.txt");
    try {
      Files.deleteIfExists(path);
      verifyDownloadTestResults(ali.doDownload(getTestDownloadRequest(), path.toFile()), now);
    } catch (IOException e) {
      Assertions.fail(e);
    } finally {
      try {
        Files.deleteIfExists(path);
      } catch (IOException e) {
        Assertions.fail(e);
      }
    }
  }

  @Test
  void testDoDownloadPath() {
    Instant now = Instant.now().truncatedTo(ChronoUnit.SECONDS);
    doReturn(buildTestGetObjectResult(now))
        .when(mockOssClient).getObject(
            any(GetObjectRequest.class), any());
    Path path = Path.of("tempPath.txt");
    try {
      Files.deleteIfExists(path);
      verifyDownloadTestResults(ali.doDownload(getTestDownloadRequest(), path), now);
    } catch (IOException e) {
      Assertions.fail(e);
    } finally {
      try {
        Files.deleteIfExists(path);
      } catch (IOException e) {
        Assertions.fail(e);
      }
    }
  }

  @Test
  void testDoDownloadByteArray_exactContentLength() {
    String content = "downloadedData";
    doReturn(buildByteArrayGetObjectResult(content, content.length()))
        .when(mockOssClient).getObject(any(GetObjectRequest.class), any());

    ByteArray byteArray = new ByteArray();
    ali.doDownload(getTestDownloadRequestNoRange(), byteArray);

    assertEquals(content.length(), byteArray.getBytes().length);
    assertEquals(content, new String(byteArray.getBytes(), StandardCharsets.UTF_8));
  }

  @Test
  void testDoDownloadByteArray_contentLengthLargerThanStream_trimsToActualBytes() {
    String content = "downloadedData";
    // Reported length intentionally larger than the actual stream; result must be trimmed.
    doReturn(buildByteArrayGetObjectResult(content, 100L))
        .when(mockOssClient).getObject(any(GetObjectRequest.class), any());

    ByteArray byteArray = new ByteArray();
    ali.doDownload(getTestDownloadRequestNoRange(), byteArray);

    assertEquals(content.length(), byteArray.getBytes().length);
    assertEquals(content, new String(byteArray.getBytes(), StandardCharsets.UTF_8));
  }

  @Test
  void testDoDownloadByteArray_zeroContentLength_drainsEntireStream() {
    String content = "downloadedData";
    // A zero content length (e.g. a missing Content-Length header) must fall back to draining the
    // full stream rather than returning an empty array.
    doReturn(buildByteArrayGetObjectResult(content, 0L))
        .when(mockOssClient).getObject(any(GetObjectRequest.class), any());

    ByteArray byteArray = new ByteArray();
    ali.doDownload(getTestDownloadRequestNoRange(), byteArray);

    assertEquals(content, new String(byteArray.getBytes(), StandardCharsets.UTF_8));
  }

  @Test
  void testDoDownloadByteArray_nullContentLength_drainsEntireStream() {
    String content = "downloadedData";
    // A null content length (e.g. the SDK omits it) must fall back to draining the full stream.
    GetObjectResult result = buildByteArrayGetObjectResult(content, 0L);
    doReturn(null).when(result).contentLength();
    doReturn(result).when(mockOssClient).getObject(any(GetObjectRequest.class), any());

    ByteArray byteArray = new ByteArray();
    ali.doDownload(getTestDownloadRequestNoRange(), byteArray);

    assertEquals(content, new String(byteArray.getBytes(), StandardCharsets.UTF_8));
  }

  @Test
  void testDoDownloadByteArray_emptyObject() {
    doReturn(buildByteArrayGetObjectResult("", 0L))
        .when(mockOssClient).getObject(any(GetObjectRequest.class), any());

    ByteArray byteArray = new ByteArray();
    ali.doDownload(getTestDownloadRequestNoRange(), byteArray);

    assertEquals(0, byteArray.getBytes().length);
  }

  @Test
  void testDoDownloadByteArray_contentLengthSmallerThanStream_throws() {
    String content = "muchLongerThanReported";
    // Reported length (5) under-reports the actual 22-byte stream: the read must NOT silently
    // truncate the payload, it must fail loudly instead.
    doReturn(buildByteArrayGetObjectResult(content, 5L))
        .when(mockOssClient).getObject(any(GetObjectRequest.class), any());

    ByteArray byteArray = new ByteArray();
    assertThrows(
        RuntimeException.class,
        () -> ali.doDownload(getTestDownloadRequestNoRange(), byteArray));
  }

  void verifyDownloadTestResults(DownloadResponse response, Instant now) {

    // Verify the parameters passed into the OSS SDK
    ArgumentCaptor<GetObjectRequest> getObjectRequestCaptor =
        ArgumentCaptor.forClass(GetObjectRequest.class);
    verify(mockOssClient, times(1)).getObject(getObjectRequestCaptor.capture(), any());
    GetObjectRequest actualGetObjectRequest =
        getObjectRequestCaptor.getValue();
    assertEquals("object-1", actualGetObjectRequest.key());
    assertEquals("bucket-1", actualGetObjectRequest.bucket());
    assertEquals("version-1", actualGetObjectRequest.versionId());
    assertEquals("bytes=10-110", actualGetObjectRequest.range());

    // Verify the response data is properly mapped into the DownloadResponse object
    assertEquals("object-1", response.getKey());
    assertEquals("object-1", response.getMetadata().getKey());
    assertEquals("version-1", response.getMetadata().getVersionId());
    assertEquals("etag1", response.getMetadata().getETag());
    assertEquals(Date.from(now), Date.from(response.getMetadata().getLastModified()));
    assertEquals(Map.of("key1", "value1", "key2", "value2"), response.getMetadata().getMetadata());
    assertEquals(100, response.getMetadata().getObjectSize());
  }

  @Test
  void testDoDelete() {
    ali.doDelete("object-1", "version-1");

    ArgumentCaptor<DeleteObjectRequest> captor =
        ArgumentCaptor.forClass(DeleteObjectRequest.class);
    verify(mockOssClient, times(1)).deleteObject(captor.capture(),
        any(OperationOptions.class));
    DeleteObjectRequest actual = captor.getValue();
    assertEquals("bucket-1", actual.bucket());
    assertEquals("object-1", actual.key());
    assertEquals("version-1", actual.versionId());

    ali.doDelete("object-1", null);
    verify(mockOssClient, times(2)).deleteObject(captor.capture(),
        any(OperationOptions.class));
    actual = captor.getValue();
    assertEquals("bucket-1", actual.bucket());
    assertEquals("object-1", actual.key());
    assertNull(actual.versionId());
  }

  @Test
  void testDoBulkDelete() {
    List<BlobIdentifier> objects =
        List.of(
            new BlobIdentifier("object-1", "version-1"),
            new BlobIdentifier("object-2", null),
            new BlobIdentifier("object-3", "version-3"),
            new BlobIdentifier("object-4", null));
    stubDeleteMultipleObjectsConfirmingAll();
    ali.doDelete(objects);

    ArgumentCaptor<DeleteMultipleObjectsRequest> captor =
        ArgumentCaptor.forClass(
            DeleteMultipleObjectsRequest.class);
    verify(mockOssClient, times(1)).deleteMultipleObjects(captor.capture(),
        any(OperationOptions.class));
    DeleteMultipleObjectsRequest actual = captor.getValue();
    assertEquals("bucket-1", actual.bucket());
    assertFalse(actual.delete().quiet());
    List<ObjectIdentifier> ids = actual.delete().objects();
    assertEquals(4, ids.size());
    assertEquals("object-1", ids.get(0).key());
    assertEquals("version-1", ids.get(0).versionId());
    assertEquals("object-2", ids.get(1).key());
    assertNull(ids.get(1).versionId());
    assertEquals("object-3", ids.get(2).key());
    assertEquals("version-3", ids.get(2).versionId());
    assertEquals("object-4", ids.get(3).key());
    assertNull(ids.get(3).versionId());

    // Test edge cases
    ali.doDelete(List.of(new BlobIdentifier("object-1", "version-1")));
    ali.doDelete(List.of(new BlobIdentifier("object-1", null)));

    // Empty list should not call deleteMultipleObjects
    ali.doDelete(List.of());
    verify(mockOssClient, times(3)).deleteMultipleObjects(
        any(DeleteMultipleObjectsRequest.class),
        any(OperationOptions.class));
  }

  private void stubDeleteMultipleObjectsConfirmingAll() {
    when(mockOssClient.deleteMultipleObjects(
            any(DeleteMultipleObjectsRequest.class), any(OperationOptions.class)))
        .thenAnswer(
            invocation -> {
              DeleteMultipleObjectsRequest request = invocation.getArgument(0);
              return deleteResult(
                  request.delete().objects().stream()
                      .map(id -> deletedInfo(id.key(), id.versionId()))
                      .collect(Collectors.toList()));
            });
  }

  private void stubDeleteMultipleObjects(DeletedInfo... deleted) {
    DeleteMultipleObjectsResult result = deleteResult(List.of(deleted));
    when(mockOssClient.deleteMultipleObjects(
            any(DeleteMultipleObjectsRequest.class), any(OperationOptions.class)))
        .thenReturn(result);
  }

  private static DeletedInfo deletedInfo(String key, String versionId) {
    return DeletedInfo.newBuilder().key(key).versionId(versionId).build();
  }

  private static DeleteMultipleObjectsResult deleteResult(List<DeletedInfo> deleted) {
    DeleteMultipleObjectsResult result = mock(DeleteMultipleObjectsResult.class);
    doReturn(deleted).when(result).deletedObjects();
    return result;
  }

  @Test
  void testDoBulkDelete_allConfirmedDoesNotThrow() {
    stubDeleteMultipleObjects(deletedInfo("a", null), deletedInfo("b", "v1"));

    assertDoesNotThrow(
        () -> ali.doDelete(List.of(new BlobIdentifier("a", null), new BlobIdentifier("b", "v1"))));
  }

  @Test
  void testDoBulkDelete_partialFailureThrowsBatchOperationException() {
    stubDeleteMultipleObjects(deletedInfo("ok", null), deletedInfo("ok2", "v2"));

    BatchOperationException e =
        assertThrows(
            BatchOperationException.class,
            () ->
                ali.doDelete(
                    List.of(
                        new BlobIdentifier("ok", null),
                        new BlobIdentifier("held", "v1"),
                        new BlobIdentifier("ok2", "v2"),
                        new BlobIdentifier("denied", null))));

    List<ItemFailure> failures = e.getFailures();
    assertEquals(2, failures.size());
    assertEquals("held", failures.get(0).getItemId());
    assertEquals(
        Map.of(BlobIdentifier.VERSION_ID_ATTRIBUTE, "v1"), failures.get(0).getAttributes());
    assertEquals("denied", failures.get(1).getItemId());
    assertTrue(failures.get(1).getAttributes().isEmpty());
  }

  @Test
  void testDoBulkDelete_noneConfirmedFailsEveryItem() {
    stubDeleteMultipleObjects();

    BatchOperationException e =
        assertThrows(
            BatchOperationException.class,
            () ->
                ali.doDelete(
                    List.of(new BlobIdentifier("a", null), new BlobIdentifier("b", null))));

    assertEquals(2, e.getFailures().size());
  }

  @Test
  void testDoBulkDelete_nullResultFailsEveryItem() {
    when(mockOssClient.deleteMultipleObjects(
            any(DeleteMultipleObjectsRequest.class), any(OperationOptions.class)))
        .thenReturn(null);

    BatchOperationException e =
        assertThrows(
            BatchOperationException.class,
            () -> ali.doDelete(List.of(new BlobIdentifier("a", null))));

    assertEquals(1, e.getFailures().size());
  }

  @Test
  void testDoBulkDelete_duplicateIdentitiesReportOneFailure() {
    stubDeleteMultipleObjects();

    BatchOperationException e =
        assertThrows(
            BatchOperationException.class,
            () ->
                ali.doDelete(
                    List.of(new BlobIdentifier("a", "v1"), new BlobIdentifier("a", "v1"))));

    assertEquals(1, e.getFailures().size());
  }

  @Test
  void testDoBulkDelete_requestLevelFailurePropagatesUnchanged() {
    ServiceException failure = mock(ServiceException.class);
    when(mockOssClient.deleteMultipleObjects(
            any(DeleteMultipleObjectsRequest.class), any(OperationOptions.class)))
        .thenThrow(failure);

    ServiceException thrown =
        assertThrows(
            ServiceException.class,
            () -> ali.doDelete(List.of(new BlobIdentifier("a", "bogus"))));

    assertSame(failure, thrown);
  }

  @Test
  void testDoCopy() {
    Instant now = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.SECONDS);
    String lastModifiedRfc =
        java.time.ZonedDateTime.ofInstant(now, java.time.ZoneOffset.UTC)
            .format(java.time.format.DateTimeFormatter.RFC_1123_DATE_TIME);

    CopyObjectResult mockCopyResult =
        mock(CopyObjectResult.class);
    when(mockCopyResult.versionId()).thenReturn("copyVersion-1");
    when(mockCopyResult.eTag()).thenReturn("\"eTag-1\"");
    when(mockCopyResult.lastModified()).thenReturn(null);
    when(mockOssClient.copyObject(
        any(CopyObjectRequest.class),
        any(OperationOptions.class)))
        .thenReturn(mockCopyResult);

    HeadObjectResult mockHeadResult =
        mock(HeadObjectResult.class);
    when(mockHeadResult.lastModified()).thenReturn(lastModifiedRfc);
    when(mockOssClient.headObject(
        any(HeadObjectRequest.class),
        any(OperationOptions.class)))
        .thenReturn(mockHeadResult);

    CopyRequest copyRequest =
        CopyRequest.builder()
            .srcKey("src-object-1")
            .srcVersionId("version-1")
            .destBucket("dest-bucket-1")
            .destKey("dest-object-1")
            .build();

    CopyResponse copyResponse = ali.doCopy(copyRequest);

    assertEquals("dest-object-1", copyResponse.getKey());
    assertEquals("copyVersion-1", copyResponse.getVersionId());
    assertEquals("eTag-1", copyResponse.getETag());
    assertEquals(now, copyResponse.getLastModified());

    ArgumentCaptor<CopyObjectRequest> captor =
        ArgumentCaptor.forClass(CopyObjectRequest.class);
    verify(mockOssClient, times(1)).copyObject(captor.capture(), any());
    CopyObjectRequest actual = captor.getValue();
    assertEquals("bucket-1", actual.sourceBucket());
    assertEquals("src-object-1", actual.sourceKey());
    assertEquals("version-1", actual.sourceVersionId());
    assertEquals("dest-bucket-1", actual.bucket());
    assertEquals("dest-object-1", actual.key());
  }

  @Test
  void testDoCopyFrom() {
    Instant now = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.SECONDS);
    String lastModifiedRfc =
        java.time.ZonedDateTime.ofInstant(now, java.time.ZoneOffset.UTC)
            .format(java.time.format.DateTimeFormatter.RFC_1123_DATE_TIME);

    CopyObjectResult mockCopyResult =
        mock(CopyObjectResult.class);
    when(mockCopyResult.versionId()).thenReturn("copyVersion-1");
    when(mockCopyResult.eTag()).thenReturn("\"eTag-1\"");
    when(mockCopyResult.lastModified()).thenReturn(null);
    when(mockOssClient.copyObject(
        any(CopyObjectRequest.class),
        any(OperationOptions.class)))
        .thenReturn(mockCopyResult);

    HeadObjectResult mockHeadResult =
        mock(HeadObjectResult.class);
    when(mockHeadResult.lastModified()).thenReturn(lastModifiedRfc);
    when(mockOssClient.headObject(
        any(HeadObjectRequest.class),
        any(OperationOptions.class)))
        .thenReturn(mockHeadResult);

    CopyFromRequest copyFromRequest =
        CopyFromRequest.builder()
            .srcBucket("src-bucket-1")
            .srcKey("src-object-1")
            .srcVersionId("version-1")
            .destKey("dest-object-1")
            .build();

    CopyResponse copyResponse = ali.doCopyFrom(copyFromRequest);

    assertEquals("dest-object-1", copyResponse.getKey());
    assertEquals("copyVersion-1", copyResponse.getVersionId());
    assertEquals("eTag-1", copyResponse.getETag());
    assertEquals(now, copyResponse.getLastModified());

    ArgumentCaptor<CopyObjectRequest> captor =
        ArgumentCaptor.forClass(CopyObjectRequest.class);
    verify(mockOssClient, times(1)).copyObject(captor.capture(), any());
    CopyObjectRequest actual = captor.getValue();
    assertEquals("src-bucket-1", actual.sourceBucket());
    assertEquals("src-object-1", actual.sourceKey());
    assertEquals("version-1", actual.sourceVersionId());
    assertEquals("bucket-1", actual.bucket());
    assertEquals("dest-object-1", actual.key());
  }

  @Test
  void testDoGetMetadata() {
    Map<String, String> metadataMap = Map.of("key1", "value1", "key2", "value2");
    HeadObjectResult mockResult = mock(HeadObjectResult.class);
    when(mockResult.versionId()).thenReturn("v1");
    when(mockResult.eTag()).thenReturn("etag");
    when(mockResult.contentLength()).thenReturn(1024L);
    when(mockResult.metadata()).thenReturn(metadataMap);
    when(mockResult.lastModified()).thenReturn("Sun, 18 May 2025 12:00:00 GMT");
    when(mockResult.contentType()).thenReturn("application/octet-stream");
    when(mockOssClient.headObject(any(HeadObjectRequest.class), any())).thenReturn(mockResult);

    BlobMetadata metadata = ali.doGetMetadata("object-1", "v1");

    ArgumentCaptor<HeadObjectRequest> requestCaptor =
        ArgumentCaptor.forClass(HeadObjectRequest.class);
    verify(mockOssClient, times(1)).headObject(requestCaptor.capture(), any());

    HeadObjectRequest capturedRequest = requestCaptor.getValue();
    assertEquals("bucket-1", capturedRequest.bucket());
    assertEquals("object-1", capturedRequest.key());
    assertEquals("v1", capturedRequest.versionId());

    assertEquals("object-1", metadata.getKey());
    assertEquals("v1", metadata.getVersionId());
    assertEquals("etag", metadata.getETag());
    assertEquals(1024L, metadata.getObjectSize());
    assertEquals(metadataMap, metadata.getMetadata());
    assertNotNull(metadata.getLastModified());
    assertEquals("application/octet-stream", metadata.getContentType());
  }

  @Test
  void testDoListEmpty() {
    ListBlobsRequest request = new ListBlobsRequest.Builder().build();
    ListObjectsV2Result mockResult =
        mock(ListObjectsV2Result.class);
    when(mockOssClient.listObjectsV2(
        any(ListObjectsV2Request.class),
        any(OperationOptions.class))).thenReturn(mockResult);
    when(mockResult.contents()).thenReturn(List.of());
    when(mockResult.nextContinuationToken()).thenReturn(null);

    Iterator<BlobInfo> iterator = ali.doList(request);
    assertThrows(
        NoSuchElementException.class,
        () -> {
          iterator.next();
        });
  }

  @Test
  void testDoList() {
    ListBlobsRequest request =
        new ListBlobsRequest.Builder().withPrefix("abc").withDelimiter("/").build();
    ListObjectsV2Result mockResult =
        mock(ListObjectsV2Result.class);
    when(mockOssClient.listObjectsV2(
        any(ListObjectsV2Request.class),
        any(OperationOptions.class))).thenReturn(mockResult);
    List<ObjectSummary> list = getObjectSummaryList();
    when(mockResult.contents()).thenReturn(list);
    when(mockResult.nextContinuationToken()).thenReturn(null);

    Iterator<BlobInfo> iterator = ali.doList(request);
    assertNotNull(iterator);

    int count = 1;
    while (iterator.hasNext()) {
      BlobInfo blobInfo = iterator.next();
      int current = count++;
      assertEquals("key-" + current, blobInfo.getKey());
      assertEquals(current, blobInfo.getObjectSize());
      assertEquals(
          BASE_LAST_MODIFIED.plusSeconds(current), blobInfo.getLastModified(),
          "doList should propagate the OSS ObjectSummary lastModified timestamp");
    }
  }

  @Test
  void testDoList_IncludesMarkedCommonPrefixesWhenRequested() {
    ListBlobsRequest request =
        ListBlobsRequest.builder()
            .withPrefix("base/")
            .withDelimiter("/")
            .withIncludeCommonPrefixes(true)
            .build();
    ObjectSummary object = ObjectSummary.newBuilder().key("base/root.txt").size(4L).build();
    ListObjectsV2Result mockResult = mock(ListObjectsV2Result.class);
    when(mockOssClient.listObjectsV2(
            any(ListObjectsV2Request.class), any(OperationOptions.class)))
        .thenReturn(mockResult);
    when(mockResult.contents()).thenReturn(List.of(object));
    when(mockResult.commonPrefixes())
        .thenReturn(List.of(CommonPrefix.newBuilder().prefix("base/directory/").build()));
    when(mockResult.nextContinuationToken()).thenReturn(null);

    Iterator<BlobInfo> iterator = ali.doList(request);
    List<BlobInfo> entries = new ArrayList<>();
    iterator.forEachRemaining(entries::add);

    assertEquals(2, entries.size());
    assertEquals(
        Map.of("base/directory/", true, "base/root.txt", false),
        entries.stream()
            .collect(Collectors.toMap(BlobInfo::getKey, BlobInfo::isCommonPrefix)));
  }

  @Test
  void testDoList_SkipsEmptyIntermediatePage() {
    ObjectSummary firstObject = ObjectSummary.newBuilder().key("first.txt").size(1L).build();
    ObjectSummary lastObject = ObjectSummary.newBuilder().key("last.txt").size(1L).build();
    ListObjectsV2Result firstPage = mock(ListObjectsV2Result.class);
    ListObjectsV2Result emptyIntermediatePage = mock(ListObjectsV2Result.class);
    ListObjectsV2Result lastPage = mock(ListObjectsV2Result.class);
    when(firstPage.contents()).thenReturn(List.of(firstObject));
    when(firstPage.nextContinuationToken()).thenReturn("page-2");
    when(emptyIntermediatePage.contents()).thenReturn(List.of());
    when(emptyIntermediatePage.nextContinuationToken()).thenReturn("page-3");
    when(lastPage.contents()).thenReturn(List.of(lastObject));
    when(lastPage.nextContinuationToken()).thenReturn(null);
    when(mockOssClient.listObjectsV2(
            any(ListObjectsV2Request.class), any(OperationOptions.class)))
        .thenReturn(firstPage, emptyIntermediatePage, lastPage);

    Iterator<BlobInfo> iterator =
        ali.doList(ListBlobsRequest.builder().withDelimiter("/").build());
    List<BlobInfo> entries = new ArrayList<>();
    iterator.forEachRemaining(entries::add);

    assertEquals(
        List.of("first.txt", "last.txt"),
        entries.stream().map(BlobInfo::getKey).toList());
    assertFalse(iterator.hasNext());
  }

  @Test
  void testDoList_IncludesCommonPrefixesAcrossPages() {
    ObjectSummary firstObject = ObjectSummary.newBuilder().key("b.txt").size(1L).build();
    ObjectSummary lastObject = ObjectSummary.newBuilder().key("d.txt").size(1L).build();
    ListObjectsV2Result firstPage = mock(ListObjectsV2Result.class);
    ListObjectsV2Result lastPage = mock(ListObjectsV2Result.class);
    when(firstPage.contents()).thenReturn(List.of(firstObject));
    when(firstPage.commonPrefixes())
        .thenReturn(List.of(CommonPrefix.newBuilder().prefix("a/").build()));
    when(firstPage.nextContinuationToken()).thenReturn("page-2");
    when(lastPage.contents()).thenReturn(List.of(lastObject));
    when(lastPage.commonPrefixes())
        .thenReturn(List.of(CommonPrefix.newBuilder().prefix("c/").build()));
    when(lastPage.nextContinuationToken()).thenReturn(null);
    when(mockOssClient.listObjectsV2(
            any(ListObjectsV2Request.class), any(OperationOptions.class)))
        .thenReturn(firstPage, lastPage);

    Iterator<BlobInfo> iterator =
        ali.doList(
            ListBlobsRequest.builder()
                .withDelimiter("/")
                .withIncludeCommonPrefixes(true)
                .build());
    List<BlobInfo> entries = new ArrayList<>();
    iterator.forEachRemaining(entries::add);

    assertEquals(
        Map.of("a/", true, "b.txt", false, "c/", true, "d.txt", false),
        entries.stream()
            .collect(Collectors.toMap(BlobInfo::getKey, BlobInfo::isCommonPrefix)));
  }

  // Base instant for deterministic lastModified values in the object-summary fixtures;
  // each summary i gets BASE_LAST_MODIFIED + i seconds so tests can assert exact timestamps.
  private static final java.time.Instant BASE_LAST_MODIFIED =
      java.time.Instant.parse("2026-01-01T00:00:00Z");

  private List<ObjectSummary> getObjectSummaryList() {
    List<ObjectSummary> list = new ArrayList<>();
    IntStream.range(1, 100)
        .forEach(
            (i) -> {
              ObjectSummary summary =
                  ObjectSummary.newBuilder()
                      .key("key-" + i)
                      .size((long) i)
                      .lastModified(BASE_LAST_MODIFIED.plusSeconds(i))
                      .build();
              list.add(summary);
            });
    return list;
  }

  @Test
  void testDoListPage() {
    ListBlobsPageRequest request =
        ListBlobsPageRequest.builder()
            .withPrefix("abc")
            .withDelimiter("/")
            .withPaginationToken("next-token")
            .withMaxResults(50)
            .build();

    ListObjectsV2Result mockResult =
        mock(ListObjectsV2Result.class);
    when(mockOssClient.listObjectsV2(
        any(ListObjectsV2Request.class),
        any(OperationOptions.class))).thenReturn(mockResult);
    List<ObjectSummary> list = getObjectSummaryList();
    when(mockResult.contents()).thenReturn(list);
    when(mockResult.commonPrefixes()).thenReturn(List.of());
    when(mockResult.isTruncated()).thenReturn(true);
    when(mockResult.nextContinuationToken()).thenReturn("next-page-token");

    ListBlobsPageResponse response = ali.listPage(request);

    // Verify the request is mapped to the SDK
    ArgumentCaptor<ListObjectsV2Request> requestCaptor =
        ArgumentCaptor.forClass(ListObjectsV2Request.class);
    verify(mockOssClient, times(1)).listObjectsV2(requestCaptor.capture(),
        any(OperationOptions.class));
    ListObjectsV2Request actualRequest =
        requestCaptor.getValue();
    assertEquals("bucket-1", actualRequest.bucket());
    assertEquals("abc", actualRequest.prefix());
    assertEquals("/", actualRequest.delimiter());
    assertEquals("next-token", actualRequest.continuationToken());
    assertEquals(50L, actualRequest.maxKeys());

    // Verify the response is mapped back properly
    assertNotNull(response);
    assertEquals(99, response.getBlobs().size());
    assertEquals(List.of(), response.getCommonPrefixes());
    assertEquals(true, response.isTruncated());
    assertEquals("next-page-token", response.getNextPageToken());

    // Verify first and last blob
    assertEquals("key-1", response.getBlobs().get(0).getKey());
    assertEquals(1, response.getBlobs().get(0).getObjectSize());
    assertEquals(BASE_LAST_MODIFIED.plusSeconds(1), response.getBlobs().get(0).getLastModified());
    assertEquals("key-99", response.getBlobs().get(98).getKey());
    assertEquals(99, response.getBlobs().get(98).getObjectSize());
    assertEquals(BASE_LAST_MODIFIED.plusSeconds(99), response.getBlobs().get(98).getLastModified());
  }

  @Test
  void testDoListPageEmpty() {
    ListBlobsPageRequest request = ListBlobsPageRequest.builder().build();
    ListObjectsV2Result mockResult =
        mock(ListObjectsV2Result.class);
    when(mockOssClient.listObjectsV2(
        any(ListObjectsV2Request.class),
        any(OperationOptions.class))).thenReturn(mockResult);
    when(mockResult.contents()).thenReturn(List.of());
    when(mockResult.commonPrefixes()).thenReturn(List.of());
    when(mockResult.isTruncated()).thenReturn(false);
    when(mockResult.nextContinuationToken()).thenReturn(null);

    ListBlobsPageResponse response = ali.listPage(request);

    assertNotNull(response);
    assertEquals(0, response.getBlobs().size());
    assertEquals(List.of(), response.getCommonPrefixes());
    assertEquals(false, response.isTruncated());
    assertNull(response.getNextPageToken());
  }

  @Test
  void testDoListPage_WithCommonPrefixes() {
    ListBlobsPageRequest request =
        ListBlobsPageRequest.builder().withDelimiter("/").build();

    ListObjectsV2Result mockResult =
        mock(ListObjectsV2Result.class);
    when(mockOssClient.listObjectsV2(
        any(ListObjectsV2Request.class),
        any(OperationOptions.class))).thenReturn(mockResult);
    when(mockResult.contents()).thenReturn(List.of());
    when(mockResult.commonPrefixes()).thenReturn(List.of(
        CommonPrefix.newBuilder().prefix("dir1/").build(),
        CommonPrefix.newBuilder().prefix("dir2/").build()));
    when(mockResult.isTruncated()).thenReturn(false);
    when(mockResult.nextContinuationToken()).thenReturn(null);

    ListBlobsPageResponse response = ali.listPage(request);

    assertNotNull(response);
    assertEquals(0, response.getBlobs().size());
    assertEquals(List.of("dir1/", "dir2/"), response.getCommonPrefixes());
    assertFalse(response.isTruncated());
  }

  @Test
  void testDoListPage_WithBothBlobsAndPrefixes() {
    ListBlobsPageRequest request =
        ListBlobsPageRequest.builder().withDelimiter("/").build();

    ObjectSummary summary =
        ObjectSummary.newBuilder()
            .key("root.txt")
            .size(100L)
            .build();

    ListObjectsV2Result mockResult =
        mock(ListObjectsV2Result.class);
    when(mockOssClient.listObjectsV2(
        any(ListObjectsV2Request.class),
        any(OperationOptions.class))).thenReturn(mockResult);
    when(mockResult.contents()).thenReturn(List.of(summary));
    when(mockResult.commonPrefixes()).thenReturn(List.of(
        CommonPrefix.newBuilder().prefix("dir1/").build()));
    when(mockResult.isTruncated()).thenReturn(false);
    when(mockResult.nextContinuationToken()).thenReturn(null);

    ListBlobsPageResponse response = ali.listPage(request);

    assertNotNull(response);
    assertEquals(1, response.getBlobs().size());
    assertEquals("root.txt", response.getBlobs().get(0).getKey());
    assertEquals(List.of("dir1/"), response.getCommonPrefixes());
  }

  @Test
  void testDoListPage_WithOnlyPrefixes() {
    ListBlobsPageRequest request =
        ListBlobsPageRequest.builder().withDelimiter("/").withMaxResults(5).build();

    ListObjectsV2Result mockResult =
        mock(ListObjectsV2Result.class);
    when(mockOssClient.listObjectsV2(
        any(ListObjectsV2Request.class),
        any(OperationOptions.class))).thenReturn(mockResult);
    when(mockResult.contents()).thenReturn(List.of());
    when(mockResult.commonPrefixes()).thenReturn(List.of(
        CommonPrefix.newBuilder().prefix("a/").build(),
        CommonPrefix.newBuilder().prefix("b/").build(),
        CommonPrefix.newBuilder().prefix("c/").build()));
    when(mockResult.isTruncated()).thenReturn(false);
    when(mockResult.nextContinuationToken()).thenReturn(null);

    ListBlobsPageResponse response = ali.listPage(request);

    assertNotNull(response);
    assertEquals(0, response.getBlobs().size());
    assertEquals(List.of("a/", "b/", "c/"), response.getCommonPrefixes());
    assertFalse(response.isTruncated());
  }

  @Test
  void testDoListPage_NullCommonPrefixes() {
    ListBlobsPageRequest request =
        ListBlobsPageRequest.builder().withDelimiter("/").build();

    ObjectSummary summary =
        ObjectSummary.newBuilder()
            .key("file.txt")
            .size(50L)
            .build();

    ListObjectsV2Result mockResult =
        mock(ListObjectsV2Result.class);
    when(mockOssClient.listObjectsV2(
        any(ListObjectsV2Request.class),
        any(OperationOptions.class))).thenReturn(mockResult);
    when(mockResult.contents()).thenReturn(List.of(summary));
    when(mockResult.commonPrefixes()).thenReturn(null);
    when(mockResult.isTruncated()).thenReturn(false);
    when(mockResult.nextContinuationToken()).thenReturn(null);

    ListBlobsPageResponse response = ali.listPage(request);

    assertNotNull(response);
    assertEquals(1, response.getBlobs().size());
    assertEquals(List.of(), response.getCommonPrefixes());
  }

  @Test
  void testDoInitiateMultipartUpload() {
    InitiateMultipartUploadResult mockResult =
        mock(InitiateMultipartUploadResult.class);
    InitiateMultipartUpload mockUpload =
        mock(InitiateMultipartUpload.class);
    when(mockResult.initiateMultipartUpload()).thenReturn(mockUpload);
    when(mockUpload.bucket()).thenReturn("bucket-1");
    when(mockUpload.key()).thenReturn("object-1");
    when(mockUpload.uploadId()).thenReturn("mpu-id");
    when(mockOssClient.initiateMultipartUpload(
        any(InitiateMultipartUploadRequest.class),
        any(OperationOptions.class))).thenReturn(mockResult);
    Map<String, String> metadata = Map.of("key-1", "value-1");
    MultipartUploadRequest request =
        new MultipartUploadRequest.Builder().withKey("object-1").withMetadata(metadata).build();

    ali.initiateMultipartUpload(request);

    ArgumentCaptor<InitiateMultipartUploadRequest> captor =
        ArgumentCaptor.forClass(
            InitiateMultipartUploadRequest.class);
    verify(mockOssClient, times(1)).initiateMultipartUpload(captor.capture(),
        any(OperationOptions.class));
    InitiateMultipartUploadRequest actualRequest =
        captor.getValue();
    assertEquals("object-1", actualRequest.key());
    assertEquals("bucket-1", actualRequest.bucket());
    assertEquals(metadata, actualRequest.metadata());
  }

  @Test
  void testDoInitiateMultipartUpload_withOperationContext_stampsMetadata() {
    InitiateMultipartUploadResult mockResult = mock(InitiateMultipartUploadResult.class);
    InitiateMultipartUpload mockUpload = mock(InitiateMultipartUpload.class);
    when(mockResult.initiateMultipartUpload()).thenReturn(mockUpload);
    when(mockUpload.bucket()).thenReturn("bucket-1");
    when(mockUpload.key()).thenReturn("object-1");
    when(mockUpload.uploadId()).thenReturn("mpu-id");
    when(mockOssClient.initiateMultipartUpload(
        any(InitiateMultipartUploadRequest.class),
        any(OperationOptions.class))).thenReturn(mockResult);
    OperationContext ctx = OperationContext.builder()
        .serviceId("svc-1")
        .tenantId("tenant-1")
        .correlationId("corr-1")
        .build();
    MultipartUploadRequest request = new MultipartUploadRequest.Builder()
        .withKey("object-1")
        .withMetadata(Map.of("key-1", "value-1"))
        .withOperationContext(ctx)
        .build();

    MultipartUpload handle = ali.initiateMultipartUpload(request);

    ArgumentCaptor<InitiateMultipartUploadRequest> captor =
        ArgumentCaptor.forClass(InitiateMultipartUploadRequest.class);
    verify(mockOssClient, times(1)).initiateMultipartUpload(captor.capture(),
        any(OperationOptions.class));
    Map<String, String> expected = Map.of(
        "key-1", "value-1",
        "sdk-logging-service-id", "svc-1",
        "sdk-logging-tenant-id", "tenant-1",
        "sdk-logging-correlation-id", "corr-1");
    assertEquals(expected, captor.getValue().metadata());
    assertEquals(expected, handle.getMetadata());
  }

  @Test
  void testDoInitiateMultipartUploadWithKms() {
    InitiateMultipartUploadResult mockResult =
        mock(InitiateMultipartUploadResult.class);
    InitiateMultipartUpload mockUpload =
        mock(InitiateMultipartUpload.class);
    when(mockResult.initiateMultipartUpload()).thenReturn(mockUpload);
    when(mockUpload.bucket()).thenReturn("bucket-1");
    when(mockUpload.key()).thenReturn("object-1");
    when(mockUpload.uploadId()).thenReturn("mpu-id");
    when(mockOssClient.initiateMultipartUpload(
        any(InitiateMultipartUploadRequest.class),
        any(OperationOptions.class))).thenReturn(mockResult);
    Map<String, String> metadata = Map.of("key-1", "value-1");
    String kmsKeyId = "test-kms-key-id";
    MultipartUploadRequest request =
        new MultipartUploadRequest.Builder()
            .withKey("object-1")
            .withMetadata(metadata)
            .withKmsKeyId(kmsKeyId)
            .build();

    MultipartUpload response = ali.initiateMultipartUpload(request);

    ArgumentCaptor<InitiateMultipartUploadRequest> captor =
        ArgumentCaptor.forClass(
            InitiateMultipartUploadRequest.class);
    verify(mockOssClient, times(1)).initiateMultipartUpload(captor.capture(),
        any(OperationOptions.class));
    InitiateMultipartUploadRequest actualRequest =
        captor.getValue();
    assertEquals("object-1", actualRequest.key());
    assertEquals("bucket-1", actualRequest.bucket());
    assertEquals(metadata, actualRequest.metadata());
    assertEquals("KMS", actualRequest.serverSideEncryption());
    assertEquals(kmsKeyId, actualRequest.serverSideEncryptionKeyId());

    // Verify the response has KMS key
    assertEquals(kmsKeyId, response.getKmsKeyId());
  }

  @Test
  void testDoUploadMultipartPart() {
    UploadPartResult mockResult =
        mock(UploadPartResult.class);
    when(mockResult.eTag()).thenReturn("\"etag\"");
    when(mockOssClient.uploadPart(
        any(UploadPartRequest.class),
        any(OperationOptions.class))).thenReturn(mockResult);
    MultipartUpload multipartUpload =
        MultipartUpload.builder().bucket("bucket-1").key("object-1").id("mpu-id").build();
    byte[] content = "This is test data".getBytes(StandardCharsets.UTF_8);
    MultipartPart multipartPart = new MultipartPart(1, content);

    ali.uploadMultipartPart(multipartUpload, multipartPart);

    ArgumentCaptor<UploadPartRequest> captor =
        ArgumentCaptor.forClass(UploadPartRequest.class);
    verify(mockOssClient, times(1)).uploadPart(captor.capture(),
        any(OperationOptions.class));
    UploadPartRequest actualRequest = captor.getValue();
    assertEquals("object-1", actualRequest.key());
    assertEquals("bucket-1", actualRequest.bucket());
    assertEquals("mpu-id", actualRequest.uploadId());
    assertEquals(1L, actualRequest.partNumber());
  }

  @Test
  void testDoCompleteMultipartUpload() {
    CompleteMultipartUploadResult mockResult =
        mock(CompleteMultipartUploadResult.class);
    CompleteMultipartUploadResultXml mockXml =
        mock(CompleteMultipartUploadResultXml.class);
    when(mockResult.completeMultipartUpload()).thenReturn(mockXml);
    when(mockXml.eTag()).thenReturn("\"result-etag\"");
    when(mockOssClient.completeMultipartUpload(
        any(CompleteMultipartUploadRequest.class),
        any(OperationOptions.class))).thenReturn(mockResult);
    MultipartUpload multipartUpload =
        MultipartUpload.builder().bucket("bucket-1").key("object-1").id("mpu-id").build();
    List<UploadPartResponse> listOfParts =
        List.of(new UploadPartResponse(1, "etag", 0));

    ali.completeMultipartUpload(multipartUpload, listOfParts);

    ArgumentCaptor<CompleteMultipartUploadRequest> captor =
        ArgumentCaptor.forClass(
            CompleteMultipartUploadRequest.class);
    verify(mockOssClient, times(1)).completeMultipartUpload(captor.capture(),
        any(OperationOptions.class));
    CompleteMultipartUploadRequest actualRequest =
        captor.getValue();
    assertEquals("object-1", actualRequest.key());
    assertEquals("bucket-1", actualRequest.bucket());
    assertEquals("mpu-id", actualRequest.uploadId());
    List<Part> parts =
        actualRequest.completeMultipartUpload().parts();
    assertEquals(1, parts.size());
    assertEquals(1L, parts.get(0).partNumber());
    assertEquals("etag", parts.get(0).eTag());
  }

  @Test
  void testDoCompleteMultipartUpload_surfacesHashCRC64AsChecksumValue() {
    // OSS computes a CRC64 over the assembled object on completeMultipartUpload and returns it
    // on CompleteMultipartUploadResult.hashCRC64(). That should flow through to
    // MultipartUploadResponse.checksumValue so callers receive a composite checksum, matching
    // the cross-cloud contract (AWS surfaces SHA256/CRC32C; GCP surfaces CRC32C).
    CompleteMultipartUploadResult mockResult =
        mock(CompleteMultipartUploadResult.class);
    CompleteMultipartUploadResultXml mockXml =
        mock(CompleteMultipartUploadResultXml.class);
    when(mockResult.completeMultipartUpload()).thenReturn(mockXml);
    when(mockXml.eTag()).thenReturn("\"result-etag\"");
    when(mockResult.hashCRC64()).thenReturn("14870085893817539781");
    when(mockOssClient.completeMultipartUpload(
        any(CompleteMultipartUploadRequest.class),
        any(OperationOptions.class))).thenReturn(mockResult);
    MultipartUpload multipartUpload =
        MultipartUpload.builder().bucket("bucket-1").key("object-1").id("mpu-id").build();
    List<UploadPartResponse> listOfParts =
        List.of(new UploadPartResponse(1, "etag", 0));

    MultipartUploadResponse response =
        ali.completeMultipartUpload(multipartUpload, listOfParts);

    assertEquals("result-etag", response.getEtag());
    assertEquals("14870085893817539781", response.getChecksumValue(),
        "Ali should surface OSS's hashCRC64() as MultipartUploadResponse.checksumValue");
  }

  @Test
  void testDoCompleteMultipartUpload_nullHashCRC64_leavesChecksumValueNull() {
    // Best-effort: when OSS doesn't return a hashCRC64 (null), checksumValue stays null rather
    // than being set to the literal string "null".
    CompleteMultipartUploadResult mockResult =
        mock(CompleteMultipartUploadResult.class);
    CompleteMultipartUploadResultXml mockXml =
        mock(CompleteMultipartUploadResultXml.class);
    when(mockResult.completeMultipartUpload()).thenReturn(mockXml);
    when(mockXml.eTag()).thenReturn("\"result-etag\"");
    when(mockResult.hashCRC64()).thenReturn(null);
    when(mockOssClient.completeMultipartUpload(
        any(CompleteMultipartUploadRequest.class),
        any(OperationOptions.class))).thenReturn(mockResult);
    MultipartUpload multipartUpload =
        MultipartUpload.builder().bucket("bucket-1").key("object-1").id("mpu-id").build();
    List<UploadPartResponse> listOfParts =
        List.of(new UploadPartResponse(1, "etag", 0));

    MultipartUploadResponse response =
        ali.completeMultipartUpload(multipartUpload, listOfParts);

    assertEquals("result-etag", response.getEtag());
    assertNull(response.getChecksumValue());
  }

  @Test
  void testDoListMultipartUpload() {
    ListPartsResult mockResult =
        mock(ListPartsResult.class);
    when(mockResult.parts()).thenReturn(List.of());
    when(mockOssClient.listParts(
        any(ListPartsRequest.class),
        any(OperationOptions.class))).thenReturn(mockResult);
    MultipartUpload multipartUpload =
        MultipartUpload.builder().bucket("bucket-1").key("object-1").id("mpu-id").build();

    ali.listMultipartUpload(multipartUpload);

    ArgumentCaptor<ListPartsRequest> captor =
        ArgumentCaptor.forClass(ListPartsRequest.class);
    verify(mockOssClient, times(1)).listParts(captor.capture(),
        any(OperationOptions.class));
    ListPartsRequest actualRequest = captor.getValue();
    assertEquals("object-1", actualRequest.key());
    assertEquals("bucket-1", actualRequest.bucket());
    assertEquals("mpu-id", actualRequest.uploadId());
  }

  @Test
  void testDoAbortMultipartUpload() {
    MultipartUpload multipartUpload =
        MultipartUpload.builder().bucket("bucket-1").key("object-1").id("mpu-id").build();

    ali.abortMultipartUpload(multipartUpload);

    ArgumentCaptor<AbortMultipartUploadRequest> captor =
        ArgumentCaptor.forClass(
            AbortMultipartUploadRequest.class);
    verify(mockOssClient, times(1)).abortMultipartUpload(captor.capture(),
        any(OperationOptions.class));
    AbortMultipartUploadRequest actualRequest =
        captor.getValue();
    assertEquals("object-1", actualRequest.key());
    assertEquals("bucket-1", actualRequest.bucket());
    assertEquals("mpu-id", actualRequest.uploadId());
  }

  @Test
  void testDoGetTags() {
    Tag tag1 =
        Tag.newBuilder().key("key1").value("value1").build();
    Tag tag2 =
        Tag.newBuilder().key("key2").value("value2").build();
    TagSet tagSet =
        TagSet.newBuilder()
            .tags(List.of(tag1, tag2)).build();
    Tagging tagging =
        Tagging.newBuilder().tagSet(tagSet).build();
    GetObjectTaggingResult mockResult =
        mock(GetObjectTaggingResult.class);
    when(mockResult.tagging()).thenReturn(tagging);
    when(mockOssClient.getObjectTagging(
        any(GetObjectTaggingRequest.class), any()))
        .thenReturn(mockResult);

    Map<String, String> tagsResult = ali.getTags("object-1");

    assertEquals(Map.of("key1", "value1", "key2", "value2"), tagsResult);
  }

  @Test
  void testDoSetTags() {
    Map<String, String> tags = Map.of("key1", "value1", "key2", "value2");
    ali.setTags("object-1", tags);

    ArgumentCaptor<PutObjectTaggingRequest> requestCaptor =
        ArgumentCaptor.forClass(
            PutObjectTaggingRequest.class);
    verify(mockOssClient, times(1)).putObjectTagging(requestCaptor.capture(), any());

    PutObjectTaggingRequest actualRequest =
        requestCaptor.getValue();
    assertEquals("bucket-1", actualRequest.bucket());
    assertEquals("object-1", actualRequest.key());
    List<Tag> actualTags =
        actualRequest.tagging().tagSet().tags();
    Map<String, String> actualTagMap = actualTags.stream()
        .collect(java.util.stream.Collectors.toMap(
            Tag::key,
            Tag::value));
    assertEquals(tags, actualTagMap);
  }

  @Test
  void testDoDeleteTags() {
    ali.deleteTags("object-1");

    ArgumentCaptor<DeleteObjectTaggingRequest> requestCaptor =
        ArgumentCaptor.forClass(DeleteObjectTaggingRequest.class);
    verify(mockOssClient, times(1)).deleteObjectTagging(requestCaptor.capture(), any());
    assertEquals("bucket-1", requestCaptor.getValue().bucket());
    assertEquals("object-1", requestCaptor.getValue().key());
  }

  @Test
  void testDoGeneratePresignedUploadUrl() {
    PresignResult mockResult =
        mock(PresignResult.class);
    doReturn("https://bucket-1.oss-cn-shanghai.aliyuncs.com/object-1?signed=true")
        .when(mockResult).url();
    doReturn(mockResult).when(mockOssClient).presign(
        any(PutObjectRequest.class),
        any(PresignOptions.class));

    UploadRequest uploadRequest = getTestUploadRequest();
    Duration duration = Duration.ofHours(12);
    PresignedUrlRequest presignedUploadRequest =
        PresignedUrlRequest.builder()
            .type(PresignedOperation.UPLOAD)
            .key(uploadRequest.getKey())
            .metadata(uploadRequest.getMetadata())
            .tags(uploadRequest.getTags())
            .duration(duration)
            .build();

    PresignedUrlResponse result = ali.doPresign(presignedUploadRequest);

    assertNotNull(result);
    ArgumentCaptor<PutObjectRequest> requestCaptor =
        ArgumentCaptor.forClass(PutObjectRequest.class);
    verify(mockOssClient, times(1)).presign(requestCaptor.capture(),
        any(PresignOptions.class));
    PutObjectRequest actualRequest = requestCaptor.getValue();
    assertEquals("bucket-1", actualRequest.bucket());
    assertEquals("object-1", actualRequest.key());
    assertEquals("tag-1=tag-value-1", actualRequest.tagging());
    assertEquals("value-1", actualRequest.metadata().get("key-1"));
  }

  @Test
  void testDoGeneratePresignedDownloadUrl() {
    PresignResult mockResult =
        mock(PresignResult.class);
    doReturn("https://bucket-1.oss-cn-shanghai.aliyuncs.com/object-1?signed=true")
        .when(mockResult).url();
    doReturn(mockResult).when(mockOssClient).presign(
        any(GetObjectRequest.class),
        any(PresignOptions.class));

    Duration duration = Duration.ofHours(12);
    PresignedUrlRequest presignedDownloadRequest =
        PresignedUrlRequest.builder()
            .type(PresignedOperation.DOWNLOAD)
            .key("object-1")
            .duration(duration)
            .build();

    PresignedUrlResponse result = ali.doPresign(presignedDownloadRequest);

    assertNotNull(result);
    ArgumentCaptor<GetObjectRequest> requestCaptor =
        ArgumentCaptor.forClass(GetObjectRequest.class);
    verify(mockOssClient, times(1)).presign(requestCaptor.capture(),
        any(PresignOptions.class));
    GetObjectRequest actualRequest = requestCaptor.getValue();
    assertEquals("bucket-1", actualRequest.bucket());
    assertEquals("object-1", actualRequest.key());
  }

  @Test
  void testDoDoesObjectExist() {
    doReturn(true).when(mockOssClient).doesObjectExist(
        any(GetObjectMetaRequest.class));

    boolean result = ali.doDoesObjectExist("object-1", "version-1");

    ArgumentCaptor<GetObjectMetaRequest> requestCaptor =
        ArgumentCaptor.forClass(
            GetObjectMetaRequest.class);
    verify(mockOssClient, times(1)).doesObjectExist(requestCaptor.capture());
    GetObjectMetaRequest actualRequest =
        requestCaptor.getValue();
    assertEquals("bucket-1", actualRequest.bucket());
    assertEquals("object-1", actualRequest.key());
    assertEquals("version-1", actualRequest.versionId());
    assertTrue(result);
  }

  @Test
  void testDoDoesBucketExist() {
    doReturn(true).when(mockOssClient).doesBucketExist("bucket-1");

    boolean result = ali.doDoesBucketExist();

    verify(mockOssClient, times(1)).doesBucketExist("bucket-1");
    assertTrue(result);
  }

  @Test
  void testDoDoesBucketExist_BucketDoesNotExist() {
    doReturn(false).when(mockOssClient).doesBucketExist("bucket-1");

    boolean result = ali.doDoesBucketExist();

    verify(mockOssClient, times(1)).doesBucketExist("bucket-1");
    assertFalse(result);
  }

  @Test
  void testDoGetBucketVersioning_enabled() {
    VersioningConfiguration config =
        VersioningConfiguration.newBuilder().status("Enabled").build();
    GetBucketVersioningResult result = mock(GetBucketVersioningResult.class);
    when(result.versioningConfiguration()).thenReturn(config);
    doReturn(result)
        .when(mockOssClient)
        .getBucketVersioning(any(GetBucketVersioningRequest.class), any(OperationOptions.class));

    BucketVersioningConfiguration versioning = ali.doGetBucketVersioning();

    ArgumentCaptor<GetBucketVersioningRequest> captor =
        ArgumentCaptor.forClass(GetBucketVersioningRequest.class);
    verify(mockOssClient, times(1)).getBucketVersioning(captor.capture(), any());
    assertEquals("bucket-1", captor.getValue().bucket());
    assertEquals(BucketVersioningStatus.ENABLED, versioning.getStatus());
  }

  @Test
  void testDoGetBucketVersioning_suspended() {
    VersioningConfiguration config =
        VersioningConfiguration.newBuilder().status("Suspended").build();
    GetBucketVersioningResult result = mock(GetBucketVersioningResult.class);
    when(result.versioningConfiguration()).thenReturn(config);
    doReturn(result)
        .when(mockOssClient)
        .getBucketVersioning(any(GetBucketVersioningRequest.class), any(OperationOptions.class));

    BucketVersioningConfiguration versioning = ali.doGetBucketVersioning();

    assertEquals(BucketVersioningStatus.SUSPENDED, versioning.getStatus());
  }

  @Test
  void testDoGetBucketVersioning_neverConfigured_mapsToUnversioned() {
    // A bucket that has never had versioning configured carries no status element; OSS surfaces
    // this as a null VersioningConfiguration. It must map to UNVERSIONED, not an error.
    GetBucketVersioningResult result = mock(GetBucketVersioningResult.class);
    when(result.versioningConfiguration()).thenReturn(null);
    doReturn(result)
        .when(mockOssClient)
        .getBucketVersioning(any(GetBucketVersioningRequest.class), any(OperationOptions.class));

    BucketVersioningConfiguration versioning = ali.doGetBucketVersioning();

    assertEquals(BucketVersioningStatus.UNVERSIONED, versioning.getStatus());
  }

  @Test
  void testDoGetBucketVersioning_nonexistentBucket_propagatesException() {
    // OSS returns 404 NoSuchBucket when the bucket does not exist. The provider no longer
    // translates this exception; it propagates to the central exception mapper. A mocked
    // OperationException is used rather than `new OperationException(...)` because that
    // constructor performs a String.format on the cause, which interacts poorly with the JaCoCo
    // agent on Mockito-spun ServiceException instances in this build environment.
    ServiceException service = mock(ServiceException.class);
    when(service.statusCode()).thenReturn(404);
    when(service.errorCode()).thenReturn("NoSuchBucket");
    OperationException op = mock(OperationException.class);
    when(op.getCause()).thenReturn(service);
    when(mockOssClient.getBucketVersioning(
            any(GetBucketVersioningRequest.class), any(OperationOptions.class)))
        .thenThrow(op);

    OperationException thrown =
        assertThrows(OperationException.class, () -> ali.doGetBucketVersioning());
    assertEquals(op, thrown);
  }

  @Test
  void testDoGetBucketVersioning_otherError_propagates() {
    // A non-404 failure (e.g. 403 AccessDenied) is not the missing-bucket case; the original
    // exception must propagate unchanged so the framework's exception-translation layer maps it.
    ServiceException service = mock(ServiceException.class);
    when(service.statusCode()).thenReturn(403);
    when(service.errorCode()).thenReturn("AccessDenied");
    OperationException op = mock(OperationException.class);
    when(op.getCause()).thenReturn(service);
    when(mockOssClient.getBucketVersioning(
            any(GetBucketVersioningRequest.class), any(OperationOptions.class)))
        .thenThrow(op);

    OperationException thrown =
        assertThrows(OperationException.class, () -> ali.doGetBucketVersioning());
    assertEquals(op, thrown);
  }

  private UploadRequest getTestUploadRequest() {
    Map<String, String> metadata = Map.of("key-1", "value-1");
    Map<String, String> tags = Map.of("tag-1", "tag-value-1");
    return new UploadRequest.Builder()
        .withKey("object-1")
        .withContentLength(1024)
        .withMetadata(metadata)
        .withTags(tags)
        .build();
  }

  private PutObjectResult buildTestPutObjectResult() {
    PutObjectResult result =
        mock(PutObjectResult.class);
    doReturn("version-1").when(result).versionId();
    doReturn("\"etag\"").when(result).eTag();
    return result;
  }

  private DownloadRequest getTestDownloadRequest() {
    return new DownloadRequest.Builder()
        .withKey("object-1")
        .withVersionId("version-1")
        .withRange(10L, 110L)
        .build();
  }

  private DownloadRequest getTestDownloadRequestNoRange() {
    return new DownloadRequest.Builder()
        .withKey("object-1")
        .withVersionId("version-1")
        .build();
  }

  // Builds a minimal GetObjectResult for the byte-array read path with a caller-controlled
  // reported content length, so tests can exercise exact/over-reported/zero-length behavior.
  private GetObjectResult buildByteArrayGetObjectResult(String content, long reportedLength) {
    InputStream inputStream =
        new ByteArrayInputStream(content.getBytes(StandardCharsets.UTF_8));
    GetObjectResult result = mock(GetObjectResult.class);
    doReturn("version-1").when(result).versionId();
    doReturn("etag1").when(result).eTag();
    doReturn(reportedLength).when(result).contentLength();
    doReturn(inputStream).when(result).body();
    return result;
  }

  private GetObjectResult buildTestGetObjectResult(
      Instant now) {
    Map<String, String> metadataMap = Map.of("key1", "value1", "key2", "value2");
    InputStream inputStream = new ByteArrayInputStream("downloadedData".getBytes());
    String lastModifiedStr = ZonedDateTime.ofInstant(now, ZoneOffset.UTC)
        .format(DateTimeFormatter.RFC_1123_DATE_TIME);
    GetObjectResult result =
        mock(GetObjectResult.class);
    doReturn("version-1").when(result).versionId();
    doReturn("etag1").when(result).eTag();
    doReturn(lastModifiedStr).when(result).lastModified();
    doReturn(metadataMap).when(result).metadata();
    doReturn(100L).when(result).contentLength();
    doReturn(inputStream).when(result).body();
    doReturn("bytes=10-110").when(result).contentRange();
    doReturn("application/octet-stream").when(result).contentType();
    return result;
  }

  @Test
  void testGetObjectLock() {
    String key = "test-key";
    String versionId = "version-1";

    GetObjectRetentionResult retentionResult =
        GetObjectRetentionResult.newBuilder()
            .retention(Retention.newBuilder()
                .mode(ObjectRetentionModeType.GOVERNANCE)
                .retainUntilDate("2030-01-01T00:00:00Z")
                .build())
            .build();
    GetObjectLegalHoldResult legalHoldResult =
        GetObjectLegalHoldResult.newBuilder()
            .legalHold(LegalHold.newBuilder()
                .status(ObjectLegalHoldStatusType.ON)
                .build())
            .build();

    when(mockOssClient.getObjectRetention(any(), any())).thenReturn(retentionResult);
    when(mockOssClient.getObjectLegalHold(any(), any())).thenReturn(legalHoldResult);

    ObjectLockInfo info =
        ali.getObjectLock(key, versionId);

    assertEquals(
        RetentionMode.GOVERNANCE, info.getMode());
    assertEquals(Instant.parse("2030-01-01T00:00:00Z"), info.getRetainUntilDate());
    assertTrue(info.isLegalHold());
  }

  @Test
  void testGetObjectLockWithRetentionButNoLegalHold() {
    String key = "test-key";
    String versionId = "version-1";

    GetObjectRetentionResult retentionResult =
        GetObjectRetentionResult.newBuilder()
            .retention(Retention.newBuilder()
                .mode(ObjectRetentionModeType.GOVERNANCE)
                .retainUntilDate("2030-01-01T00:00:00Z")
                .build())
            .build();
    when(mockOssClient.getObjectRetention(any(), any())).thenReturn(retentionResult);

    // OSS returns 404 NoSuchObjectLegalHoldConfiguration when an object has retention
    // but no legal hold set. getObjectLock must treat this as "no legal hold", not fail.
    ServiceException serviceException = mock(ServiceException.class);
    when(serviceException.statusCode()).thenReturn(404);
    when(serviceException.errorCode()).thenReturn("NoSuchObjectLegalHoldConfiguration");
    OperationException operationException =
        new OperationException("GetObjectLegalHold", serviceException);
    when(mockOssClient.getObjectLegalHold(any(), any())).thenThrow(operationException);

    ObjectLockInfo info =
        ali.getObjectLock(key, versionId);

    assertEquals(
        RetentionMode.GOVERNANCE, info.getMode());
    assertEquals(Instant.parse("2030-01-01T00:00:00Z"), info.getRetainUntilDate());
    assertFalse(info.isLegalHold());
  }

  @Test
  void testUpdateLegalHold() {
    String key = "test-key";
    String versionId = "version-1";

    when(mockOssClient.putObjectLegalHold(any(), any()))
        .thenReturn(
            PutObjectLegalHoldResult.newBuilder().build());

    ali.updateLegalHold(key, versionId, true);

    verify(mockOssClient).putObjectLegalHold(any(), any());
  }

  @Test
  void testDoUpdateObjectRetention() {
    String key = "test-key";
    String versionId = "version-1";

    GetObjectRetentionResult currentResult =
        GetObjectRetentionResult.newBuilder()
            .retention(Retention.newBuilder()
                .mode(ObjectRetentionModeType.GOVERNANCE)
                .retainUntilDate("2030-01-01T00:00:00Z")
                .build())
            .build();

    when(mockOssClient.getObjectRetention(any(), any())).thenReturn(currentResult);
    when(mockOssClient.putObjectRetention(any(), any()))
        .thenReturn(
            PutObjectRetentionResult.newBuilder().build());

    ObjectRetentionConfig config =
        ObjectRetentionConfig.builder()
            .mode(RetentionMode.GOVERNANCE)
            .retainUntilDate(Instant.parse("2031-01-01T00:00:00Z"))
            .bypassGovernanceRetention(false)
            .build();

    ali.updateObjectRetention(key, versionId, config);

    verify(mockOssClient).putObjectRetention(any(), any());
  }

  @Test
  void testDoUpdateObjectRetention_governanceToComplianceUpgrade_throwsUnsupported() {
    // OSS cannot upgrade an object's retention mode GOVERNANCE -> COMPLIANCE. Even with
    // bypass=true (which the shared ObjectRetentionRules allows for AWS/GCP), the Ali driver
    // must fail fast with a typed UnSupportedOperationException instead of issuing the
    // PutObjectRetention call and leaking OSS's 409 FileImmutable.
    String key = "test-key";
    String versionId = "version-1";

    GetObjectRetentionResult currentResult =
        GetObjectRetentionResult.newBuilder()
            .retention(Retention.newBuilder()
                .mode(ObjectRetentionModeType.GOVERNANCE)
                .retainUntilDate("2030-01-01T00:00:00Z")
                .build())
            .build();
    when(mockOssClient.getObjectRetention(any(), any())).thenReturn(currentResult);

    ObjectRetentionConfig config =
        ObjectRetentionConfig.builder()
            .mode(RetentionMode.COMPLIANCE)
            .retainUntilDate(Instant.parse("2031-01-01T00:00:00Z"))
            .bypassGovernanceRetention(true)
            .build();

    assertThrows(UnSupportedOperationException.class,
        () -> ali.updateObjectRetention(key, versionId, config));

    // The upgrade is rejected before any PutObjectRetention call is made.
    verify(mockOssClient, never()).putObjectRetention(any(), any());
  }

  @Test
  void testDoUpdateObjectRetention_governanceSameModeExtend_isUnaffectedByUpgradeGuard() {
    // Regression safeguard: the GOVERNANCE -> COMPLIANCE upgrade guard must NOT interfere with a
    // same-mode GOVERNANCE update (extending the retain-until date). This path should proceed
    // normally and issue the PutObjectRetention call.
    String key = "test-key";
    String versionId = "version-1";

    GetObjectRetentionResult currentResult =
        GetObjectRetentionResult.newBuilder()
            .retention(Retention.newBuilder()
                .mode(ObjectRetentionModeType.GOVERNANCE)
                .retainUntilDate("2030-01-01T00:00:00Z")
                .build())
            .build();
    when(mockOssClient.getObjectRetention(any(), any())).thenReturn(currentResult);
    when(mockOssClient.putObjectRetention(any(), any()))
        .thenReturn(
            PutObjectRetentionResult.newBuilder().build());

    ObjectRetentionConfig config =
        ObjectRetentionConfig.builder()
            .mode(RetentionMode.GOVERNANCE)
            .retainUntilDate(Instant.parse("2031-01-01T00:00:00Z"))
            .build();

    ali.updateObjectRetention(key, versionId, config);

    // Guard does not fire for same-mode updates; the retention update is issued to OSS.
    verify(mockOssClient).putObjectRetention(any(), any());
  }

  @Test
  void testDoUpdateObjectRetention_complianceToGovernanceDowngrade_isUnaffectedByUpgradeGuard() {
    // Regression safeguard: a COMPLIANCE -> GOVERNANCE downgrade is rejected by the shared
    // ObjectRetentionRules (FailedPreconditionException), NOT by the OSS upgrade guard, and must
    // never reach OSS. Documents that the upgrade guard is scoped to the opposite direction only.
    String key = "test-key";
    String versionId = "version-1";

    GetObjectRetentionResult currentResult =
        GetObjectRetentionResult.newBuilder()
            .retention(Retention.newBuilder()
                .mode(ObjectRetentionModeType.COMPLIANCE)
                .retainUntilDate("2030-01-01T00:00:00Z")
                .build())
            .build();
    when(mockOssClient.getObjectRetention(any(), any())).thenReturn(currentResult);

    ObjectRetentionConfig config =
        ObjectRetentionConfig.builder()
            .mode(RetentionMode.GOVERNANCE)
            .retainUntilDate(Instant.parse("2031-01-01T00:00:00Z"))
            .bypassGovernanceRetention(true)
            .build();

    assertThrows(
        FailedPreconditionException.class,
        () -> ali.updateObjectRetention(key, versionId, config));

    // Rejected by the shared rules before reaching OSS — not via the upgrade guard.
    verify(mockOssClient, never()).putObjectRetention(any(), any());
  }

  @Test
  void testGetObjectLock_nonexistentKey_throws() {
    String key = "no-such-key";
    String versionId = null;

    // OSS returns 404 with error code "NoSuchKey" when the object does not exist.
    // This must NOT be swallowed as "no configuration" — it should propagate as an error.
    ServiceException serviceException = mock(ServiceException.class);
    when(serviceException.statusCode()).thenReturn(404);
    when(serviceException.errorCode()).thenReturn("NoSuchKey");
    OperationException operationException =
        new OperationException("GetObjectRetention", serviceException);
    when(mockOssClient.getObjectRetention(any(), any())).thenThrow(operationException);

    assertThrows(OperationException.class, () -> ali.getObjectLock(key, versionId));
  }

  @Test
  void testGetObjectLock_noRetentionNoLegalHold_returnsDefaults() {
    String key = "test-key";
    String versionId = "version-1";

    // Both retention and legal hold return 404 NoSuchConfiguration — object exists but
    // has no lock configuration. Should return an ObjectLockInfo with null mode and false hold.
    ServiceException retentionException = mock(ServiceException.class);
    when(retentionException.statusCode()).thenReturn(404);
    when(retentionException.errorCode()).thenReturn("NoSuchObjectRetentionConfiguration");
    OperationException retentionOpException =
        new OperationException("GetObjectRetention", retentionException);
    when(mockOssClient.getObjectRetention(any(), any())).thenThrow(retentionOpException);

    ServiceException legalHoldException = mock(ServiceException.class);
    when(legalHoldException.statusCode()).thenReturn(404);
    when(legalHoldException.errorCode()).thenReturn("NoSuchObjectLegalHoldConfiguration");
    OperationException legalHoldOpException =
        new OperationException("GetObjectLegalHold", legalHoldException);
    when(mockOssClient.getObjectLegalHold(any(), any())).thenThrow(legalHoldOpException);

    ObjectLockInfo info =
        ali.getObjectLock(key, versionId);

    assertNull(info.getMode());
    assertNull(info.getRetainUntilDate());
    assertFalse(info.isLegalHold());
  }

  @Test
  void testDoUpdateObjectRetention_noCurrentRetention_throwsFailedPrecondition() {
    String key = "test-key";
    String versionId = "version-1";

    // OSS returns 404 NoSuchObjectRetentionConfiguration for an object with no retention.
    // doUpdateObjectRetention catches this and passes null currentMode to ObjectRetentionRules,
    // which throws FailedPreconditionException.
    ServiceException serviceException = mock(ServiceException.class);
    when(serviceException.statusCode()).thenReturn(404);
    when(serviceException.errorCode()).thenReturn("NoSuchObjectRetentionConfiguration");
    OperationException operationException =
        new OperationException("GetObjectRetention", serviceException);
    when(mockOssClient.getObjectRetention(any(), any())).thenThrow(operationException);

    ObjectRetentionConfig config =
        ObjectRetentionConfig.builder()
            .mode(RetentionMode.GOVERNANCE)
            .retainUntilDate(Instant.parse("2031-01-01T00:00:00Z"))
            .bypassGovernanceRetention(false)
            .build();

    assertThrows(
        FailedPreconditionException.class,
        () -> ali.updateObjectRetention(key, versionId, config));
  }

  @Test
  void testDoUpdateObjectRetention_complianceMode_shortenDate_throwsFailedPrecondition() {
    String key = "test-key";
    String versionId = "version-1";

    // Object currently has COMPLIANCE mode with retain-until 2035. Attempting to shorten
    // the date should throw FailedPreconditionException regardless of bypass flag.
    GetObjectRetentionResult currentResult =
        GetObjectRetentionResult.newBuilder()
            .retention(Retention.newBuilder()
                .mode(ObjectRetentionModeType.COMPLIANCE)
                .retainUntilDate("2035-01-01T00:00:00Z")
                .build())
            .build();
    when(mockOssClient.getObjectRetention(any(), any())).thenReturn(currentResult);

    ObjectRetentionConfig config =
        ObjectRetentionConfig.builder()
            .mode(RetentionMode.COMPLIANCE)
            .retainUntilDate(Instant.parse("2030-01-01T00:00:00Z"))
            .bypassGovernanceRetention(true)
            .build();

    assertThrows(
        FailedPreconditionException.class,
        () -> ali.updateObjectRetention(key, versionId, config));
  }

  @Test
  void testDoUpdateObjectRetention_governanceMode_shortenWithoutBypass_throwsFailedPrecondition() {
    String key = "test-key";
    String versionId = "version-1";

    // Object currently has GOVERNANCE mode with retain-until 2035. Attempting to shorten
    // without bypass=true should throw FailedPreconditionException.
    GetObjectRetentionResult currentResult =
        GetObjectRetentionResult.newBuilder()
            .retention(Retention.newBuilder()
                .mode(ObjectRetentionModeType.GOVERNANCE)
                .retainUntilDate("2035-01-01T00:00:00Z")
                .build())
            .build();
    when(mockOssClient.getObjectRetention(any(), any())).thenReturn(currentResult);

    ObjectRetentionConfig config =
        ObjectRetentionConfig.builder()
            .mode(RetentionMode.GOVERNANCE)
            .retainUntilDate(Instant.parse("2030-01-01T00:00:00Z"))
            .bypassGovernanceRetention(false)
            .build();

    assertThrows(
        FailedPreconditionException.class,
        () -> ali.updateObjectRetention(key, versionId, config));
  }

  @Test
  void testDoCompleteMultipartUpload_withObjectLock_appliesRetentionAndLegalHold() {
    // Verify that completing a multipart upload with an ObjectLockConfiguration
    // triggers putObjectRetention and putObjectLegalHold calls.
    CompleteMultipartUploadResult mockResult =
        mock(CompleteMultipartUploadResult.class);
    CompleteMultipartUploadResultXml mockXml =
        mock(CompleteMultipartUploadResultXml.class);
    when(mockResult.completeMultipartUpload()).thenReturn(mockXml);
    when(mockResult.versionId()).thenReturn("ver-123");
    when(mockXml.eTag()).thenReturn("\"result-etag\"");
    when(mockOssClient.completeMultipartUpload(
        any(CompleteMultipartUploadRequest.class),
        any(OperationOptions.class))).thenReturn(mockResult);
    when(mockOssClient.putObjectRetention(any(), any()))
        .thenReturn(
            PutObjectRetentionResult.newBuilder().build());
    when(mockOssClient.putObjectLegalHold(any(), any()))
        .thenReturn(
            PutObjectLegalHoldResult.newBuilder().build());

    ObjectLockConfiguration lockConfig =
        ObjectLockConfiguration.builder()
            .mode(RetentionMode.GOVERNANCE)
            .retainUntilDate(Instant.parse("2100-01-01T00:00:00Z"))
            .legalHold(true)
            .build();

    MultipartUpload multipartUpload = MultipartUpload.builder()
        .bucket("bucket-1").key("object-1").id("mpu-id")
        .objectLock(lockConfig)
        .build();
    List<UploadPartResponse> listOfParts =
        List.of(new UploadPartResponse(1, "etag", 0));

    ali.completeMultipartUpload(multipartUpload, listOfParts);

    verify(mockOssClient).completeMultipartUpload(any(), any());
    verify(mockOssClient).putObjectRetention(any(), any());
    verify(mockOssClient).putObjectLegalHold(any(), any());
  }

  @Test
  void testDoCompleteMultipartUpload_withoutObjectLock_doesNotApplyRetention() {
    // Verify that completing a multipart upload WITHOUT ObjectLockConfiguration
    // does NOT call putObjectRetention or putObjectLegalHold.
    CompleteMultipartUploadResult mockResult =
        mock(CompleteMultipartUploadResult.class);
    CompleteMultipartUploadResultXml mockXml =
        mock(CompleteMultipartUploadResultXml.class);
    when(mockResult.completeMultipartUpload()).thenReturn(mockXml);
    when(mockXml.eTag()).thenReturn("\"result-etag\"");
    when(mockOssClient.completeMultipartUpload(
        any(CompleteMultipartUploadRequest.class),
        any(OperationOptions.class))).thenReturn(mockResult);

    MultipartUpload multipartUpload = MultipartUpload.builder()
        .bucket("bucket-1").key("object-1").id("mpu-id")
        .build();
    List<UploadPartResponse> listOfParts =
        List.of(new UploadPartResponse(1, "etag", 0));

    ali.completeMultipartUpload(multipartUpload, listOfParts);

    verify(mockOssClient).completeMultipartUpload(any(), any());
    verify(mockOssClient, org.mockito.Mockito.never()).putObjectRetention(any(), any());
    verify(mockOssClient, org.mockito.Mockito.never()).putObjectLegalHold(any(), any());
  }

  @Test
  void testListBlobVersions() {
    String key = "my-object";
    // OSS returns versions newest-first, so v1 is the newer of the two.
    ObjectVersion v1 = ObjectVersion.newBuilder()
        .key(key).versionId("v1").eTag("etag1").size(100L)
        .lastModified(Instant.ofEpochSecond(200)).build();
    ObjectVersion v2 = ObjectVersion.newBuilder()
        .key(key).versionId("v2").eTag("etag2").size(200L)
        .lastModified(Instant.ofEpochSecond(100)).build();

    ListObjectVersionsResult result = mock(ListObjectVersionsResult.class);
    when(result.versions()).thenReturn(List.of(v1, v2));

    ListObjectVersionsIterable iterable = mock(ListObjectVersionsIterable.class);
    when(iterable.iterator()).thenReturn(List.of(result).iterator());
    when(mockOssClient.listObjectVersionsPaginator(
        any(ListObjectVersionsRequest.class))).thenReturn(iterable);

    Iterator<BlobMetadata> iter = ali.listBlobVersions(
        ListBlobVersionsRequest.builder()
            .withKey(key).build());

    assertTrue(iter.hasNext());
    BlobMetadata first = iter.next();
    assertEquals(key, first.getKey());
    assertEquals("v1", first.getVersionId());
    assertEquals("etag1", first.getETag());
    assertEquals(100L, first.getObjectSize());

    assertTrue(iter.hasNext());
    BlobMetadata second = iter.next();
    assertEquals("v2", second.getVersionId());
    assertEquals(200L, second.getObjectSize());

    assertFalse(iter.hasNext());
  }

  @Test
  void testListBlobVersionsFiltersPrefixMatches() {
    String key = "obj-1";
    ObjectVersion matching = ObjectVersion.newBuilder()
        .key(key).versionId("v1").eTag("e1").size(10L)
        .lastModified(Instant.now()).build();
    ObjectVersion nonMatching = ObjectVersion.newBuilder()
        .key("obj-1-extra").versionId("v2").eTag("e2").size(20L)
        .lastModified(Instant.now()).build();

    ListObjectVersionsResult result = mock(ListObjectVersionsResult.class);
    when(result.versions()).thenReturn(List.of(matching, nonMatching));

    ListObjectVersionsIterable iterable = mock(ListObjectVersionsIterable.class);
    when(iterable.iterator()).thenReturn(List.of(result).iterator());
    when(mockOssClient.listObjectVersionsPaginator(
        any(ListObjectVersionsRequest.class))).thenReturn(iterable);

    Iterator<BlobMetadata> iter = ali.listBlobVersions(
        ListBlobVersionsRequest.builder()
            .withKey(key).build());

    assertTrue(iter.hasNext());
    BlobMetadata metadata = iter.next();
    assertEquals(key, metadata.getKey());
    assertEquals("v1", metadata.getVersionId());
    assertFalse(iter.hasNext());
  }

  @Test
  void testListBlobVersionsMultiplePages() {
    String key = "paged-obj";
    ObjectVersion v1 = ObjectVersion.newBuilder()
        .key(key).versionId("v1").eTag("e1").size(10L)
        .lastModified(Instant.now()).build();
    ObjectVersion v2 = ObjectVersion.newBuilder()
        .key(key).versionId("v2").eTag("e2").size(20L)
        .lastModified(Instant.now()).build();

    ListObjectVersionsResult page1 = mock(ListObjectVersionsResult.class);
    when(page1.versions()).thenReturn(List.of(v1));
    ListObjectVersionsResult page2 = mock(ListObjectVersionsResult.class);
    when(page2.versions()).thenReturn(List.of(v2));

    ListObjectVersionsIterable iterable = mock(ListObjectVersionsIterable.class);
    when(iterable.iterator()).thenReturn(List.of(page1, page2).iterator());
    when(mockOssClient.listObjectVersionsPaginator(
        any(ListObjectVersionsRequest.class))).thenReturn(iterable);

    Iterator<BlobMetadata> iter = ali.listBlobVersions(
        ListBlobVersionsRequest.builder()
            .withKey(key).build());
    List<BlobMetadata> all = new ArrayList<>();
    iter.forEachRemaining(all::add);

    assertEquals(2, all.size());
    assertEquals("v1", all.get(0).getVersionId());
    assertEquals("v2", all.get(1).getVersionId());
  }

  @Test
  void testListBlobVersionsEmpty() {
    String key = "no-versions";

    ListObjectVersionsResult result = mock(ListObjectVersionsResult.class);
    when(result.versions()).thenReturn(List.of());

    ListObjectVersionsIterable iterable = mock(ListObjectVersionsIterable.class);
    when(iterable.iterator()).thenReturn(List.of(result).iterator());
    when(mockOssClient.listObjectVersionsPaginator(
        any(ListObjectVersionsRequest.class))).thenReturn(iterable);

    Iterator<BlobMetadata> iter = ali.listBlobVersions(
        ListBlobVersionsRequest.builder()
            .withKey(key).build());
    assertFalse(iter.hasNext());
    assertThrows(NoSuchElementException.class, iter::next);
  }

  // ---------- checkArchived (delete-marker / prior-version detection) ----------

  @Test
  void testDoDownload_checkArchived_deletedOnVersionedBucket_throwsWithArchiveInfo() {
    // OSS returns 404 NoSuchKey on a GET of a deleted versioned object, with the
    // x-oss-delete-marker:true header on the ServiceException. Behavior verified live
    // against a real versioned bucket. With checkArchived=true, the driver must call
    // ListObjectVersions, capture the prior ObjectVersion's id, and throw
    // ResourceNotFoundException with ArchiveInfo populated.
    String key = "deleted-key";
    String priorVersionId = "v-prior-1";

    // 1. The OSS GET fails with 404 + the delete-marker header. Use a mocked OperationException
    //    rather than `new OperationException(...)` because that constructor performs a
    //    String.format on the cause, which interacts poorly with the JaCoCo agent on Mockito-spun
    //    ServiceException instances in this build environment.
    ServiceException service = mock(ServiceException.class);
    when(service.statusCode()).thenReturn(404);
    when(service.errorCode()).thenReturn("NoSuchKey");
    Map<String, String> headers = new java.util.HashMap<>();
    headers.put("x-oss-delete-marker", "true");
    when(service.headers()).thenReturn(headers);
    OperationException op = mock(OperationException.class);
    when(op.getCause()).thenReturn(service);
    when(mockOssClient.getObject(any(GetObjectRequest.class),
        any(OperationOptions.class)))
        .thenThrow(op);

    // 2. ListObjectVersions (paginated) returns one prior ObjectVersion. Use the prior version's
    //    id (NOT the delete marker's id), since the conformance test re-downloads it for the bytes.
    ObjectVersion priorVersion = mock(ObjectVersion.class);
    when(priorVersion.versionId()).thenReturn(priorVersionId);
    when(priorVersion.key()).thenReturn(key);
    ListObjectVersionsResult listResult = mock(ListObjectVersionsResult.class);
    when(listResult.versions()).thenReturn(List.of(priorVersion));
    ListObjectVersionsIterable iterable = mock(ListObjectVersionsIterable.class);
    when(iterable.iterator()).thenReturn(List.of(listResult).iterator());
    when(mockOssClient.listObjectVersionsPaginator(any(ListObjectVersionsRequest.class)))
        .thenReturn(iterable);

    DownloadRequest request = DownloadRequest.builder()
        .withKey(key).withCheckArchived(true).build();

    ResourceNotFoundException ex = assertThrows(
        ResourceNotFoundException.class,
        () -> ali.doDownload(request, new java.io.ByteArrayOutputStream()));

    ArchiveInfo info = ex.getArchiveInfo();
    assertNotNull(info, "ArchiveInfo should be populated when a delete marker is detected");
    assertTrue(info.isArchived());
    assertEquals(priorVersionId, info.getVersionId());
  }

  @Test
  void testDoDownloadByteArray_checkArchived_deletedOnVersionedBucket_throwsWithArchiveInfo() {
    // The ByteArray download path must preserve the same archived-object contract as the
    // OutputStream path: a 404 + x-oss-delete-marker GET resolves the prior version and throws
    // ResourceNotFoundException with ArchiveInfo populated. This guards the shared download()
    // helper so the byte[] overload cannot silently diverge from the streaming overload.
    String key = "deleted-key";
    String priorVersionId = "v-prior-1";

    ServiceException service = mock(ServiceException.class);
    when(service.statusCode()).thenReturn(404);
    when(service.errorCode()).thenReturn("NoSuchKey");
    when(service.headers()).thenReturn(Map.of("x-oss-delete-marker", "true"));
    OperationException op = mock(OperationException.class);
    when(op.getCause()).thenReturn(service);
    when(mockOssClient.getObject(any(GetObjectRequest.class), any(OperationOptions.class)))
        .thenThrow(op);

    ObjectVersion priorVersion = mock(ObjectVersion.class);
    when(priorVersion.versionId()).thenReturn(priorVersionId);
    when(priorVersion.key()).thenReturn(key);
    ListObjectVersionsResult listResult = mock(ListObjectVersionsResult.class);
    when(listResult.versions()).thenReturn(List.of(priorVersion));
    ListObjectVersionsIterable iterable = mock(ListObjectVersionsIterable.class);
    when(iterable.iterator()).thenReturn(List.of(listResult).iterator());
    when(mockOssClient.listObjectVersionsPaginator(any(ListObjectVersionsRequest.class)))
        .thenReturn(iterable);

    DownloadRequest request = DownloadRequest.builder()
        .withKey(key).withCheckArchived(true).build();

    ResourceNotFoundException ex = assertThrows(
        ResourceNotFoundException.class,
        () -> ali.doDownload(request, new ByteArray()));

    ArchiveInfo info = ex.getArchiveInfo();
    assertNotNull(info, "ArchiveInfo should be populated when a delete marker is detected");
    assertTrue(info.isArchived());
    assertEquals(priorVersionId, info.getVersionId());
  }

  @Test
  void testDoDownload_checkArchivedFalse_doesNotListVersionsOrChangeException() {
    // When checkArchived is OFF, the guard must be a complete no-op: no ListObjectVersions
    // call, and the original OSS exception type must propagate unchanged. This protects the
    // single-file download path from any regression introduced by the guard.
    String key = "deleted-key";

    ServiceException service = mock(ServiceException.class);
    when(service.statusCode()).thenReturn(404);
    when(service.errorCode()).thenReturn("NoSuchKey");
    Map<String, String> headers = new java.util.HashMap<>();
    headers.put("x-oss-delete-marker", "true");
    when(service.headers()).thenReturn(headers);
    OperationException op = mock(OperationException.class);
    when(op.getCause()).thenReturn(service);
    when(mockOssClient.getObject(any(GetObjectRequest.class),
        any(OperationOptions.class)))
        .thenThrow(op);

    // checkArchived defaults to false on DownloadRequest.
    DownloadRequest request = DownloadRequest.builder().withKey(key).build();

    // The original OSS-side failure surfaces (the existing path wraps it in RuntimeException);
    // the assertion is that the driver does NOT enrich it with ArchiveInfo and does NOT call
    // listObjectVersions.
    assertThrows(RuntimeException.class,
        () -> ali.doDownload(request, new java.io.ByteArrayOutputStream()));
    verify(mockOssClient, never())
        .listObjectVersionsPaginator(any(ListObjectVersionsRequest.class));
  }

  @Test
  void testDoDownload_checkArchived_neverExisted_doesNotPopulateArchiveInfo() {
    // 404 with NO x-oss-delete-marker header -> the key never existed (vs. was deleted on a
    // versioned bucket). The driver must NOT call ListObjectVersions and must NOT throw a
    // ResourceNotFoundException with archived=true. The conformance test
    // testDownload_checkArchived_neverExisted accepts either a null ArchiveInfo or
    // archived=false; we satisfy it by simply propagating the original exception unchanged.
    String key = "never-existed-key";

    ServiceException service = mock(ServiceException.class);
    when(service.statusCode()).thenReturn(404);
    when(service.errorCode()).thenReturn("NoSuchKey");
    when(service.headers()).thenReturn(new java.util.HashMap<>()); // no delete-marker header
    OperationException op = mock(OperationException.class);
    when(op.getCause()).thenReturn(service);
    when(mockOssClient.getObject(any(GetObjectRequest.class),
        any(OperationOptions.class)))
        .thenThrow(op);

    DownloadRequest request = DownloadRequest.builder()
        .withKey(key).withCheckArchived(true).build();

    // No ResourceNotFoundException with archive info — guard short-circuits and the original
    // 404-driven RuntimeException propagates.
    assertThrows(RuntimeException.class,
        () -> ali.doDownload(request, new java.io.ByteArrayOutputStream()));
    verify(mockOssClient, never())
        .listObjectVersionsPaginator(any(ListObjectVersionsRequest.class));
  }

  @Test
  void testDoDownload_checkArchived_listVersionsFails_propagatesOriginalException() {
    // Best-effort contract: if the delete marker is detected but the follow-up
    // ListObjectVersions call itself fails (network error, permission denied, versioning
    // disabled, throttling), the guard must NOT mask the caller's original download failure
    // with the secondary listing error. The original 404-driven exception must propagate and
    // NO ResourceNotFoundException/ArchiveInfo is produced.
    String key = "deleted-key";

    ServiceException service = mock(ServiceException.class);
    when(service.statusCode()).thenReturn(404);
    when(service.errorCode()).thenReturn("NoSuchKey");
    Map<String, String> headers = new java.util.HashMap<>();
    headers.put("x-oss-delete-marker", "true");
    when(service.headers()).thenReturn(headers);
    OperationException op = mock(OperationException.class);
    when(op.getCause()).thenReturn(service);
    when(mockOssClient.getObject(any(GetObjectRequest.class),
        any(OperationOptions.class)))
        .thenThrow(op);

    // ListObjectVersions paging blows up.
    when(mockOssClient.listObjectVersionsPaginator(any(ListObjectVersionsRequest.class)))
        .thenThrow(new RuntimeException("listObjectVersions failed: permission denied"));

    DownloadRequest request = DownloadRequest.builder()
        .withKey(key).withCheckArchived(true).build();

    // The guard swallows the listing failure and re-throws the ORIGINAL exception (the mocked
    // OperationException), not a ResourceNotFoundException.
    Exception thrown = assertThrows(Exception.class,
        () -> ali.doDownload(request, new java.io.ByteArrayOutputStream()));
    assertFalse(
        thrown instanceof ResourceNotFoundException,
        "listObjectVersions failure must not be reported as an archived ResourceNotFoundException");
  }

  @Test
  void testDoDownload_checkArchived_emptyVersionsPage_propagatesOriginalException() {
    // Delete marker detected, but the paginated listing yields a page with a null versions list
    // (e.g. only delete markers, which live in a separate list). The guard must fall through
    // (no archived=true with a null versionId) and let the original exception propagate.
    String key = "deleted-key";

    ServiceException service = mock(ServiceException.class);
    when(service.statusCode()).thenReturn(404);
    when(service.errorCode()).thenReturn("NoSuchKey");
    Map<String, String> headers = new java.util.HashMap<>();
    headers.put("x-oss-delete-marker", "true");
    when(service.headers()).thenReturn(headers);
    OperationException op = mock(OperationException.class);
    when(op.getCause()).thenReturn(service);
    when(mockOssClient.getObject(any(GetObjectRequest.class),
        any(OperationOptions.class)))
        .thenThrow(op);

    ListObjectVersionsResult emptyPage = mock(ListObjectVersionsResult.class);
    when(emptyPage.versions()).thenReturn(null);
    ListObjectVersionsIterable iterable = mock(ListObjectVersionsIterable.class);
    when(iterable.iterator()).thenReturn(List.of(emptyPage).iterator());
    when(mockOssClient.listObjectVersionsPaginator(any(ListObjectVersionsRequest.class)))
        .thenReturn(iterable);

    DownloadRequest request = DownloadRequest.builder()
        .withKey(key).withCheckArchived(true).build();

    Exception thrown = assertThrows(Exception.class,
        () -> ali.doDownload(request, new java.io.ByteArrayOutputStream()));
    assertFalse(
        thrown instanceof ResourceNotFoundException,
        "An empty versions page must not produce an archived ResourceNotFoundException");
  }

  @Test
  void testDoDownload_checkArchived_noMatchingVersion_propagatesOriginalException() {
    // Delete marker detected, paging returns versions but none whose key matches (e.g. only
    // sibling keys). versionId stays null across all pages, so the guard must fall through
    // rather than throw archived=true with a null versionId.
    String key = "deleted-key";

    ServiceException service = mock(ServiceException.class);
    when(service.statusCode()).thenReturn(404);
    when(service.errorCode()).thenReturn("NoSuchKey");
    Map<String, String> headers = new java.util.HashMap<>();
    headers.put("x-oss-delete-marker", "true");
    when(service.headers()).thenReturn(headers);
    OperationException op = mock(OperationException.class);
    when(op.getCause()).thenReturn(service);
    when(mockOssClient.getObject(any(GetObjectRequest.class),
        any(OperationOptions.class)))
        .thenThrow(op);

    // A version for a DIFFERENT (sibling) key — the exact-key match must skip it.
    ObjectVersion sibling = mock(ObjectVersion.class);
    when(sibling.key()).thenReturn("deleted-key-sibling");
    ListObjectVersionsResult listResult = mock(ListObjectVersionsResult.class);
    when(listResult.versions()).thenReturn(List.of(sibling));
    ListObjectVersionsIterable iterable = mock(ListObjectVersionsIterable.class);
    when(iterable.iterator()).thenReturn(List.of(listResult).iterator());
    when(mockOssClient.listObjectVersionsPaginator(any(ListObjectVersionsRequest.class)))
        .thenReturn(iterable);

    DownloadRequest request = DownloadRequest.builder()
        .withKey(key).withCheckArchived(true).build();

    Exception thrown = assertThrows(Exception.class,
        () -> ali.doDownload(request, new java.io.ByteArrayOutputStream()));
    assertFalse(
        thrown instanceof ResourceNotFoundException,
        "An unresolved versionId must not produce an archived ResourceNotFoundException");
  }

  @Test
  void testDoDownload_checkArchived_versionOnLaterPage_resolvesAcrossPages() {
    // Determinism check: the matching version is on the SECOND page (the first page contains only
    // a sibling key, simulating delete markers / unrelated keys consuming the first page). The
    // paginated walk must cross pages and still resolve the correct prior versionId.
    String key = "deleted-key";
    String priorVersionId = "v-on-page-2";

    ServiceException service = mock(ServiceException.class);
    when(service.statusCode()).thenReturn(404);
    when(service.errorCode()).thenReturn("NoSuchKey");
    Map<String, String> headers = new java.util.HashMap<>();
    headers.put("x-oss-delete-marker", "true");
    when(service.headers()).thenReturn(headers);
    OperationException op = mock(OperationException.class);
    when(op.getCause()).thenReturn(service);
    when(mockOssClient.getObject(any(GetObjectRequest.class),
        any(OperationOptions.class)))
        .thenThrow(op);

    ObjectVersion sibling = mock(ObjectVersion.class);
    when(sibling.key()).thenReturn("deleted-key-sibling");
    ListObjectVersionsResult page1 = mock(ListObjectVersionsResult.class);
    when(page1.versions()).thenReturn(List.of(sibling));

    ObjectVersion match = mock(ObjectVersion.class);
    when(match.key()).thenReturn(key);
    when(match.versionId()).thenReturn(priorVersionId);
    ListObjectVersionsResult page2 = mock(ListObjectVersionsResult.class);
    when(page2.versions()).thenReturn(List.of(match));

    ListObjectVersionsIterable iterable = mock(ListObjectVersionsIterable.class);
    when(iterable.iterator()).thenReturn(List.of(page1, page2).iterator());
    when(mockOssClient.listObjectVersionsPaginator(any(ListObjectVersionsRequest.class)))
        .thenReturn(iterable);

    DownloadRequest request = DownloadRequest.builder()
        .withKey(key).withCheckArchived(true).build();

    ResourceNotFoundException ex = assertThrows(
        ResourceNotFoundException.class,
        () -> ali.doDownload(request, new java.io.ByteArrayOutputStream()));
    ArchiveInfo info = ex.getArchiveInfo();
    assertNotNull(info);
    assertTrue(info.isArchived());
    assertEquals(priorVersionId, info.getVersionId());
  }

  @Test
  void testResolveReadWriteTimeout_socketTimeoutOnly() {
    Duration socketTimeout = Duration.ofSeconds(30);
    assertEquals(
        socketTimeout, OssClientFactory.resolveReadWriteTimeout(null, socketTimeout));
  }

  @Test
  void testResolveReadWriteTimeout_attemptTimeoutTakesPrecedence() {
    RetryConfig retryConfig = RetryConfig.builder().attemptTimeout(3000L).build();
    Duration socketTimeout = Duration.ofSeconds(30);
    assertEquals(
        Duration.ofMillis(3000L),
        OssClientFactory.resolveReadWriteTimeout(retryConfig, socketTimeout));
  }

  @Test
  void testResolveReadWriteTimeout_attemptTimeoutOnly() {
    RetryConfig retryConfig = RetryConfig.builder().attemptTimeout(3000L).build();
    assertEquals(
        Duration.ofMillis(3000L),
        OssClientFactory.resolveReadWriteTimeout(retryConfig, null));
  }

  @Test
  void testResolveReadWriteTimeout_neitherSet_returnsNull() {
    assertNull(OssClientFactory.resolveReadWriteTimeout(null, null));
  }

  @Test
  void testResolveReadWriteTimeout_retryConfigWithoutAttemptTimeout_fallsBackToSocketTimeout() {
    RetryConfig retryConfig = RetryConfig.builder().maxAttempts(5).build();
    Duration socketTimeout = Duration.ofSeconds(30);
    assertEquals(
        socketTimeout,
        OssClientFactory.resolveReadWriteTimeout(retryConfig, socketTimeout));
  }

  // No withClient() — exercises the real buildOSSClient path. Setters are called as statements
  // (not chained) because the base BlobStoreBuilder setters return BlobStoreBuilder, not the Ali
  // subtype.
  private AliBlobStore.Builder newRealClientBuilder() {
    StsCredentials creds = new StsCredentials("key-1", "secret-1", "token-1");
    CredentialsOverrider credsOverrider =
        new CredentialsOverrider.Builder(CredentialsType.SESSION)
            .withSessionCredentials(creds)
            .build();
    AliBlobStore.Builder builder = new AliBlobStore.Builder();
    builder.withBucket("bucket-1");
    builder.withRegion("cn-shanghai");
    builder.withEndpoint(URI.create("https://test.example.com"));
    builder.withProxyEndpoint(URI.create("http://proxy.example.com:80"));
    builder.withCredentialsOverrider(credsOverrider);
    return builder;
  }

  @Test
  void testBuildOSSClient_withConnectionPoolConfig_buildsSuccessfully() {
    // Setting maxConnections/idleConnectionTimeout routes through the explicit-HttpClient path
    // (Apache5HttpClientBuilder.options(...)). Verify the client and store build without error.
    AliBlobStore.Builder builder = newRealClientBuilder();
    builder.withMaxConnections(64);
    builder.withIdleConnectionTimeout(Duration.ofSeconds(45));
    assertNotNull(builder.build());
  }

  @Test
  void testBuildOSSClient_withOnlyMaxConnections_buildsSuccessfully() {
    AliBlobStore.Builder builder = newRealClientBuilder();
    builder.withMaxConnections(64);
    assertNotNull(builder.build());
  }

  @Test
  void testBuildOSSClient_withOnlyIdleConnectionTimeout_buildsSuccessfully() {
    AliBlobStore.Builder builder = newRealClientBuilder();
    builder.withIdleConnectionTimeout(Duration.ofSeconds(45));
    assertNotNull(builder.build());
  }

  @Test
  void testBuildOSSClient_withoutConnectionPoolConfig_buildsSuccessfully() {
    // Neither knob set — the SDK builds its own default client (no behavior change). Building
    // must still succeed; combined with the toHttpClientOptions defaults test this guards the
    // no-op path.
    assertDoesNotThrow(() -> newRealClientBuilder().build());
  }

  @Test
  void testBuildOSSClient_withConnectionPoolConfigAndNoProxy_buildsSuccessfully() {
    // Covers the proxyHost==null branch of the explicit-HttpClient path (no proxy endpoint set).
    StsCredentials creds = new StsCredentials("key-1", "secret-1", "token-1");
    CredentialsOverrider credsOverrider =
        new CredentialsOverrider.Builder(CredentialsType.SESSION)
            .withSessionCredentials(creds)
            .build();
    AliBlobStore.Builder builder = new AliBlobStore.Builder();
    builder.withBucket("bucket-1");
    builder.withRegion("cn-shanghai");
    builder.withEndpoint(URI.create("https://test.example.com"));
    builder.withCredentialsOverrider(credsOverrider);
    builder.withMaxConnections(64);
    builder.withIdleConnectionTimeout(Duration.ofSeconds(45));
    assertNotNull(builder.build());
  }

  @Test
  void testBuildOSSClient_withSocketTimeoutOnly_usesReadWriteTimeoutBranch() {
    // No connection-pool knobs but a socketTimeout set — exercises the
    // else-if readWriteTimeout fallback (default-client path with an explicit timeout).
    AliBlobStore.Builder builder = newRealClientBuilder();
    builder.withSocketTimeout(Duration.ofSeconds(30));
    assertNotNull(builder.build());
  }

  @Test
  void theConstructedClientResolvesTheSupplierCredentialsOnEveryRequest() {
    AtomicInteger resolutions = new AtomicInteger();
    Supplier<StsCredentials> supplier =
        () ->
            new StsCredentials(
                "key" + resolutions.incrementAndGet(),
                "secret",
                "token",
                Instant.now().plusSeconds(3600));
    CredentialsOverrider overrider = mock(CredentialsOverrider.class);
    when(overrider.getType()).thenReturn(CredentialsType.SESSION);
    when(overrider.getSessionCredentialsSupplier()).thenReturn(supplier);
    AliBlobStore.Builder builder = newRealClientBuilder();
    builder.withCredentialsOverrider(overrider);
    PresignedUrlRequest request =
        PresignedUrlRequest.builder()
            .type(PresignedOperation.DOWNLOAD)
            .key("key")
            .duration(Duration.ofMinutes(5))
            .build();

    try (AliBlobStore store = builder.build()) {
      assertEquals(0, resolutions.get());
      // Presigning signs locally with the credentials the client resolves for the request.
      String first = store.doPresign(request).getUrl().toString();
      String second = store.doPresign(request).getUrl().toString();

      assertTrue(first.contains("x-oss-credential=key1%2F"), first);
      assertTrue(second.contains("x-oss-credential=key2%2F"), second);
      assertEquals(2, resolutions.get());
    }
  }
}
