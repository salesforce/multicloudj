package com.salesforce.multicloudj.blob.aws;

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
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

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
import com.salesforce.multicloudj.blob.driver.ObjectLockInfo;
import com.salesforce.multicloudj.blob.driver.ObjectRetentionConfig;
import com.salesforce.multicloudj.blob.driver.PresignedOperation;
import com.salesforce.multicloudj.blob.driver.PresignedUrlRequest;
import com.salesforce.multicloudj.blob.driver.PresignedUrlResponse;
import com.salesforce.multicloudj.blob.driver.RetentionMode;
import com.salesforce.multicloudj.blob.driver.UploadRequest;
import com.salesforce.multicloudj.blob.driver.UploadResponse;
import com.salesforce.multicloudj.common.aws.AwsRequestMetricsPublisher;
import com.salesforce.multicloudj.common.exceptions.ArchiveInfo;
import com.salesforce.multicloudj.common.exceptions.BatchOperationException;
import com.salesforce.multicloudj.common.exceptions.DeadlineExceededException;
import com.salesforce.multicloudj.common.exceptions.FailedPreconditionException;
import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.exceptions.ItemFailure;
import com.salesforce.multicloudj.common.exceptions.ResourceConflictException;
import com.salesforce.multicloudj.common.exceptions.ResourceNotFoundException;
import com.salesforce.multicloudj.common.exceptions.SubstrateSdkException;
import com.salesforce.multicloudj.common.exceptions.UnAuthorizedException;
import com.salesforce.multicloudj.common.exceptions.UnknownException;
import com.salesforce.multicloudj.common.retries.RetryConfig;
import com.salesforce.multicloudj.sts.model.CredentialsOverrider;
import com.salesforce.multicloudj.sts.model.CredentialsType;
import com.salesforce.multicloudj.sts.model.StsCredentials;
import io.opentelemetry.api.OpenTelemetry;
import java.io.BufferedWriter;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.MalformedURLException;
import java.net.URI;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatchers;
import org.mockito.MockedStatic;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.core.exception.ApiCallAttemptTimeoutException;
import software.amazon.awssdk.core.exception.ApiCallTimeoutException;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.core.sync.ResponseTransformer;
import software.amazon.awssdk.http.SdkHttpResponse;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.retries.api.RetryStrategy;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3ClientBuilder;
import software.amazon.awssdk.services.s3.S3ServiceClientConfiguration;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.ChecksumAlgorithm;
import software.amazon.awssdk.services.s3.model.CommonPrefix;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.CopyObjectRequest;
import software.amazon.awssdk.services.s3.model.CopyObjectResponse;
import software.amazon.awssdk.services.s3.model.CopyObjectResult;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectTaggingRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectTaggingResponse;
import software.amazon.awssdk.services.s3.model.DeleteObjectsRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectsResponse;
import software.amazon.awssdk.services.s3.model.GetBucketVersioningRequest;
import software.amazon.awssdk.services.s3.model.GetBucketVersioningResponse;
import software.amazon.awssdk.services.s3.model.GetObjectLegalHoldRequest;
import software.amazon.awssdk.services.s3.model.GetObjectLegalHoldResponse;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.GetObjectRetentionRequest;
import software.amazon.awssdk.services.s3.model.GetObjectRetentionResponse;
import software.amazon.awssdk.services.s3.model.GetObjectTaggingRequest;
import software.amazon.awssdk.services.s3.model.GetObjectTaggingResponse;
import software.amazon.awssdk.services.s3.model.HeadBucketRequest;
import software.amazon.awssdk.services.s3.model.HeadBucketResponse;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.ListObjectVersionsRequest;
import software.amazon.awssdk.services.s3.model.ListObjectVersionsResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.ListPartsRequest;
import software.amazon.awssdk.services.s3.model.ListPartsResponse;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.ObjectIdentifier;
import software.amazon.awssdk.services.s3.model.ObjectLockLegalHold;
import software.amazon.awssdk.services.s3.model.ObjectLockLegalHoldStatus;
import software.amazon.awssdk.services.s3.model.ObjectLockRetention;
import software.amazon.awssdk.services.s3.model.ObjectLockRetentionMode;
import software.amazon.awssdk.services.s3.model.ObjectVersion;
import software.amazon.awssdk.services.s3.model.Part;
import software.amazon.awssdk.services.s3.model.PutObjectLegalHoldRequest;
import software.amazon.awssdk.services.s3.model.PutObjectLegalHoldResponse;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.PutObjectRetentionRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRetentionResponse;
import software.amazon.awssdk.services.s3.model.PutObjectTaggingRequest;
import software.amazon.awssdk.services.s3.model.PutObjectTaggingResponse;
import software.amazon.awssdk.services.s3.model.S3Error;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.S3Object;
import software.amazon.awssdk.services.s3.model.ServerSideEncryption;
import software.amazon.awssdk.services.s3.model.Tag;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;
import software.amazon.awssdk.services.s3.model.UploadPartResponse;
import software.amazon.awssdk.services.s3.paginators.ListObjectVersionsIterable;
import software.amazon.awssdk.services.s3.presigner.S3Presigner;
import software.amazon.awssdk.services.s3.presigner.model.GetObjectPresignRequest;
import software.amazon.awssdk.services.s3.presigner.model.PresignedGetObjectRequest;
import software.amazon.awssdk.services.s3.presigner.model.PresignedPutObjectRequest;
import software.amazon.awssdk.services.s3.presigner.model.PutObjectPresignRequest;

public class AwsBlobStoreTest {

  private MockedStatic<S3Client> s3Client;
  private S3Client mockS3Client;
  private AwsBlobStore aws;
  private final AwsTransformerSupplier transformerSupplier = new AwsTransformerSupplier();

  @BeforeEach
  void setup() {
    S3ClientBuilder mockBuilder = mock(S3ClientBuilder.class);
    when(mockBuilder.region(any())).thenReturn(mockBuilder);

    // Execute the consumer lambda to cover lines 540-549
    doAnswer(
            invocation -> {
              Consumer<ClientOverrideConfiguration.Builder> consumer = invocation.getArgument(0);
              ClientOverrideConfiguration.Builder configBuilder =
                  mock(ClientOverrideConfiguration.Builder.class);
              when(configBuilder.retryStrategy(
                      any(RetryStrategy.class)))
                  .thenReturn(configBuilder);
              when(configBuilder.apiCallAttemptTimeout(any(Duration.class)))
                  .thenReturn(configBuilder);
              when(configBuilder.apiCallTimeout(any(Duration.class))).thenReturn(configBuilder);
              consumer.accept(configBuilder);
              return mockBuilder;
            })
        .when(mockBuilder)
        .overrideConfiguration(any(Consumer.class));

    s3Client = mockStatic(S3Client.class);
    s3Client.when(S3Client::builder).thenReturn(mockBuilder);

    mockS3Client = mock(S3Client.class);
    when(mockBuilder.build()).thenReturn(mockS3Client);
    when(mockBuilder.credentialsProvider(any())).thenReturn(mockBuilder);
    StsCredentials sessionCreds = new StsCredentials("key-1", "secret-1", "token-1");
    CredentialsOverrider credsOverrider =
        new CredentialsOverrider.Builder(CredentialsType.SESSION)
            .withSessionCredentials(sessionCreds)
            .build();

    AwsBlobStore.Builder builder1 = new AwsBlobStore.Builder();
    builder1.withTransformerSupplier(transformerSupplier);
    builder1.withCredentialsOverrider(credsOverrider);
    builder1.withBucket("bucket-1");
    builder1.withRegion("us-east-2");
    builder1.withEndpoint(URI.create("https://blob.endpoint.com"));
    builder1.withProxyEndpoint(URI.create("https://proxy.endpoint.com:443"));
    builder1.withSocketTimeout(Duration.ofMinutes(1));
    builder1.withIdleConnectionTimeout(Duration.ofMinutes(5));
    builder1.withMaxConnections(100);
    aws = builder1.build();
    credsOverrider =
        new CredentialsOverrider.Builder(CredentialsType.ASSUME_ROLE).withRole("some-role").build();
    AwsBlobStore.Builder builder2 = new AwsBlobStore.Builder();
    builder2.withTransformerSupplier(transformerSupplier);
    builder2.withCredentialsOverrider(credsOverrider);
    builder2.withBucket("bucket-1");
    builder2.withRegion("us-east-2");
    aws = builder2.build();
  }

  @AfterEach
  void teardown() {
    if (s3Client != null) {
      s3Client.close();
    }
  }

  @Test
  void testProviderId() {
    assertEquals("aws", aws.getProviderId());
  }

  @Test
  void testShouldConfigureHttpClient() {
    var builderWithProxy =
        new AwsBlobStore.Builder()
            .withTransformerSupplier(transformerSupplier)
            .withBucket("bucket-1")
            .withRegion("us-east-2")
            .withProxyEndpoint(URI.create("https://proxy.endpoint.com:443"));
    assertTrue(AwsBlobStore.shouldConfigureHttpClient((AwsBlobStore.Builder) builderWithProxy));

    var builderWithMaxConnections =
        new AwsBlobStore.Builder()
            .withTransformerSupplier(transformerSupplier)
            .withBucket("bucket-1")
            .withRegion("us-east-2")
            .withMaxConnections(10);
    assertTrue(
        AwsBlobStore.shouldConfigureHttpClient((AwsBlobStore.Builder) builderWithMaxConnections));

    var builderWithSocketTimeout =
        new AwsBlobStore.Builder()
            .withTransformerSupplier(transformerSupplier)
            .withBucket("bucket-1")
            .withRegion("us-east-2")
            .withSocketTimeout(Duration.ofSeconds(10));
    assertTrue(
        AwsBlobStore.shouldConfigureHttpClient((AwsBlobStore.Builder) builderWithSocketTimeout));

    var builderWithIdleConnectionTimeout =
        new AwsBlobStore.Builder()
            .withTransformerSupplier(transformerSupplier)
            .withBucket("bucket-1")
            .withRegion("us-east-2")
            .withIdleConnectionTimeout(Duration.ofSeconds(10));
    assertTrue(
        AwsBlobStore.shouldConfigureHttpClient(
            (AwsBlobStore.Builder) builderWithIdleConnectionTimeout));

    var builderWithUseSystemPropertyProxyValues =
        new AwsBlobStore.Builder()
            .withTransformerSupplier(transformerSupplier)
            .withBucket("bucket-1")
            .withRegion("us-east-2")
            .withUseSystemPropertyProxyValues(false);
    assertTrue(
        AwsBlobStore.shouldConfigureHttpClient(
            (AwsBlobStore.Builder) builderWithUseSystemPropertyProxyValues));

    var builderWithUseEnvVarProxyValues =
        new AwsBlobStore.Builder()
            .withTransformerSupplier(transformerSupplier)
            .withBucket("bucket-1")
            .withRegion("us-east-2")
            .withUseEnvironmentVariableProxyValues(false);
    assertTrue(
        AwsBlobStore.shouldConfigureHttpClient(
            (AwsBlobStore.Builder) builderWithUseEnvVarProxyValues));

    var builderWithNoOverrides =
        new AwsBlobStore.Builder()
            .withTransformerSupplier(transformerSupplier)
            .withBucket("bucket-1")
            .withRegion("us-east-2");
    assertFalse(
        AwsBlobStore.shouldConfigureHttpClient((AwsBlobStore.Builder) builderWithNoOverrides));
  }

  @Test
  void testExceptionHandling() {
    AwsServiceException awsServiceException =
        AwsServiceException.builder()
            .awsErrorDetails(AwsErrorDetails.builder().errorCode("IncompleteSignature").build())
            .build();
    assertInstanceOf(
        UnAuthorizedException.class, aws.mapException(awsServiceException));

    // An expired temporary/STS credential surfaces from S3 as HTTP 400 with error code
    // "ExpiredToken" (and as "ExpiredTokenException" from other AWS services). It must be
    // classified as an auth failure so callers can re-initialize their credential, not a
    // generic UnknownException.
    AwsServiceException expiredToken =
        AwsServiceException.builder()
            .statusCode(400)
            .requestId("req-id")
            .awsErrorDetails(AwsErrorDetails.builder().errorCode("ExpiredToken").build())
            .build();
    assertInstanceOf(UnAuthorizedException.class, aws.mapException(expiredToken));

    AwsServiceException expiredTokenException =
        AwsServiceException.builder()
            .statusCode(400)
            .requestId("req-id")
            .awsErrorDetails(AwsErrorDetails.builder().errorCode("ExpiredTokenException").build())
            .build();
    assertInstanceOf(UnAuthorizedException.class, aws.mapException(expiredTokenException));

    AwsServiceException awsServiceException403NoRequestId =
        AwsServiceException.builder()
            .statusCode(403)
            .requestId(null)
            .awsErrorDetails(AwsErrorDetails.builder().errorCode("AccessDenied").build())
            .build();
    assertInstanceOf(
        UnAuthorizedException.class, aws.mapException(awsServiceException403NoRequestId));

    SdkClientException sdkClientException = SdkClientException.builder().build();
    assertInstanceOf(
        InvalidArgumentException.class, aws.mapException(sdkClientException));

    assertInstanceOf(
        UnknownException.class, aws.mapException(new IOException("Channel is closed")));
    assertInstanceOf(
        FailedPreconditionException.class,
        aws.mapException(buildS3Exception(412, "PreconditionFailed")));
    assertInstanceOf(
        ResourceConflictException.class,
        aws.mapException(buildS3Exception(409, "ConditionalRequestConflict")));
  }

  @Test
  void testAttemptTimeoutMapsToDeadlineExceeded() {
    ApiCallAttemptTimeoutException timeout = ApiCallAttemptTimeoutException.create(9000);

    SubstrateSdkException mapped = aws.mapException(timeout);

    assertInstanceOf(DeadlineExceededException.class, mapped);
    assertSame(timeout, mapped.getCause());
    assertTrue(mapped.isRetryable());
  }

  @Test
  void testCallTimeoutMapsToDeadlineExceeded() {
    ApiCallTimeoutException timeout = ApiCallTimeoutException.create(27000);

    SubstrateSdkException mapped = aws.mapException(timeout);

    assertInstanceOf(DeadlineExceededException.class, mapped);
    assertSame(timeout, mapped.getCause());
    assertTrue(mapped.isRetryable());
  }

  private UploadRequest buildTestUploadRequest() {
    Map<String, String> metadata = Map.of("key-1", "value-1");
    Map<String, String> tags = Map.of("tag-1", "tag-value-1");
    return new UploadRequest.Builder()
        .withKey("object-1")
        .withContentLength(1024)
        .withMetadata(metadata)
        .withTags(tags)
        .build();
  }

  private PutObjectResponse buildMockPutObjectResponse() {
    PutObjectResponse mockResponse = mock(PutObjectResponse.class);
    doReturn("version-1").when(mockResponse).versionId();
    doReturn("etag").when(mockResponse).eTag();
    doReturn(1024L).when(mockResponse).size();
    return mockResponse;
  }

  private S3Exception buildS3Exception(int statusCode, String errorCode) {
    return (S3Exception)
        S3Exception.builder()
            .statusCode(statusCode)
            .message(errorCode)
            .awsErrorDetails(AwsErrorDetails.builder().errorCode(errorCode).build())
            .build();
  }

  @Test
  void testDoUploadInputStream() {
    doReturn(buildMockPutObjectResponse())
        .when(mockS3Client)
        .putObject((PutObjectRequest) any(), (RequestBody) any());
    verifyUploadTestResults(aws.doUpload(buildTestUploadRequest(), mock(InputStream.class)));
  }

  @Test
  void testDoUploadInputStreamWithoutContentLength() throws java.io.IOException {
    // contentLength is optional on UploadRequest; when omitted, the request body handed to the
    // S3 client must be an unknown-length stream, not a zero-length body.
    doReturn(buildMockPutObjectResponse())
        .when(mockS3Client)
        .putObject((PutObjectRequest) any(), (RequestBody) any());

    byte[] content = "payload-without-content-length".getBytes();
    UploadRequest uploadRequest = new UploadRequest.Builder().withKey("object-1").build();

    UploadResponse response =
        aws.doUpload(uploadRequest, new java.io.ByteArrayInputStream(content));
    assertEquals("object-1", response.getKey());

    org.mockito.ArgumentCaptor<RequestBody> captor =
        org.mockito.ArgumentCaptor.forClass(RequestBody.class);
    verify(mockS3Client).putObject((PutObjectRequest) any(), captor.capture());
    RequestBody captured = captor.getValue();
    assertFalse(
        captured.optionalContentLength().isPresent(),
        "RequestBody must report unknown length when contentLength is not supplied");
    try (InputStream streamed = captured.contentStreamProvider().newStream()) {
      assertArrayEquals(content, streamed.readAllBytes());
    }
  }

  @Test
  void testDoUploadByteArray() {
    doReturn(buildMockPutObjectResponse())
        .when(mockS3Client)
        .putObject((PutObjectRequest) any(), (RequestBody) any());
    verifyUploadTestResults(aws.doUpload(buildTestUploadRequest(), new byte[1024]));
  }

  @Test
  void testDoUploadCreateIfAbsentCollisionPropagatesNativeException() {
    S3Exception collision = buildS3Exception(412, "PreconditionFailed");
    doThrow(collision)
        .when(mockS3Client)
        .putObject(any(PutObjectRequest.class), any(RequestBody.class));
    UploadRequest request =
        buildTestUploadRequest().toBuilder().withCreateIfAbsent(true).build();

    S3Exception thrown =
        assertThrows(
            S3Exception.class,
            () -> aws.doUpload(request, new byte[1024]));

    assertEquals(collision, thrown);
  }

  @Test
  void testDoUploadFile() throws IOException {
    doReturn(buildMockPutObjectResponse())
        .when(mockS3Client)
        .putObject((PutObjectRequest) any(), (RequestBody) any());
    Path path = null;
    try {
      path = Files.createTempFile("tempFile", ".txt");
      try (BufferedWriter writer = Files.newBufferedWriter(path)) {
        writer.write(new char[1024]);
      }
      verifyUploadTestResults(aws.doUpload(buildTestUploadRequest(), path.toFile()));
    } finally {
      // Clean up temp file even if test fails
      if (path != null) {
        try {
          Files.deleteIfExists(path);
        } catch (IOException e) {
          Assertions.fail();
        }
      }
    }
  }

  @Test
  void testDoUploadPath() throws IOException {
    doReturn(buildMockPutObjectResponse())
        .when(mockS3Client)
        .putObject((PutObjectRequest) any(), (RequestBody) any());
    Path path = null;
    try {
      path = Files.createTempFile("tempFile", ".txt");
      try (BufferedWriter writer = Files.newBufferedWriter(path)) {
        writer.write(new char[1024]);
      }
      verifyUploadTestResults(aws.doUpload(buildTestUploadRequest(), path));
    } finally {
      // Clean up temp file even if test fails
      if (path != null) {
        try {
          Files.deleteIfExists(path);
        } catch (IOException e) {
          Assertions.fail();
        }
      }
    }
  }

  @Test
  void testDoUploadWithChecksumCRC32C() {
    // Create mock response with CRC32C checksum
    PutObjectResponse mockResponse = mock(PutObjectResponse.class);
    doReturn("version-1").when(mockResponse).versionId();
    doReturn("etag").when(mockResponse).eTag();
    doReturn("AAAAAA==").when(mockResponse).checksumCRC32C();
    doReturn(mockResponse)
        .when(mockS3Client)
        .putObject((PutObjectRequest) any(), (RequestBody) any());

    // Create upload request with checksum (AWS uses CRC32C)
    UploadRequest uploadRequest =
        UploadRequest.builder()
            .withKey("object-1")
            .withContentLength(1024)
            .withChecksumValue("AAAAAA==")
            .build();

    // Execute upload
    UploadResponse uploadResponse = aws.doUpload(uploadRequest, new byte[1024]);

    // Verify CRC32C checksum was set in request
    ArgumentCaptor<PutObjectRequest> requestCaptor =
        ArgumentCaptor.forClass(PutObjectRequest.class);
    verify(mockS3Client, times(1)).putObject(requestCaptor.capture(), (RequestBody) any());
    PutObjectRequest actualRequest = requestCaptor.getValue();
    assertEquals(
        ChecksumAlgorithm.CRC32_C,
        actualRequest.checksumAlgorithm());
    assertEquals("AAAAAA==", actualRequest.checksumCRC32C());

    // Verify checksum in response
    assertEquals("AAAAAA==", uploadResponse.getChecksumValue());
  }

  void verifyUploadTestResults(UploadResponse uploadResponse) {

    // Verify the parameters passed into the SDK
    ArgumentCaptor<PutObjectRequest> putObjectRequestCaptor =
        ArgumentCaptor.forClass(PutObjectRequest.class);
    ArgumentCaptor<RequestBody> requestBodyCaptor = ArgumentCaptor.forClass(RequestBody.class);
    verify(mockS3Client, times(1))
        .putObject(putObjectRequestCaptor.capture(), requestBodyCaptor.capture());
    PutObjectRequest actualPutObjectRequest = putObjectRequestCaptor.getValue();
    assertEquals("bucket-1", actualPutObjectRequest.bucket());
    assertEquals("object-1", actualPutObjectRequest.key());
    assertEquals("value-1", actualPutObjectRequest.metadata().get("key-1"));
    assertEquals("tag-1=tag-value-1", actualPutObjectRequest.tagging());
    RequestBody actualRequestBody = requestBodyCaptor.getValue();
    assertTrue(actualRequestBody.optionalContentLength().isPresent());
    assertEquals(1024L, actualRequestBody.optionalContentLength().get());

    // Verify the mapping of the response into the UploadResponse object
    assertEquals("object-1", uploadResponse.getKey());
    assertEquals("version-1", uploadResponse.getVersionId());
    assertEquals("etag", uploadResponse.getETag());
  }

  private DownloadRequest buildTestDownloadRequest() {
    return new DownloadRequest.Builder()
        .withKey("object-1")
        .withVersionId("version-1")
        .withRange(10L, 110L)
        .build();
  }

  private void setupMockGetObjectResponse(Instant now, Boolean getBytes) {
    Map<String, String> metadataMap = Map.of("key1", "value1", "key2", "value2");
    GetObjectResponse getObjectResponse = mock(GetObjectResponse.class);
    doReturn("version-1").when(getObjectResponse).versionId();
    doReturn("etag1").when(getObjectResponse).eTag();
    doReturn(now).when(getObjectResponse).lastModified();
    doReturn(metadataMap).when(getObjectResponse).metadata();
    doReturn(100L).when(getObjectResponse).contentLength();

    ResponseBytes<GetObjectResponse> responseBytes = mock(ResponseBytes.class);
    doReturn("downloadedData".getBytes()).when(responseBytes).asByteArray();
    doReturn(getObjectResponse).when(responseBytes).response();

    if (getBytes) {
      // For toBytes transformer, return ResponseBytes
      doReturn(responseBytes)
          .when(mockS3Client)
          .getObject(
              any(GetObjectRequest.class),
              ArgumentMatchers.<ResponseTransformer<GetObjectResponse, ?>>any());
    } else {
      // For other transformers (toOutputStream, toFile, etc.), return GetObjectResponse
      doReturn(getObjectResponse)
          .when(mockS3Client)
          .getObject(
              any(GetObjectRequest.class),
              ArgumentMatchers.<ResponseTransformer<GetObjectResponse, ?>>any());
    }

    ResponseInputStream<GetObjectResponse> responseInputStream = mock(ResponseInputStream.class);
    try {
      doReturn("downloadedDataFromStream".getBytes()).when(responseInputStream).readAllBytes();
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
    doReturn(responseInputStream).when(mockS3Client).getObject(any(GetObjectRequest.class));
    doReturn(getObjectResponse).when(responseInputStream).response();
  }

  @Test
  void testDoDownloadOutputStream() {
    OutputStream mockContent = mock(OutputStream.class);
    Instant now = Instant.now();
    setupMockGetObjectResponse(now, false);
    DownloadResponse response = aws.doDownload(buildTestDownloadRequest(), mockContent);
    verifyDownloadTestResults(response, now, true);
  }

  @Test
  void testDoDownloadByteArrayWrapper() {
    ByteArray byteArray = new ByteArray();
    Instant now = Instant.now();
    setupMockGetObjectResponse(now, true);
    verifyDownloadTestResults(aws.doDownload(buildTestDownloadRequest(), byteArray), now, true);
    assertEquals("downloadedData", new String(byteArray.getBytes()));
  }

  @Test
  void testDoDownloadFile() {
    Instant now = Instant.now();
    setupMockGetObjectResponse(now, false);
    Path path = Path.of("tempFile.txt");
    try {
      Files.deleteIfExists(path);
      verifyDownloadTestResults(
          aws.doDownload(buildTestDownloadRequest(), path.toFile()), now, true);
    } catch (IOException e) {
      Assertions.fail();
    } finally {
      try {
        Files.deleteIfExists(path);
      } catch (IOException e) {
        Assertions.fail();
      }
    }
  }

  @Test
  void testDoDownloadPath() {
    Instant now = Instant.now();
    setupMockGetObjectResponse(now, false);
    Path path = Path.of("tempPath.txt");
    try {
      Files.deleteIfExists(path);
      verifyDownloadTestResults(aws.doDownload(buildTestDownloadRequest(), path), now, true);
    } catch (IOException e) {
      Assertions.fail();
    } finally {
      try {
        Files.deleteIfExists(path);
      } catch (IOException e) {
        Assertions.fail();
      }
    }
  }

  @Test
  void testDoDownloadPath_WithCreateParentPath() throws IOException {
    Instant now = Instant.now();
    setupMockGetObjectResponse(now, false);

    Path rootPath = Path.of("tempCreateParentRoot");
    try {
      Files.createDirectories(rootPath);
      DownloadRequest request =
          DownloadRequest.builder()
              .withKey("prefix-a/prefix-b/object-1")
              .withVersionId("version-1")
              .withRange(10L, 110L)
              .withCreateParentPath(true)
              .build();
      DownloadResponse response = aws.doDownload(request, rootPath);
      assertEquals("prefix-a/prefix-b/object-1", response.getKey());
      // Verify the intermediate parent directories were created.
      assertTrue(Files.exists(rootPath.resolve("prefix-a/prefix-b")));
    } finally {
      Files.deleteIfExists(rootPath.resolve("prefix-a/prefix-b/object-1"));
      Files.deleteIfExists(rootPath.resolve("prefix-a/prefix-b"));
      Files.deleteIfExists(rootPath.resolve("prefix-a"));
      Files.deleteIfExists(rootPath);
    }
  }

  @Test
  void testDoDownloadInputStream() {
    Instant now = Instant.now();
    setupMockGetObjectResponse(now, false);
    DownloadResponse response = aws.download(buildTestDownloadRequest());
    verifyDownloadTestResults(response, now, false);
    try {
      assertArrayEquals(
          "downloadedDataFromStream".getBytes(), response.getInputStream().readAllBytes());
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
  }

  void verifyDownloadTestResults(DownloadResponse response, Instant now, Boolean responseTransfer) {

    ArgumentCaptor<GetObjectRequest> getObjectRequestCaptor =
        ArgumentCaptor.forClass(GetObjectRequest.class);
    if (responseTransfer) {
      verify(mockS3Client, times(1))
          .getObject(
              getObjectRequestCaptor.capture(),
              (ResponseTransformer<GetObjectResponse, Object>) any());
    } else {
      verify(mockS3Client, times(1)).getObject(getObjectRequestCaptor.capture());
    }
    GetObjectRequest actualGetObjectRequest = getObjectRequestCaptor.getValue();
    assertEquals("bucket-1", actualGetObjectRequest.bucket());
    assertEquals("object-1", actualGetObjectRequest.key());
    assertEquals("version-1", actualGetObjectRequest.versionId());
    assertEquals("bytes=10-110", actualGetObjectRequest.range());

    // Verify the response data is properly mapped into the DownloadResponse object
    assertEquals("object-1", response.getKey());
    assertEquals("object-1", response.getMetadata().getKey());
    assertEquals("version-1", response.getMetadata().getVersionId());
    assertEquals("etag1", response.getMetadata().getETag());
    assertEquals(now, response.getMetadata().getLastModified());
    assertEquals(Map.of("key1", "value1", "key2", "value2"), response.getMetadata().getMetadata());
    assertEquals(100, response.getMetadata().getObjectSize());
  }

  @Test
  void testDoDelete() {
    aws.doDelete("object-1", "version-1");

    ArgumentCaptor<DeleteObjectRequest> deleteObjectRequestCaptor =
        ArgumentCaptor.forClass(DeleteObjectRequest.class);
    verify(mockS3Client, times(1)).deleteObject(deleteObjectRequestCaptor.capture());
    DeleteObjectRequest actualDeleteObjectRequest = deleteObjectRequestCaptor.getValue();
    assertEquals("object-1", actualDeleteObjectRequest.key());
    assertEquals("bucket-1", actualDeleteObjectRequest.bucket());
  }

  @Test
  void testDoBulkDelete() {
    List<BlobIdentifier> objects =
        List.of(
            new BlobIdentifier("object-1", "version-1"),
            new BlobIdentifier("object-2", "version-2"),
            new BlobIdentifier("object-3", "version-3"));
    when(mockS3Client.deleteObjects(any(DeleteObjectsRequest.class)))
        .thenReturn(DeleteObjectsResponse.builder().build());
    aws.doDelete(objects);

    ArgumentCaptor<DeleteObjectsRequest> deleteObjectsRequestCaptor =
        ArgumentCaptor.forClass(DeleteObjectsRequest.class);
    verify(mockS3Client, times(1)).deleteObjects(deleteObjectsRequestCaptor.capture());
    DeleteObjectsRequest actualDeleteObjectsRequest = deleteObjectsRequestCaptor.getValue();
    assertEquals("bucket-1", actualDeleteObjectsRequest.bucket());

    Map<String, String> objectsMap =
        objects.stream()
            .collect(Collectors.toMap(BlobIdentifier::getKey, BlobIdentifier::getVersionId));

    List<ObjectIdentifier> identifiers = actualDeleteObjectsRequest.delete().objects();
    for (ObjectIdentifier objectIdentifier : identifiers) {
      assertEquals(objectsMap.get(objectIdentifier.key()), objectIdentifier.versionId());
    }
  }

  private static S3Error deleteError(String key, String versionId, String code) {
    return S3Error.builder()
        .key(key)
        .versionId(versionId)
        .code(code)
        .message("detail for " + key)
        .build();
  }

  @Test
  void testDoBulkDelete_AlreadyAbsentErrorsCountAsDeleted() {
    when(mockS3Client.deleteObjects(any(DeleteObjectsRequest.class)))
        .thenReturn(
            DeleteObjectsResponse.builder()
                .errors(
                    deleteError("object-1", null, "NoSuchKey"),
                    deleteError("object-2", "version-2", "NoSuchVersion"))
                .build());

    aws.doDelete(
        List.of(new BlobIdentifier("object-1", null), new BlobIdentifier("object-2", "version-2")));

    verify(mockS3Client, times(1)).deleteObjects(any(DeleteObjectsRequest.class));
  }

  @Test
  void testDoBulkDelete_OtherErrorsThrowWithFailedKeys() {
    when(mockS3Client.deleteObjects(any(DeleteObjectsRequest.class)))
        .thenReturn(
            DeleteObjectsResponse.builder()
                .errors(
                    deleteError("object-1", null, "NoSuchKey"),
                    deleteError("object-2", "version-2", "AccessDenied"),
                    deleteError("object-3", null, "InternalError"))
                .build());

    BatchOperationException e =
        assertThrows(
            BatchOperationException.class,
            () ->
                aws.doDelete(
                    List.of(
                        new BlobIdentifier("object-1", null),
                        new BlobIdentifier("object-2", "version-2"),
                        new BlobIdentifier("object-3", null))));

    assertEquals(List.of("object-2", "object-3"), e.getFailedItemIds());
    ItemFailure denied = e.getFailures().get(0);
    assertEquals(
        Map.of(BlobIdentifier.VERSION_ID_ATTRIBUTE, "version-2"), denied.getAttributes());
    assertEquals(UnAuthorizedException.class, denied.getException().getClass());
    assertTrue(denied.getException().getMessage().contains("detail for object-2"));
    assertFalse(denied.isRetryable());
    assertTrue(e.getFailures().get(1).getAttributes().isEmpty());
    assertTrue(e.getFailures().get(1).isRetryable());
    assertFalse(e.isRetryable());
    assertFalse(e.getMessage().contains("detail for"));
  }

  @Test
  void testDoBulkDelete_TransientCodesAreRetryable() {
    when(mockS3Client.deleteObjects(any(DeleteObjectsRequest.class)))
        .thenReturn(
            DeleteObjectsResponse.builder()
                .errors(
                    deleteError("object-1", null, "InternalError"),
                    deleteError("object-2", null, "SlowDown"),
                    deleteError("object-3", null, "ServiceUnavailable"))
                .build());

    BatchOperationException e =
        assertThrows(
            BatchOperationException.class,
            () ->
                aws.doDelete(
                    List.of(
                        new BlobIdentifier("object-1", null),
                        new BlobIdentifier("object-2", null),
                        new BlobIdentifier("object-3", null))));

    assertEquals(List.of("object-1", "object-2", "object-3"), e.getFailedItemIds());
    assertTrue(e.getFailures().stream().allMatch(ItemFailure::isRetryable));
    assertTrue(e.isRetryable());
  }

  @Test
  void testDoBulkDelete_UnmappedCodeIsPlainNonRetryableException() {
    when(mockS3Client.deleteObjects(any(DeleteObjectsRequest.class)))
        .thenReturn(
            DeleteObjectsResponse.builder()
                .errors(deleteError("object-1", null, "SomethingNew"))
                .build());

    BatchOperationException e =
        assertThrows(
            BatchOperationException.class,
            () -> aws.doDelete(List.of(new BlobIdentifier("object-1", null))));

    ItemFailure failure = e.getFailures().get(0);
    assertEquals(SubstrateSdkException.class, failure.getException().getClass());
    assertFalse(failure.isRetryable());
    assertFalse(e.isRetryable());
  }

  @Test
  void testDoBulkDelete_RequestLevelFailurePropagatesUnchanged() {
    S3Exception failure = (S3Exception) S3Exception.builder().message("request failed").build();
    when(mockS3Client.deleteObjects(any(DeleteObjectsRequest.class))).thenThrow(failure);

    S3Exception thrown =
        assertThrows(
            S3Exception.class, () -> aws.doDelete(List.of(new BlobIdentifier("object-1", null))));

    assertSame(failure, thrown);
  }

  @Test
  void testDoBulkDelete_ErrorWithoutCodeThrowsBatchOperationExceptionWithKey() {
    when(mockS3Client.deleteObjects(any(DeleteObjectsRequest.class)))
        .thenReturn(
            DeleteObjectsResponse.builder()
                .errors(
                    deleteError("object-1", null, null),
                    deleteError("object-2", null, "NoSuchKey"))
                .build());

    BatchOperationException e =
        assertThrows(
            BatchOperationException.class,
            () ->
                aws.doDelete(
                    List.of(
                        new BlobIdentifier("object-1", null),
                        new BlobIdentifier("object-2", null))));

    assertEquals(List.of("object-1"), e.getFailedItemIds());
    assertEquals(SubstrateSdkException.class, e.getFailures().get(0).getException().getClass());
    assertFalse(e.getFailures().get(0).isRetryable());
  }

  @Test
  void testDoBulkDelete_ErrorWithoutKeyIsNotDropped() {
    when(mockS3Client.deleteObjects(any(DeleteObjectsRequest.class)))
        .thenReturn(
            DeleteObjectsResponse.builder()
                .errors(S3Error.builder().code("AccessDenied").message("no key").build())
                .build());

    IllegalStateException e =
        assertThrows(
            IllegalStateException.class,
            () -> aws.doDelete(List.of(new BlobIdentifier("object-1", null))));

    assertTrue(e.getMessage().contains("AccessDenied"));
  }

  @Test
  void testMapException_BatchOperationExceptionPassesThrough() {
    BatchOperationException failure =
        new BatchOperationException(
            List.of(new ItemFailure("object-1", new UnAuthorizedException("denied"))));

    assertSame(failure, aws.mapException(failure));
  }

  @Test
  void testDoCopy() {

    Instant now = Instant.now();
    CopyObjectResult mockResult = mock(CopyObjectResult.class);
    doReturn("eTag-1").when(mockResult).eTag();
    doReturn(now).when(mockResult).lastModified();

    CopyObjectResponse mockResponse = mock(CopyObjectResponse.class);
    doReturn(mockResult).when(mockResponse).copyObjectResult();
    doReturn("copyVersion-1").when(mockResponse).versionId();

    when(mockS3Client.copyObject((CopyObjectRequest) any())).thenReturn(mockResponse);

    CopyRequest copyRequest =
        CopyRequest.builder()
            .srcKey("src-object-1")
            .srcVersionId("version-1")
            .destBucket("dest-bucket-1")
            .destKey("dest-object-1")
            .build();

    CopyResponse copyResponse = aws.doCopy(copyRequest);

    assertEquals("dest-object-1", copyResponse.getKey());
    assertEquals("copyVersion-1", copyResponse.getVersionId());
    assertEquals("eTag-1", copyResponse.getETag());
    assertEquals(now, copyResponse.getLastModified());

    ArgumentCaptor<CopyObjectRequest> copyObjectRequestCaptor =
        ArgumentCaptor.forClass(CopyObjectRequest.class);
    verify(mockS3Client, times(1)).copyObject(copyObjectRequestCaptor.capture());
    CopyObjectRequest actualCopyObjectRequest = copyObjectRequestCaptor.getValue();
    assertEquals("bucket-1", actualCopyObjectRequest.sourceBucket());
    assertEquals("src-object-1", actualCopyObjectRequest.sourceKey());
    assertEquals("version-1", actualCopyObjectRequest.sourceVersionId());
    assertEquals("dest-bucket-1", actualCopyObjectRequest.destinationBucket());
    assertEquals("dest-object-1", actualCopyObjectRequest.destinationKey());
  }

  @Test
  void testDoCopyFrom() {

    Instant now = Instant.now();
    CopyObjectResult mockResult = mock(CopyObjectResult.class);
    doReturn("eTag-1").when(mockResult).eTag();
    doReturn(now).when(mockResult).lastModified();

    CopyObjectResponse mockResponse = mock(CopyObjectResponse.class);
    doReturn(mockResult).when(mockResponse).copyObjectResult();
    doReturn("copyVersion-1").when(mockResponse).versionId();

    when(mockS3Client.copyObject((CopyObjectRequest) any())).thenReturn(mockResponse);

    CopyFromRequest copyFromRequest =
        CopyFromRequest.builder()
            .srcBucket("src-bucket-1")
            .srcKey("src-object-1")
            .srcVersionId("version-1")
            .destKey("dest-object-1")
            .build();

    CopyResponse copyResponse = aws.doCopyFrom(copyFromRequest);

    assertEquals("dest-object-1", copyResponse.getKey());
    assertEquals("copyVersion-1", copyResponse.getVersionId());
    assertEquals("eTag-1", copyResponse.getETag());
    assertEquals(now, copyResponse.getLastModified());

    ArgumentCaptor<CopyObjectRequest> copyObjectRequestCaptor =
        ArgumentCaptor.forClass(CopyObjectRequest.class);
    verify(mockS3Client, times(1)).copyObject(copyObjectRequestCaptor.capture());
    CopyObjectRequest actualCopyObjectRequest = copyObjectRequestCaptor.getValue();
    assertEquals("src-bucket-1", actualCopyObjectRequest.sourceBucket());
    assertEquals("src-object-1", actualCopyObjectRequest.sourceKey());
    assertEquals("version-1", actualCopyObjectRequest.sourceVersionId());
    assertEquals("bucket-1", actualCopyObjectRequest.destinationBucket());
    assertEquals("dest-object-1", actualCopyObjectRequest.destinationKey());
  }

  @Test
  void testDoGetMetadata() {
    Instant now = Instant.now();
    Map<String, String> metadataMap = Map.of("key1", "value1", "key2", "value2");
    HeadObjectResponse mockResponse = mock(HeadObjectResponse.class);
    when(mockResponse.versionId()).thenReturn("v1");
    when(mockResponse.eTag()).thenReturn("\"5d41402abc4b2a76b9719d911017c592\"");
    when(mockResponse.contentLength()).thenReturn(1024L);
    when(mockResponse.metadata()).thenReturn(metadataMap);
    when(mockResponse.lastModified()).thenReturn(now);
    when(mockS3Client.headObject((HeadObjectRequest) any())).thenReturn(mockResponse);

    BlobMetadata metadata = aws.doGetMetadata("object-1", "v1");
    ArgumentCaptor<HeadObjectRequest> headObjectRequestCaptor =
        ArgumentCaptor.forClass(HeadObjectRequest.class);
    verify(mockS3Client, times(1)).headObject(headObjectRequestCaptor.capture());
    HeadObjectRequest actualHeadObjectRequest = headObjectRequestCaptor.getValue();
    assertEquals("object-1", actualHeadObjectRequest.key());
    assertEquals("v1", actualHeadObjectRequest.versionId());
    assertEquals("bucket-1", actualHeadObjectRequest.bucket());
    assertEquals("object-1", metadata.getKey());
    assertEquals("v1", metadata.getVersionId());
    assertEquals("\"5d41402abc4b2a76b9719d911017c592\"", metadata.getETag());
    assertEquals(1024L, metadata.getObjectSize());
    assertEquals(metadataMap, metadata.getMetadata());
    assertEquals(now, metadata.getLastModified());
    byte[] expectedMd5 = {93, 65, 64, 42, -68, 75, 42, 118, -71, 113, -99, -111, 16, 23, -59, -110};
    assertArrayEquals(expectedMd5, metadata.getMd5());
  }

  @Test
  void testBadETag() {
    HeadObjectResponse mockResponse = mock(HeadObjectResponse.class);
    when(mockS3Client.headObject((HeadObjectRequest) any())).thenReturn(mockResponse);

    // eTag is null
    when(mockResponse.eTag()).thenReturn(null);
    BlobMetadata metadata = aws.doGetMetadata("object-1", "v1");
    assertArrayEquals(new byte[0], metadata.getMd5());

    // eTag's length < 2
    when(mockResponse.eTag()).thenReturn("b");
    metadata = aws.doGetMetadata("object-1", "v1");
    assertArrayEquals(new byte[0], metadata.getMd5());

    // eTag does not begin with double-quote
    when(mockResponse.eTag()).thenReturn("5d41402abc4b2a76b9719d911017c592\"");
    metadata = aws.doGetMetadata("object-1", "v1");
    assertArrayEquals(new byte[0], metadata.getMd5());

    // eTag does not end with double-quote
    when(mockResponse.eTag()).thenReturn("\"5d41402abc4b2a76b9719d911017c592");
    metadata = aws.doGetMetadata("object-1", "v1");
    assertArrayEquals(new byte[0], metadata.getMd5());
  }

  @Test
  void testDoListEmpty() {
    ListBlobsRequest request = new ListBlobsRequest.Builder().build();
    ListObjectsV2Response mockResponse = mock(ListObjectsV2Response.class);
    when(mockS3Client.listObjectsV2((ListObjectsV2Request) any())).thenReturn(mockResponse);

    Iterator<BlobInfo> iterator = aws.doList(request);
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
    ListObjectsV2Response mockResponse = mock(ListObjectsV2Response.class);
    when(mockS3Client.listObjectsV2((ListObjectsV2Request) any())).thenReturn(mockResponse);
    populateList(mockResponse);

    Iterator<BlobInfo> iterator = aws.doList(request);
    assertNotNull(iterator);

    int count = 1;
    while (iterator.hasNext()) {
      BlobInfo blobInfo = iterator.next();
      int current = count++;
      assertEquals("key-" + current, blobInfo.getKey());
      assertEquals(current, blobInfo.getObjectSize());
    }
  }

  private void populateList(ListObjectsV2Response mockResponse) {
    List<S3Object> list =
        IntStream.range(1, 100).mapToObj(this::mockObject).collect(Collectors.toList());
    when(mockResponse.contents()).thenReturn(list);
    when(mockResponse.commonPrefixes()).thenReturn(List.of());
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

    ListObjectsV2Response mockResponse = mock(ListObjectsV2Response.class);
    when(mockS3Client.listObjectsV2((ListObjectsV2Request) any())).thenReturn(mockResponse);
    populateList(mockResponse);
    when(mockResponse.isTruncated()).thenReturn(true);
    when(mockResponse.nextContinuationToken()).thenReturn("next-page-token");

    ListBlobsPageResponse response = aws.listPage(request);

    // Verify the request is mapped to the SDK
    ArgumentCaptor<ListObjectsV2Request> requestCaptor =
        ArgumentCaptor.forClass(ListObjectsV2Request.class);
    verify(mockS3Client, times(1)).listObjectsV2(requestCaptor.capture());
    ListObjectsV2Request actualRequest = requestCaptor.getValue();
    assertEquals("bucket-1", actualRequest.bucket());
    assertEquals("abc", actualRequest.prefix());
    assertEquals("/", actualRequest.delimiter());
    assertEquals("next-token", actualRequest.continuationToken());
    assertEquals(50, actualRequest.maxKeys());

    // Verify the response is mapped back properly
    assertNotNull(response);
    assertEquals(99, response.getBlobs().size()); // 1 to 99
    assertEquals(true, response.isTruncated());
    assertEquals("next-page-token", response.getNextPageToken());
    assertEquals(List.of(), response.getCommonPrefixes());

    // Verify first and last blob
    assertEquals("key-1", response.getBlobs().get(0).getKey());
    assertEquals(1, response.getBlobs().get(0).getObjectSize());
    assertEquals("key-99", response.getBlobs().get(98).getKey());
    assertEquals(99, response.getBlobs().get(98).getObjectSize());
  }

  @Test
  void testDoListPageEmpty() {
    ListBlobsPageRequest request = ListBlobsPageRequest.builder().build();
    ListObjectsV2Response mockResponse = mock(ListObjectsV2Response.class);
    when(mockS3Client.listObjectsV2((ListObjectsV2Request) any())).thenReturn(mockResponse);
    when(mockResponse.contents()).thenReturn(List.of());
    when(mockResponse.commonPrefixes()).thenReturn(List.of());
    when(mockResponse.isTruncated()).thenReturn(false);
    when(mockResponse.nextContinuationToken()).thenReturn(null);

    ListBlobsPageResponse response = aws.listPage(request);

    assertNotNull(response);
    assertEquals(0, response.getBlobs().size());
    assertEquals(List.of(), response.getCommonPrefixes());
    assertFalse(response.isTruncated());
    assertNull(response.getNextPageToken());
  }

  @Test
  void testDoListPage_WithCommonPrefixes() {
    ListBlobsPageRequest request =
        ListBlobsPageRequest.builder().withDelimiter("/").build();

    List<CommonPrefix> awsPrefixes = List.of(
        CommonPrefix.builder().prefix("dir1/").build(),
        CommonPrefix.builder().prefix("dir2/").build());

    ListObjectsV2Response mockResponse = mock(ListObjectsV2Response.class);
    when(mockS3Client.listObjectsV2((ListObjectsV2Request) any())).thenReturn(mockResponse);
    when(mockResponse.contents()).thenReturn(List.of());
    when(mockResponse.commonPrefixes()).thenReturn(awsPrefixes);
    when(mockResponse.isTruncated()).thenReturn(false);
    when(mockResponse.nextContinuationToken()).thenReturn(null);

    ListBlobsPageResponse response = aws.listPage(request);

    assertNotNull(response);
    assertEquals(0, response.getBlobs().size());
    assertEquals(List.of("dir1/", "dir2/"), response.getCommonPrefixes());
    assertFalse(response.isTruncated());
  }

  @Test
  void testDoListPage_WithBothBlobsAndPrefixes() {
    ListBlobsPageRequest request =
        ListBlobsPageRequest.builder().withDelimiter("/").build();

    List<S3Object> blobs = List.of(
        S3Object.builder().key("root.txt").size(100L).build());
    List<CommonPrefix> awsPrefixes = List.of(
        CommonPrefix.builder().prefix("dir1/").build());

    ListObjectsV2Response mockResponse = mock(ListObjectsV2Response.class);
    when(mockS3Client.listObjectsV2((ListObjectsV2Request) any())).thenReturn(mockResponse);
    when(mockResponse.contents()).thenReturn(blobs);
    when(mockResponse.commonPrefixes()).thenReturn(awsPrefixes);
    when(mockResponse.isTruncated()).thenReturn(false);
    when(mockResponse.nextContinuationToken()).thenReturn(null);

    ListBlobsPageResponse response = aws.listPage(request);

    assertNotNull(response);
    assertEquals(1, response.getBlobs().size());
    assertEquals("root.txt", response.getBlobs().get(0).getKey());
    assertEquals(List.of("dir1/"), response.getCommonPrefixes());
  }

  @Test
  void testDoListPage_WithOnlyPrefixes() {
    ListBlobsPageRequest request =
        ListBlobsPageRequest.builder().withDelimiter("/").withMaxResults(5).build();

    List<CommonPrefix> awsPrefixes = List.of(
        CommonPrefix.builder().prefix("a/").build(),
        CommonPrefix.builder().prefix("b/").build(),
        CommonPrefix.builder().prefix("c/").build());

    ListObjectsV2Response mockResponse = mock(ListObjectsV2Response.class);
    when(mockS3Client.listObjectsV2((ListObjectsV2Request) any())).thenReturn(mockResponse);
    when(mockResponse.contents()).thenReturn(List.of());
    when(mockResponse.commonPrefixes()).thenReturn(awsPrefixes);
    when(mockResponse.isTruncated()).thenReturn(false);
    when(mockResponse.nextContinuationToken()).thenReturn(null);

    ListBlobsPageResponse response = aws.listPage(request);

    assertNotNull(response);
    assertEquals(0, response.getBlobs().size());
    assertEquals(List.of("a/", "b/", "c/"), response.getCommonPrefixes());
    assertFalse(response.isTruncated());
  }

  @Test
  void testDoListPage_CommonPrefixesEmptyWhenNoDelimiter() {
    ListBlobsPageRequest request =
        ListBlobsPageRequest.builder().withPrefix("data/").build();

    List<S3Object> blobs = List.of(S3Object.builder().key("data/file.txt").size(10L).build());

    ListObjectsV2Response mockResponse = mock(ListObjectsV2Response.class);
    when(mockS3Client.listObjectsV2((ListObjectsV2Request) any())).thenReturn(mockResponse);
    when(mockResponse.contents()).thenReturn(blobs);
    when(mockResponse.commonPrefixes()).thenReturn(List.of());
    when(mockResponse.isTruncated()).thenReturn(false);
    when(mockResponse.nextContinuationToken()).thenReturn(null);

    ListBlobsPageResponse response = aws.listPage(request);

    assertNotNull(response);
    assertEquals(1, response.getBlobs().size());
    assertNotNull(response.getCommonPrefixes());
    assertEquals(0, response.getCommonPrefixes().size());
  }

  @Test
  void testDoInitiateMultipartUpload() {
    CreateMultipartUploadResponse mockResponse = mock(CreateMultipartUploadResponse.class);
    doReturn("bucket-1").when(mockResponse).bucket();
    doReturn("object-1").when(mockResponse).key();
    doReturn("mpu-id").when(mockResponse).uploadId();
    when(mockS3Client.createMultipartUpload((CreateMultipartUploadRequest) any()))
        .thenReturn(mockResponse);
    Map<String, String> metadata = Map.of("key-1", "value-1");
    MultipartUploadRequest request =
        new MultipartUploadRequest.Builder().withKey("object-1").withMetadata(metadata).build();

    MultipartUpload response = aws.initiateMultipartUpload(request);

    // Verify the request is mapped to the SDK
    ArgumentCaptor<CreateMultipartUploadRequest> requestCaptor =
        ArgumentCaptor.forClass(CreateMultipartUploadRequest.class);
    verify(mockS3Client, times(1)).createMultipartUpload(requestCaptor.capture());
    CreateMultipartUploadRequest actualRequest = requestCaptor.getValue();
    assertEquals("object-1", actualRequest.key());
    assertEquals("bucket-1", actualRequest.bucket());
    assertEquals(metadata, actualRequest.metadata());

    // Verify the response is mapped back properly
    assertEquals("object-1", response.getKey());
    assertEquals("bucket-1", response.getBucket());
    assertEquals("mpu-id", response.getId());
  }

  @Test
  void testDoInitiateMultipartUploadWithKms() {
    CreateMultipartUploadResponse mockResponse = mock(CreateMultipartUploadResponse.class);
    doReturn("bucket-1").when(mockResponse).bucket();
    doReturn("object-1").when(mockResponse).key();
    doReturn("mpu-id").when(mockResponse).uploadId();
    when(mockS3Client.createMultipartUpload((CreateMultipartUploadRequest) any()))
        .thenReturn(mockResponse);
    Map<String, String> metadata = Map.of("key-1", "value-1");
    String kmsKeyId = "arn:aws:kms:us-east-1:123456789012:key/12345678-1234-1234-1234-123456789012";
    MultipartUploadRequest request =
        new MultipartUploadRequest.Builder()
            .withKey("object-1")
            .withMetadata(metadata)
            .withKmsKeyId(kmsKeyId)
            .build();

    MultipartUpload response = aws.initiateMultipartUpload(request);

    // Verify the request is mapped to the SDK with KMS encryption
    ArgumentCaptor<CreateMultipartUploadRequest> requestCaptor =
        ArgumentCaptor.forClass(CreateMultipartUploadRequest.class);
    verify(mockS3Client, times(1)).createMultipartUpload(requestCaptor.capture());
    CreateMultipartUploadRequest actualRequest = requestCaptor.getValue();
    assertEquals("object-1", actualRequest.key());
    assertEquals("bucket-1", actualRequest.bucket());
    assertEquals(metadata, actualRequest.metadata());
    assertEquals(ServerSideEncryption.AWS_KMS, actualRequest.serverSideEncryption());
    assertEquals(kmsKeyId, actualRequest.ssekmsKeyId());

    // Verify the response is mapped back properly with KMS key
    assertEquals("object-1", response.getKey());
    assertEquals("bucket-1", response.getBucket());
    assertEquals("mpu-id", response.getId());
    assertEquals(kmsKeyId, response.getKmsKeyId());
  }

  @Test
  void testDoInitiateMultipartUploadWithTags() {
    CreateMultipartUploadResponse mockResponse = mock(CreateMultipartUploadResponse.class);
    doReturn("bucket-1").when(mockResponse).bucket();
    doReturn("object-1").when(mockResponse).key();
    doReturn("mpu-id").when(mockResponse).uploadId();
    when(mockS3Client.createMultipartUpload((CreateMultipartUploadRequest) any()))
        .thenReturn(mockResponse);
    Map<String, String> metadata = Map.of("key-1", "value-1");
    Map<String, String> tags = Map.of("tag-1", "tag-value-1", "tag-2", "tag-value-2");
    MultipartUploadRequest request =
        new MultipartUploadRequest.Builder()
            .withKey("object-1")
            .withMetadata(metadata)
            .withTags(tags)
            .build();

    MultipartUpload response = aws.initiateMultipartUpload(request);

    // Verify the request is mapped to the SDK with tags
    ArgumentCaptor<CreateMultipartUploadRequest> requestCaptor =
        ArgumentCaptor.forClass(CreateMultipartUploadRequest.class);
    verify(mockS3Client, times(1)).createMultipartUpload(requestCaptor.capture());
    CreateMultipartUploadRequest actualRequest = requestCaptor.getValue();
    assertEquals("object-1", actualRequest.key());
    assertEquals("bucket-1", actualRequest.bucket());
    assertEquals(metadata, actualRequest.metadata());
    // Verify tagging header is set (tagging() returns String in AWS SDK)
    assertNotNull(actualRequest.tagging());
    assertFalse(actualRequest.tagging().isEmpty());

    // Verify the response is mapped back properly with tags
    assertEquals("object-1", response.getKey());
    assertEquals("bucket-1", response.getBucket());
    assertEquals("mpu-id", response.getId());
    assertEquals(tags, response.getTags());
  }

  @Test
  void testDoUploadMultipartPart() {
    UploadPartResponse mockResponse = mock(UploadPartResponse.class);
    doReturn("etag").when(mockResponse).eTag();
    doReturn(mockResponse)
        .when(mockS3Client)
        .uploadPart(any(UploadPartRequest.class), any(RequestBody.class));
    MultipartUpload multipartUpload =
        MultipartUpload.builder().bucket("bucket-1").key("object-1").id("mpu-id").build();
    byte[] content = "This is test data".getBytes(StandardCharsets.UTF_8);
    MultipartPart multipartPart = new MultipartPart(1, content);

    var response = aws.uploadMultipartPart(multipartUpload, multipartPart);

    // Verify the request is mapped to the SDK
    ArgumentCaptor<UploadPartRequest> requestCaptor =
        ArgumentCaptor.forClass(UploadPartRequest.class);
    ArgumentCaptor<RequestBody> requestBodyCaptor = ArgumentCaptor.forClass(RequestBody.class);
    verify(mockS3Client, times(1)).uploadPart(requestCaptor.capture(), requestBodyCaptor.capture());
    UploadPartRequest actualRequest = requestCaptor.getValue();
    assertEquals("object-1", actualRequest.key());
    assertEquals("bucket-1", actualRequest.bucket());
    assertEquals("mpu-id", actualRequest.uploadId());
    assertEquals(1, actualRequest.partNumber());

    // Verify the response is mapped back properly
    assertEquals(1, response.getPartNumber());
    assertEquals("etag", response.getEtag());
    assertEquals(content.length, response.getSizeInBytes());
  }

  @Test
  void testDoCompleteMultipartUpload() {
    CompleteMultipartUploadResponse mockResponse = mock(CompleteMultipartUploadResponse.class);
    doReturn("bucket-1").when(mockResponse).bucket();
    doReturn("object-1").when(mockResponse).key();
    doReturn("complete-etag").when(mockResponse).eTag();
    doReturn(mockResponse)
        .when(mockS3Client)
        .completeMultipartUpload((CompleteMultipartUploadRequest) any());
    MultipartUpload multipartUpload =
        MultipartUpload.builder().bucket("bucket-1").key("object-1").id("mpu-id").build();
    List<com.salesforce.multicloudj.blob.driver.UploadPartResponse> listOfParts =
        List.of(new com.salesforce.multicloudj.blob.driver.UploadPartResponse(1, "etag", 0));

    MultipartUploadResponse response = aws.completeMultipartUpload(multipartUpload, listOfParts);

    // Verify the request is mapped to the SDK
    ArgumentCaptor<CompleteMultipartUploadRequest> requestCaptor =
        ArgumentCaptor.forClass(CompleteMultipartUploadRequest.class);
    verify(mockS3Client, times(1)).completeMultipartUpload(requestCaptor.capture());
    CompleteMultipartUploadRequest actualRequest = requestCaptor.getValue();
    assertEquals("object-1", actualRequest.key());
    assertEquals("bucket-1", actualRequest.bucket());
    assertEquals("mpu-id", actualRequest.uploadId());
    List<CompletedPart> parts = actualRequest.multipartUpload().parts();
    assertEquals(1, parts.size());
    assertEquals(1, parts.get(0).partNumber());
    assertEquals("etag", parts.get(0).eTag());

    // Verify the response is mapped back properly
    assertEquals("complete-etag", response.getEtag());
  }

  @Test
  void testDoListMultipartUpload() {
    ListPartsResponse mockResponse = mock(ListPartsResponse.class);
    doReturn("bucket-1").when(mockResponse).bucket();
    doReturn("object-1").when(mockResponse).key();
    doReturn("mpu-id").when(mockResponse).uploadId();
    List<Part> parts =
        List.of(
            Part.builder().partNumber(1).eTag("etag1").size(3000L).build(),
            Part.builder().partNumber(2).eTag("etag2").size(2000L).build(),
            Part.builder().partNumber(3).eTag("etag3").size(1000L).build());
    doReturn(parts).when(mockResponse).parts();
    doReturn(mockResponse).when(mockS3Client).listParts((ListPartsRequest) any());
    MultipartUpload multipartUpload =
        MultipartUpload.builder().bucket("bucket-1").key("object-1").id("mpu-id").build();

    var response = aws.listMultipartUpload(multipartUpload);

    // Verify the request is mapped to the SDK
    ArgumentCaptor<ListPartsRequest> requestCaptor =
        ArgumentCaptor.forClass(ListPartsRequest.class);
    verify(mockS3Client, times(1)).listParts(requestCaptor.capture());
    ListPartsRequest actualRequest = requestCaptor.getValue();
    assertEquals("object-1", actualRequest.key());
    assertEquals("bucket-1", actualRequest.bucket());
    assertEquals("mpu-id", actualRequest.uploadId());

    // Verify the response is mapped back properly
    assertEquals(1, response.get(0).getPartNumber());
    assertEquals("etag1", response.get(0).getEtag());
    assertEquals(3000L, response.get(0).getSizeInBytes());
    assertEquals(2, response.get(1).getPartNumber());
    assertEquals("etag2", response.get(1).getEtag());
    assertEquals(2000L, response.get(1).getSizeInBytes());
    assertEquals(3, response.get(2).getPartNumber());
    assertEquals("etag3", response.get(2).getEtag());
    assertEquals(1000L, response.get(2).getSizeInBytes());
  }

  @Test
  void testDoAbortMultipartUpload() {
    AbortMultipartUploadResponse mockResponse = mock(AbortMultipartUploadResponse.class);
    doReturn(mockResponse)
        .when(mockS3Client)
        .abortMultipartUpload((AbortMultipartUploadRequest) any());
    MultipartUpload multipartUpload =
        MultipartUpload.builder().bucket("bucket-1").key("object-1").id("mpu-id").build();

    aws.abortMultipartUpload(multipartUpload);

    // Verify the request is mapped to the SDK
    ArgumentCaptor<AbortMultipartUploadRequest> requestCaptor =
        ArgumentCaptor.forClass(AbortMultipartUploadRequest.class);
    verify(mockS3Client, times(1)).abortMultipartUpload(requestCaptor.capture());
    AbortMultipartUploadRequest actualRequest = requestCaptor.getValue();
    assertEquals("object-1", actualRequest.key());
    assertEquals("bucket-1", actualRequest.bucket());
    assertEquals("mpu-id", actualRequest.uploadId());
  }

  @Test
  void testMultipartUploadWithChecksum() {
    // Step 1: Initiate multipart upload with checksum enabled
    CreateMultipartUploadResponse mockCreateResponse = mock(CreateMultipartUploadResponse.class);
    doReturn("bucket-1").when(mockCreateResponse).bucket();
    doReturn("object-1").when(mockCreateResponse).key();
    doReturn("mpu-id").when(mockCreateResponse).uploadId();
    when(mockS3Client.createMultipartUpload((CreateMultipartUploadRequest) any())).thenReturn(
        mockCreateResponse);

    MultipartUploadRequest request = new MultipartUploadRequest.Builder()
        .withKey("object-1")
        .withChecksumEnabled(true)
        .build();

    MultipartUpload mpu = aws.initiateMultipartUpload(request);

    // Verify checksumAlgorithm is set on create request
    ArgumentCaptor<CreateMultipartUploadRequest> createCaptor =
        ArgumentCaptor.forClass(CreateMultipartUploadRequest.class);
    verify(mockS3Client, times(1)).createMultipartUpload(createCaptor.capture());
    assertEquals(ChecksumAlgorithm.CRC32_C, createCaptor.getValue().checksumAlgorithm());
    assertTrue(mpu.isChecksumEnabled());

    // Step 2: Upload part with checksum
    UploadPartResponse mockUploadPartResponse = mock(UploadPartResponse.class);
    doReturn("part-etag").when(mockUploadPartResponse).eTag();
    doReturn("AAAAAA==").when(mockUploadPartResponse).checksumCRC32C();
    doReturn(mockUploadPartResponse).when(mockS3Client)
        .uploadPart(any(UploadPartRequest.class), any(RequestBody.class));

    byte[] content = "This is test data".getBytes(StandardCharsets.UTF_8);
    MultipartPart part = new MultipartPart(1, content, "AAAAAA==");

    var uploadPartResp = aws.uploadMultipartPart(mpu, part);

    // Verify checksumCRC32C is set on upload part request
    ArgumentCaptor<UploadPartRequest> uploadCaptor =
        ArgumentCaptor.forClass(UploadPartRequest.class);
    verify(mockS3Client, times(1)).uploadPart(uploadCaptor.capture(), any(RequestBody.class));
    assertEquals(ChecksumAlgorithm.CRC32_C, uploadCaptor.getValue().checksumAlgorithm());
    assertEquals("AAAAAA==", uploadCaptor.getValue().checksumCRC32C());

    // Verify checksum in upload part response
    assertEquals("AAAAAA==", uploadPartResp.getChecksumValue());

    // Step 3: Complete multipart upload with checksum
    CompleteMultipartUploadResponse mockCompleteResponse =
        mock(CompleteMultipartUploadResponse.class);
    doReturn("complete-etag").when(mockCompleteResponse).eTag();
    doReturn("composite-checksum==").when(mockCompleteResponse).checksumCRC32C();
    doReturn(mockCompleteResponse).when(mockS3Client)
        .completeMultipartUpload((CompleteMultipartUploadRequest) any());

    List<com.salesforce.multicloudj.blob.driver.UploadPartResponse> parts =
        List.of(new com.salesforce.multicloudj.blob.driver.UploadPartResponse(1, "part-etag",
            content.length, "AAAAAA=="));

    MultipartUploadResponse completeResp = aws.completeMultipartUpload(mpu, parts);

    // Verify checksumCRC32C is set on completed part
    ArgumentCaptor<CompleteMultipartUploadRequest> completeCaptor =
        ArgumentCaptor.forClass(CompleteMultipartUploadRequest.class);
    verify(mockS3Client, times(1)).completeMultipartUpload(completeCaptor.capture());
    List<CompletedPart> completedParts = completeCaptor.getValue().multipartUpload().parts();
    assertEquals("AAAAAA==", completedParts.get(0).checksumCRC32C());

    // Verify composite checksum in response
    assertEquals("composite-checksum==", completeResp.getChecksumValue());
  }

  @Test
  void testDoGetTags() {
    GetObjectTaggingResponse mockResponse = mock(GetObjectTaggingResponse.class);
    List<Tag> tags = List.of(Tag.builder().key("key1").value("value1").build(),
        Tag.builder().key("key2").value("value2").build());
    doReturn(tags).when(mockResponse).tagSet();
    doReturn(mockResponse).when(mockS3Client).getObjectTagging((GetObjectTaggingRequest) any());

    Map<String, String> tagsResult = aws.getTags("object-1");

    ArgumentCaptor<GetObjectTaggingRequest> getObjectTaggingRequestCaptor =
        ArgumentCaptor.forClass(GetObjectTaggingRequest.class);
    verify(mockS3Client, times(1)).getObjectTagging(getObjectTaggingRequestCaptor.capture());
    GetObjectTaggingRequest actualGetObjectTaggingRequest =
        getObjectTaggingRequestCaptor.getValue();
    assertEquals("object-1", actualGetObjectTaggingRequest.key());
    assertEquals("bucket-1", actualGetObjectTaggingRequest.bucket());
    assertEquals(Map.of("key1", "value1", "key2", "value2"), tagsResult);
  }

  @Test
  void testDoSetTags() {
    PutObjectTaggingResponse mockResponse = mock(PutObjectTaggingResponse.class);
    doReturn(mockResponse).when(mockS3Client).putObjectTagging((PutObjectTaggingRequest) any());

    Map<String, String> tags = Map.of("key1", "value1", "key2", "value2");
    aws.setTags("object-1", tags);

    ArgumentCaptor<PutObjectTaggingRequest> putObjectTaggingRequestCaptor =
        ArgumentCaptor.forClass(PutObjectTaggingRequest.class);
    verify(mockS3Client, times(1)).putObjectTagging(putObjectTaggingRequestCaptor.capture());
    PutObjectTaggingRequest actualPutObjectTaggingRequest =
        putObjectTaggingRequestCaptor.getValue();
    assertEquals("object-1", actualPutObjectTaggingRequest.key());
    assertEquals("bucket-1", actualPutObjectTaggingRequest.bucket());
    List<Tag> actualTags = actualPutObjectTaggingRequest.tagging().tagSet();
    assertTrue(actualTags.contains(Tag.builder().key("key1").value("value1").build()));
    assertTrue(actualTags.contains(Tag.builder().key("key2").value("value2").build()));
  }

  @Test
  void testDoDeleteTags() {
    doReturn(DeleteObjectTaggingResponse.builder().build())
        .when(mockS3Client)
        .deleteObjectTagging(any(DeleteObjectTaggingRequest.class));

    aws.deleteTags("object-1");

    ArgumentCaptor<DeleteObjectTaggingRequest> captor =
        ArgumentCaptor.forClass(DeleteObjectTaggingRequest.class);
    verify(mockS3Client, times(1)).deleteObjectTagging(captor.capture());
    assertEquals("object-1", captor.getValue().key());
    assertEquals("bucket-1", captor.getValue().bucket());
  }

  @Test
  void testDoDeleteTagsPropagatesNoSuchKey() {
    NoSuchKeyException exception = NoSuchKeyException.builder().message("Object not found").build();
    when(mockS3Client.deleteObjectTagging(any(DeleteObjectTaggingRequest.class)))
        .thenThrow(exception);

    assertThrows(NoSuchKeyException.class, () -> aws.deleteTags("missing-object"));
  }

  @Test
  void testGetPresignerUsesClientEndpointOverride() {
    when(mockS3Client.serviceClientConfiguration())
        .thenReturn(
            S3ServiceClientConfiguration.builder()
                .region(Region.US_EAST_2)
                .endpointOverride(URI.create("http://minio:9001"))
                .credentialsProvider(
                    StaticCredentialsProvider.create(
                        AwsBasicCredentials.create("admin", "password")))
                .build());

    try (S3Presigner presigner = aws.getPresigner()) {
      PresignedGetObjectRequest presigned =
          presigner.presignGetObject(
              GetObjectPresignRequest.builder()
                  .signatureDuration(Duration.ofMinutes(5))
                  .getObjectRequest(
                      GetObjectRequest.builder().bucket("bucket-1").key("object-1").build())
                  .build());
      assertEquals("minio", presigned.url().getHost());
      assertEquals(9001, presigned.url().getPort());
    }
  }

  @Test
  void testDoPresignUploadWithoutTagsSignsOnlyHost() {
    when(mockS3Client.serviceClientConfiguration())
        .thenReturn(
            S3ServiceClientConfiguration.builder()
                .region(Region.US_EAST_2)
                .endpointOverride(URI.create("http://minio:9001"))
                .credentialsProvider(
                    StaticCredentialsProvider.create(
                        AwsBasicCredentials.create("admin", "password")))
                .build());

    PresignedUrlResponse presigned =
        aws.doPresign(
            PresignedUrlRequest.builder()
                .type(PresignedOperation.UPLOAD)
                .key("object-1")
                .duration(Duration.ofMinutes(5))
                .build());

    // A signed x-amz-tagging header would force every uploader to replay it.
    String query = presigned.getUrl().getQuery();
    assertTrue(query.contains("X-Amz-SignedHeaders=host"));
    assertFalse(query.contains("x-amz-tagging"));
  }

  @Test
  void testDoGeneratePresignedUploadUrl() throws MalformedURLException {
    AwsBlobStore spyAws = spy(aws);
    S3Presigner mockPresigner = mock(S3Presigner.class);
    doReturn(mockPresigner).when(spyAws).getPresigner();

    PresignedPutObjectRequest mockPresignedPutObjectRequest = mock(PresignedPutObjectRequest.class);
    URL url = new URL("http://localhost:8080");
    doReturn(url).when(mockPresignedPutObjectRequest).url();
    doReturn(mockPresignedPutObjectRequest)
        .when(mockPresigner)
        .presignPutObject(any(PutObjectPresignRequest.class));

    PresignedUrlRequest presignedUrlRequest =
        PresignedUrlRequest.builder()
            .type(PresignedOperation.UPLOAD)
            .key("object-1")
            .duration(Duration.ofHours(4))
            .build();

    PresignedUrlResponse presignedResponse = spyAws.doPresign(presignedUrlRequest);
    assertEquals(url, presignedResponse.getUrl());
  }

  @Test
  void testDoGeneratePresignedDownloadUrl() throws MalformedURLException {
    AwsBlobStore spyAws = spy(aws);
    S3Presigner mockPresigner = mock(S3Presigner.class);
    doReturn(mockPresigner).when(spyAws).getPresigner();

    PresignedGetObjectRequest mockPresignedGetObjectRequest = mock(PresignedGetObjectRequest.class);
    URL url = new URL("http://localhost:8080");
    doReturn(url).when(mockPresignedGetObjectRequest).url();
    doReturn(mockPresignedGetObjectRequest)
        .when(mockPresigner)
        .presignGetObject(any(GetObjectPresignRequest.class));

    PresignedUrlRequest presignedUrlRequest =
        PresignedUrlRequest.builder()
            .type(PresignedOperation.DOWNLOAD)
            .key("object-1")
            .duration(Duration.ofHours(4))
            .build();

    PresignedUrlResponse presignedResponse = spyAws.doPresign(presignedUrlRequest);
    assertEquals(url, presignedResponse.getUrl());
  }

  @Test
  void testDoDoesObjectExist() {
    boolean result = aws.doDoesObjectExist("object-1", "version-1");

    ArgumentCaptor<HeadObjectRequest> requestCaptor =
        ArgumentCaptor.forClass(HeadObjectRequest.class);
    verify(mockS3Client, times(1)).headObject(requestCaptor.capture());
    HeadObjectRequest actualRequest = requestCaptor.getValue();
    assertEquals("object-1", actualRequest.key());
    assertEquals("bucket-1", actualRequest.bucket());
    assertEquals("version-1", actualRequest.versionId());
    assertTrue(result);

    // Verify the error state
    S3Exception mockException = mock(S3Exception.class);
    doReturn(404).when(mockException).statusCode();
    doThrow(mockException).when(mockS3Client).headObject(any(HeadObjectRequest.class));

    result = aws.doDoesObjectExist("object-1", "version-1");
    assertFalse(result);
  }

  @Test
  void testDoDoesBucketExist() {
    HeadBucketResponse mockResponse = mock(HeadBucketResponse.class);
    when(mockS3Client.headBucket(
        ArgumentMatchers.<Consumer<HeadBucketRequest.Builder>>any()))
        .thenReturn(mockResponse);

    boolean result = aws.doDoesBucketExist();

    verify(mockS3Client, times(1))
        .headBucket(ArgumentMatchers.<Consumer<HeadBucketRequest.Builder>>any());
    assertTrue(result);

    // Verify the error state - bucket doesn't exist (404)
    S3Exception mockException = mock(S3Exception.class);
    doReturn(404).when(mockException).statusCode();
    doThrow(mockException)
        .when(mockS3Client)
        .headBucket(ArgumentMatchers.<Consumer<HeadBucketRequest.Builder>>any());

    result = aws.doDoesBucketExist();
    assertFalse(result);
  }

  private S3Object mockObject(int index) {
    S3Object mockS3 = mock(S3Object.class);
    when(mockS3.key()).thenReturn("key-" + index);
    when(mockS3.size()).thenReturn((long) index);
    return mockS3;
  }

  @Test
  void testBuildS3ClientWithRetryConfig() {
    // Test with exponential retry config
    RetryConfig exponentialConfig =
        RetryConfig.builder()
            .mode(RetryConfig.Mode.EXPONENTIAL)
            .maxAttempts(3)
            .initialDelayMillis(100L)
            .multiplier(2.0)
            .maxDelayMillis(5000L)
            .attemptTimeout(5000L)
            .totalTimeout(30000L)
            .build();

    var store =
        new AwsBlobStore.Builder()
            .withTransformerSupplier(transformerSupplier)
            .withBucket("bucket-1")
            .withRegion("us-east-2")
            .withRetryConfig(exponentialConfig)
            .build();

    assertNotNull(store);
    assertEquals("bucket-1", store.getBucket());
  }

  @Test
  void testBuildS3ClientWithFixedRetryConfig() {
    // Test with fixed retry config
    RetryConfig fixedConfig =
        RetryConfig.builder()
            .mode(RetryConfig.Mode.FIXED)
            .maxAttempts(5)
            .fixedDelayMillis(1000L)
            .build();

    var store =
        new AwsBlobStore.Builder()
            .withTransformerSupplier(transformerSupplier)
            .withBucket("bucket-1")
            .withRegion("us-east-2")
            .withRetryConfig(fixedConfig)
            .build();

    assertNotNull(store);
    assertEquals("bucket-1", store.getBucket());
  }

  @Test
  void testBuildS3ClientWithRetryConfigWithNullMaxAttempts() {
    // Test with null maxAttempts (should use AWS default)
    RetryConfig config =
        RetryConfig.builder()
            .mode(RetryConfig.Mode.EXPONENTIAL)
            .maxAttempts(null)
            .initialDelayMillis(100L)
            .maxDelayMillis(5000L)
            .build();

    var store =
        new AwsBlobStore.Builder()
            .withTransformerSupplier(transformerSupplier)
            .withBucket("bucket-1")
            .withRegion("us-east-2")
            .withRetryConfig(config)
            .build();

    assertNotNull(store);
    assertEquals("bucket-1", store.getBucket());
  }

  @Test
  void testBuildS3ClientWithRetryConfigWithAttemptTimeout() {
    // Test with attempt timeout only
    RetryConfig config =
        RetryConfig.builder()
            .mode(RetryConfig.Mode.EXPONENTIAL)
            .maxAttempts(3)
            .initialDelayMillis(100L)
            .maxDelayMillis(5000L)
            .attemptTimeout(5000L)
            .build();

    var store =
        new AwsBlobStore.Builder()
            .withTransformerSupplier(transformerSupplier)
            .withBucket("bucket-1")
            .withRegion("us-east-2")
            .withRetryConfig(config)
            .build();

    assertNotNull(store);
    assertEquals("bucket-1", store.getBucket());
  }

  @Test
  void testBuildS3ClientWithRetryConfigWithTotalTimeout() {
    // Test with total timeout only
    RetryConfig config =
        RetryConfig.builder()
            .mode(RetryConfig.Mode.EXPONENTIAL)
            .maxAttempts(3)
            .initialDelayMillis(100L)
            .maxDelayMillis(5000L)
            .totalTimeout(30000L)
            .build();

    var store =
        new AwsBlobStore.Builder()
            .withTransformerSupplier(transformerSupplier)
            .withBucket("bucket-1")
            .withRegion("us-east-2")
            .withRetryConfig(config)
            .build();

    assertNotNull(store);
    assertEquals("bucket-1", store.getBucket());
  }

  @Test
  void testBuildS3ClientWithoutRetryConfig() {
    // Test without retry config (default behavior)
    var store =
        new AwsBlobStore.Builder()
            .withTransformerSupplier(transformerSupplier)
            .withBucket("bucket-1")
            .withRegion("us-east-2")
            .build();

    assertNotNull(store);
    assertEquals("bucket-1", store.getBucket());
  }

  @Test
  void testBuildS3ClientWithUseSystemPropertyProxyValues() {
    var store =
        new AwsBlobStore.Builder()
            .withTransformerSupplier(transformerSupplier)
            .withBucket("bucket-1")
            .withRegion("us-east-2")
            .withUseSystemPropertyProxyValues(false)
            .build();

    assertNotNull(store);
    assertEquals("bucket-1", store.getBucket());
  }

  @Test
  void testBuildS3ClientWithUseEnvironmentVariableProxyValues() {
    var store =
        new AwsBlobStore.Builder()
            .withTransformerSupplier(transformerSupplier)
            .withBucket("bucket-1")
            .withRegion("us-east-2")
            .withUseEnvironmentVariableProxyValues(false)
            .build();

    assertNotNull(store);
    assertEquals("bucket-1", store.getBucket());
  }

  @Test
  void testBuildS3ClientWithBothProxyOverrideFlags() {
    var store =
        new AwsBlobStore.Builder()
            .withTransformerSupplier(transformerSupplier)
            .withBucket("bucket-1")
            .withRegion("us-east-2")
            .withUseSystemPropertyProxyValues(false)
            .withUseEnvironmentVariableProxyValues(false)
            .build();

    assertNotNull(store);
    assertEquals("bucket-1", store.getBucket());
  }

  @Test
  void testBuildS3ClientWithProxyEndpointAndOverrideFlags() {
    var store =
        new AwsBlobStore.Builder()
            .withTransformerSupplier(transformerSupplier)
            .withBucket("bucket-1")
            .withRegion("us-east-2")
            .withProxyEndpoint(URI.create("https://proxy.endpoint.com:443"))
            .withUseSystemPropertyProxyValues(true)
            .withUseEnvironmentVariableProxyValues(false)
            .build();

    assertNotNull(store);
    assertEquals("bucket-1", store.getBucket());
  }

  @Test
  void testGetObjectLock_Success() {
    // Given
    String key = "test-key";
    String versionId = "version-1";
    Instant retainUntil = Instant.now().plusSeconds(3600);

    GetObjectRetentionResponse retentionResponse =
        GetObjectRetentionResponse.builder()
            .retention(
                ObjectLockRetention.builder()
                    .mode(ObjectLockRetentionMode.GOVERNANCE)
                    .retainUntilDate(retainUntil)
                    .build())
            .build();

    GetObjectLegalHoldResponse legalHoldResponse =
        GetObjectLegalHoldResponse.builder()
            .legalHold(ObjectLockLegalHold.builder().status(ObjectLockLegalHoldStatus.ON).build())
            .build();

    when(mockS3Client.getObjectRetention(any(GetObjectRetentionRequest.class)))
        .thenReturn(retentionResponse);
    when(mockS3Client.getObjectLegalHold(any(GetObjectLegalHoldRequest.class)))
        .thenReturn(legalHoldResponse);

    // When
    ObjectLockInfo result = aws.getObjectLock(key, versionId);

    // Then
    assertNotNull(result);
    assertEquals(RetentionMode.GOVERNANCE, result.getMode());
    assertEquals(retainUntil, result.getRetainUntilDate());
    assertTrue(result.isLegalHold());
  }

  @Test
  void testGetObjectLock_WithComplianceMode() {
    // Given
    String key = "test-key";
    Instant retainUntil = Instant.now().plusSeconds(3600);

    GetObjectRetentionResponse retentionResponse =
        GetObjectRetentionResponse.builder()
            .retention(
                ObjectLockRetention.builder()
                    .mode(ObjectLockRetentionMode.COMPLIANCE)
                    .retainUntilDate(retainUntil)
                    .build())
            .build();

    GetObjectLegalHoldResponse legalHoldResponse =
        GetObjectLegalHoldResponse.builder()
            .legalHold(ObjectLockLegalHold.builder().status(ObjectLockLegalHoldStatus.OFF).build())
            .build();

    when(mockS3Client.getObjectRetention(any(GetObjectRetentionRequest.class)))
        .thenReturn(retentionResponse);
    when(mockS3Client.getObjectLegalHold(any(GetObjectLegalHoldRequest.class)))
        .thenReturn(legalHoldResponse);

    // When
    ObjectLockInfo result = aws.getObjectLock(key, null);

    // Then
    assertNotNull(result);
    assertEquals(RetentionMode.COMPLIANCE, result.getMode());
    assertFalse(result.isLegalHold());
  }

  @Test
  void testGetObjectLock_ObjectNotFound() {
    // Given
    String key = "non-existent-key";
    NoSuchKeyException exception = NoSuchKeyException.builder().message("Object not found").build();

    when(mockS3Client.getObjectRetention(any(GetObjectRetentionRequest.class)))
        .thenThrow(exception);

    assertThrows(
        NoSuchKeyException.class,
        () -> {
          aws.getObjectLock(key, null);
        });
  }

  @Test
  void testGetObjectLock_ServiceException() {
    // Given
    String key = "test-key";
    AwsServiceException exception = AwsServiceException.builder().message("Service error").build();

    when(mockS3Client.getObjectRetention(any(GetObjectRetentionRequest.class)))
        .thenThrow(exception);

    assertThrows(
        AwsServiceException.class,
        () -> {
          aws.getObjectLock(key, null);
        });
  }

  @Test
  void testGetObjectLock_RetentionAbsent_LegalHoldPresent() {
    String key = "test-key";
    S3Exception noRetention =
        (S3Exception)
            S3Exception.builder()
                .statusCode(404)
                .awsErrorDetails(
                    AwsErrorDetails.builder().errorCode("NoSuchObjectLockConfiguration").build())
                .build();
    GetObjectLegalHoldResponse legalHoldResponse =
        GetObjectLegalHoldResponse.builder()
            .legalHold(ObjectLockLegalHold.builder().status(ObjectLockLegalHoldStatus.ON).build())
            .build();

    when(mockS3Client.getObjectRetention(any(GetObjectRetentionRequest.class)))
        .thenThrow(noRetention);
    when(mockS3Client.getObjectLegalHold(any(GetObjectLegalHoldRequest.class)))
        .thenReturn(legalHoldResponse);

    ObjectLockInfo result = aws.getObjectLock(key, null);

    assertNotNull(result);
    assertTrue(result.isLegalHold());
    assertNull(result.getMode());
    assertNull(result.getRetainUntilDate());
  }

  @Test
  void testGetObjectLock_BothAbsent() {
    String key = "test-key";
    S3Exception noSuchLock =
        (S3Exception)
            S3Exception.builder()
                .statusCode(404)
                .awsErrorDetails(
                    AwsErrorDetails.builder().errorCode("NoSuchObjectLockConfiguration").build())
                .build();

    when(mockS3Client.getObjectRetention(any(GetObjectRetentionRequest.class)))
        .thenThrow(noSuchLock);
    when(mockS3Client.getObjectLegalHold(any(GetObjectLegalHoldRequest.class)))
        .thenThrow(noSuchLock);

    ObjectLockInfo result = aws.getObjectLock(key, null);

    assertNull(result);
  }

  @Test
  void testGetObjectLock_RetentionOtherS3Error_Propagates() {
    String key = "test-key";
    S3Exception accessDenied =
        (S3Exception)
            S3Exception.builder()
                .statusCode(403)
                .awsErrorDetails(AwsErrorDetails.builder().errorCode("AccessDenied").build())
                .build();

    when(mockS3Client.getObjectRetention(any(GetObjectRetentionRequest.class)))
        .thenThrow(accessDenied);

    assertThrows(S3Exception.class, () -> aws.getObjectLock(key, null));
  }

  @Test
  void testUpdateObjectRetention_Success() {
    // Given
    String key = "test-key";
    String versionId = "version-1";
    Instant newRetainUntil = Instant.now().plusSeconds(7200);

    GetObjectRetentionResponse currentRetention =
        GetObjectRetentionResponse.builder()
            .retention(
                ObjectLockRetention.builder()
                    .mode(ObjectLockRetentionMode.GOVERNANCE)
                    .retainUntilDate(Instant.now().plusSeconds(3600))
                    .build())
            .build();

    when(mockS3Client.getObjectRetention(any(GetObjectRetentionRequest.class)))
        .thenReturn(currentRetention);
    when(mockS3Client.putObjectRetention(any(PutObjectRetentionRequest.class)))
        .thenReturn(PutObjectRetentionResponse.builder().build());

    // When
    aws.updateObjectRetention(key, versionId, newRetainUntil);

    // Then
    verify(mockS3Client, times(1)).getObjectRetention(any(GetObjectRetentionRequest.class));
    verify(mockS3Client, times(1)).putObjectRetention(any(PutObjectRetentionRequest.class));
  }

  @Test
  void testUpdateObjectRetention_ComplianceModeThrowsException() {
    // Given
    String key = "test-key";
    Instant newRetainUntil = Instant.now().plusSeconds(7200);

    GetObjectRetentionResponse currentRetention =
        GetObjectRetentionResponse.builder()
            .retention(
                ObjectLockRetention.builder()
                    .mode(ObjectLockRetentionMode.COMPLIANCE)
                    .retainUntilDate(Instant.now().plusSeconds(3600))
                    .build())
            .build();

    when(mockS3Client.getObjectRetention(any(GetObjectRetentionRequest.class)))
        .thenReturn(currentRetention);

    // When/Then
    assertThrows(
        FailedPreconditionException.class,
        () -> {
          aws.updateObjectRetention(key, null, newRetainUntil);
        });
  }

  @Test
  void testUpdateObjectRetention_NoRetentionConfigured() {
    // Given
    String key = "test-key";
    Instant newRetainUntil = Instant.now().plusSeconds(7200);

    GetObjectRetentionResponse currentRetention = GetObjectRetentionResponse.builder().build();

    when(mockS3Client.getObjectRetention(any(GetObjectRetentionRequest.class)))
        .thenReturn(currentRetention);

    // When/Then
    assertThrows(
        FailedPreconditionException.class,
        () -> {
          aws.updateObjectRetention(key, null, newRetainUntil);
        });
  }

  @Test
  void testUpdateObjectRetention_ObjectNotFound() {
    // Given
    String key = "non-existent-key";
    Instant newRetainUntil = Instant.now().plusSeconds(7200);
    NoSuchKeyException exception = NoSuchKeyException.builder().message("Object not found").build();

    when(mockS3Client.getObjectRetention(any(GetObjectRetentionRequest.class)))
        .thenThrow(exception);

    assertThrows(
        NoSuchKeyException.class,
        () -> {
          aws.updateObjectRetention(key, null, newRetainUntil);
        });
  }

  @Test
  void testUpdateLegalHold_Success() {
    // Given
    String key = "test-key";
    String versionId = "version-1";

    when(mockS3Client.putObjectLegalHold(any(PutObjectLegalHoldRequest.class)))
        .thenReturn(PutObjectLegalHoldResponse.builder().build());

    // When
    aws.updateLegalHold(key, versionId, true);

    // Then
    verify(mockS3Client, times(1)).putObjectLegalHold(any(PutObjectLegalHoldRequest.class));
  }

  @Test
  void testUpdateLegalHold_ReleaseHold() {
    // Given
    String key = "test-key";

    when(mockS3Client.putObjectLegalHold(any(PutObjectLegalHoldRequest.class)))
        .thenReturn(PutObjectLegalHoldResponse.builder().build());

    // When
    aws.updateLegalHold(key, null, false);

    // Then
    verify(mockS3Client, times(1)).putObjectLegalHold(any(PutObjectLegalHoldRequest.class));
  }

  @Test
  void testUpdateLegalHold_ObjectNotFound() {
    // Given
    String key = "non-existent-key";
    NoSuchKeyException exception = NoSuchKeyException.builder().message("Object not found").build();

    when(mockS3Client.putObjectLegalHold(any(PutObjectLegalHoldRequest.class)))
        .thenThrow(exception);

    assertThrows(
        NoSuchKeyException.class,
        () -> {
          aws.updateLegalHold(key, null, true);
        });
  }

  @Test
  void testUpdateLegalHold_ServiceException() {
    // Given
    String key = "test-key";
    AwsServiceException exception = AwsServiceException.builder().message("Service error").build();

    when(mockS3Client.putObjectLegalHold(any(PutObjectLegalHoldRequest.class)))
        .thenThrow(exception);

    // When/Then - AwsBlobStore throws AWS SDK exceptions directly, transformation happens in common
    // layer
    assertThrows(
        AwsServiceException.class,
        () -> {
          aws.updateLegalHold(key, null, true);
        });
  }

  @Test
  void testHandleArchivedObjects_archivedObject() {
    DownloadRequest request = new DownloadRequest.Builder()
        .withKey("archived-key")
        .withCheckArchived(true)
        .build();

    S3Exception s3Exception = mockS3ExceptionWithDeleteMarkerHeader(true);

    ObjectVersion objectVersion = mock(ObjectVersion.class);
    when(objectVersion.key()).thenReturn("archived-key");
    when(objectVersion.versionId()).thenReturn("v123");

    ListObjectVersionsResponse versionsResponse = mock(ListObjectVersionsResponse.class);
    when(versionsResponse.versions()).thenReturn(List.of(objectVersion));
    when(mockS3Client.listObjectVersions(any(ListObjectVersionsRequest.class)))
        .thenReturn(versionsResponse);

    when(mockS3Client.getObject(
        any(GetObjectRequest.class),
        ArgumentMatchers.<ResponseTransformer<GetObjectResponse, ?>>any()))
        .thenThrow(s3Exception);

    OutputStream out = new ByteArrayOutputStream();
    ResourceNotFoundException thrown = assertThrows(
        ResourceNotFoundException.class,
        () -> aws.doDownload(request, out));

    ArchiveInfo archiveInfo = thrown.getArchiveInfo();
    assertNotNull(archiveInfo);
    assertTrue(archiveInfo.isArchived());
    assertEquals("v123", archiveInfo.getVersionId());
  }

  @Test
  void testHandleArchivedObjectsHeader() {
    DownloadRequest request = new DownloadRequest.Builder()
        .withKey("missing-key")
        .withCheckArchived(true)
        .build();

    S3Exception s3Exception = mockS3ExceptionWithDeleteMarkerHeader(false);

    when(mockS3Client.getObject(
        any(GetObjectRequest.class),
        ArgumentMatchers.<ResponseTransformer<GetObjectResponse, ?>>any()))
        .thenThrow(s3Exception);

    OutputStream out = new ByteArrayOutputStream();
    S3Exception thrown = assertThrows(
        S3Exception.class,
        () -> aws.doDownload(request, out));

    assertEquals(404, thrown.statusCode());
  }

  @Test
  void testHandleArchivedObjects_checkArchivedFalse() {
    DownloadRequest request = new DownloadRequest.Builder()
        .withKey("archived-key")
        .withCheckArchived(false)
        .build();

    S3Exception s3Exception = mockS3ExceptionWithDeleteMarkerHeader(true);

    when(mockS3Client.getObject(
        any(GetObjectRequest.class),
        ArgumentMatchers.<ResponseTransformer<GetObjectResponse, ?>>any()))
        .thenThrow(s3Exception);

    OutputStream out = new ByteArrayOutputStream();
    S3Exception thrown = assertThrows(
        S3Exception.class,
        () -> aws.doDownload(request, out));

    assertEquals(404, thrown.statusCode());
  }

  private S3Exception mockS3ExceptionWithDeleteMarkerHeader(boolean includeHeader) {
    SdkHttpResponse sdkHttpResponse = mock(SdkHttpResponse.class);
    if (includeHeader) {
      when(sdkHttpResponse.firstMatchingHeader("x-amz-delete-marker"))
          .thenReturn(Optional.of("true"));
    } else {
      when(sdkHttpResponse.firstMatchingHeader("x-amz-delete-marker"))
          .thenReturn(Optional.empty());
    }

    AwsErrorDetails errorDetails = mock(AwsErrorDetails.class);
    when(errorDetails.sdkHttpResponse()).thenReturn(sdkHttpResponse);

    S3Exception s3Exception = mock(S3Exception.class);
    when(s3Exception.statusCode()).thenReturn(404);
    when(s3Exception.awsErrorDetails()).thenReturn(errorDetails);
    return s3Exception;
  }

  @Test
  void testClose() {
    // When
    aws.close();

    // Then
    verify(mockS3Client, times(1)).close();
  }

  // ---- New overload: updateObjectRetention(String, String, ObjectRetentionConfig) ----

  private GetObjectRetentionResponse currentRetention(
      ObjectLockRetentionMode mode, Instant retainUntil) {
    return GetObjectRetentionResponse.builder()
        .retention(
            ObjectLockRetention.builder().mode(mode).retainUntilDate(retainUntil).build())
        .build();
  }

  @Test
  void testUpdateObjectRetentionConfig_governanceExtend_setsRetentionWithoutBypass() {
    String key = "test-key";
    Instant current = Instant.now().plusSeconds(3600);
    Instant later = current.plusSeconds(3600);
    when(mockS3Client.getObjectRetention(any(GetObjectRetentionRequest.class)))
        .thenReturn(currentRetention(ObjectLockRetentionMode.GOVERNANCE, current));
    when(mockS3Client.putObjectRetention(any(PutObjectRetentionRequest.class)))
        .thenReturn(PutObjectRetentionResponse.builder().build());

    ObjectRetentionConfig cfg =
        ObjectRetentionConfig.builder()
            .mode(RetentionMode.GOVERNANCE)
            .retainUntilDate(later)
            .build();

    aws.updateObjectRetention(key, null, cfg);

    ArgumentCaptor<PutObjectRetentionRequest> captor =
        ArgumentCaptor.forClass(PutObjectRetentionRequest.class);
    verify(mockS3Client).putObjectRetention(captor.capture());
    PutObjectRetentionRequest sent = captor.getValue();
    assertEquals(ObjectLockRetentionMode.GOVERNANCE, sent.retention().mode());
    assertEquals(later, sent.retention().retainUntilDate());
    org.junit.jupiter.api.Assertions.assertNull(sent.bypassGovernanceRetention());
  }

  @Test
  void testUpdateObjectRetentionConfig_governanceShortenWithBypass_setsBypassTrue() {
    String key = "test-key";
    Instant current = Instant.now().plusSeconds(7200);
    Instant earlier = current.minusSeconds(3600);
    when(mockS3Client.getObjectRetention(any(GetObjectRetentionRequest.class)))
        .thenReturn(currentRetention(ObjectLockRetentionMode.GOVERNANCE, current));
    when(mockS3Client.putObjectRetention(any(PutObjectRetentionRequest.class)))
        .thenReturn(PutObjectRetentionResponse.builder().build());

    ObjectRetentionConfig cfg =
        ObjectRetentionConfig.builder()
            .mode(RetentionMode.GOVERNANCE)
            .retainUntilDate(earlier)
            .bypassGovernanceRetention(Boolean.TRUE)
            .build();

    aws.updateObjectRetention(key, null, cfg);

    ArgumentCaptor<PutObjectRetentionRequest> captor =
        ArgumentCaptor.forClass(PutObjectRetentionRequest.class);
    verify(mockS3Client).putObjectRetention(captor.capture());
    assertEquals(Boolean.TRUE, captor.getValue().bypassGovernanceRetention());
  }

  @Test
  void testUpdateObjectRetentionConfig_governanceShortenNoBypass_throws() {
    String key = "test-key";
    Instant current = Instant.now().plusSeconds(7200);
    Instant earlier = current.minusSeconds(3600);
    when(mockS3Client.getObjectRetention(any(GetObjectRetentionRequest.class)))
        .thenReturn(currentRetention(ObjectLockRetentionMode.GOVERNANCE, current));

    ObjectRetentionConfig cfg =
        ObjectRetentionConfig.builder()
            .mode(RetentionMode.GOVERNANCE)
            .retainUntilDate(earlier)
            .build();

    assertThrows(
        FailedPreconditionException.class, () -> aws.updateObjectRetention(key, null, cfg));
  }

  @Test
  void testUpdateObjectRetentionConfig_complianceShortenEvenWithBypass_throws() {
    String key = "test-key";
    Instant current = Instant.now().plusSeconds(7200);
    Instant earlier = current.minusSeconds(3600);
    when(mockS3Client.getObjectRetention(any(GetObjectRetentionRequest.class)))
        .thenReturn(currentRetention(ObjectLockRetentionMode.COMPLIANCE, current));

    ObjectRetentionConfig cfg =
        ObjectRetentionConfig.builder()
            .mode(RetentionMode.COMPLIANCE)
            .retainUntilDate(earlier)
            .bypassGovernanceRetention(Boolean.TRUE)
            .build();

    assertThrows(
        FailedPreconditionException.class, () -> aws.updateObjectRetention(key, null, cfg));
  }

  @Test
  void testUpdateObjectRetentionConfig_modeDowngrade_throws() {
    String key = "test-key";
    Instant current = Instant.now().plusSeconds(3600);
    Instant later = current.plusSeconds(3600);
    when(mockS3Client.getObjectRetention(any(GetObjectRetentionRequest.class)))
        .thenReturn(currentRetention(ObjectLockRetentionMode.COMPLIANCE, current));

    ObjectRetentionConfig cfg =
        ObjectRetentionConfig.builder()
            .mode(RetentionMode.GOVERNANCE)
            .retainUntilDate(later)
            .build();

    assertThrows(
        FailedPreconditionException.class, () -> aws.updateObjectRetention(key, null, cfg));
  }

  @Test
  void testUpdateObjectRetentionConfig_modeUpgrade_withoutBypass_throws() {
    // GOVERNANCE → COMPLIANCE upgrade requires bypassGovernanceRetention=true; rules helper
    // rejects without it for uniform error reporting across providers.
    String key = "test-key";
    Instant current = Instant.now().plusSeconds(3600);
    Instant later = current.plusSeconds(3600);
    when(mockS3Client.getObjectRetention(any(GetObjectRetentionRequest.class)))
        .thenReturn(currentRetention(ObjectLockRetentionMode.GOVERNANCE, current));

    ObjectRetentionConfig cfg =
        ObjectRetentionConfig.builder()
            .mode(RetentionMode.COMPLIANCE)
            .retainUntilDate(later)
            .build();

    assertThrows(
        FailedPreconditionException.class, () -> aws.updateObjectRetention(key, null, cfg));
  }

  @Test
  void testUpdateObjectRetentionConfig_modeUpgrade_withBypass_setsBypassTrue() {
    String key = "test-key";
    Instant current = Instant.now().plusSeconds(3600);
    Instant later = current.plusSeconds(3600);
    when(mockS3Client.getObjectRetention(any(GetObjectRetentionRequest.class)))
        .thenReturn(currentRetention(ObjectLockRetentionMode.GOVERNANCE, current));
    when(mockS3Client.putObjectRetention(any(PutObjectRetentionRequest.class)))
        .thenReturn(PutObjectRetentionResponse.builder().build());

    ObjectRetentionConfig cfg =
        ObjectRetentionConfig.builder()
            .mode(RetentionMode.COMPLIANCE)
            .retainUntilDate(later)
            .bypassGovernanceRetention(Boolean.TRUE)
            .build();

    aws.updateObjectRetention(key, null, cfg);

    ArgumentCaptor<PutObjectRetentionRequest> captor =
        ArgumentCaptor.forClass(PutObjectRetentionRequest.class);
    verify(mockS3Client).putObjectRetention(captor.capture());
    assertEquals(ObjectLockRetentionMode.COMPLIANCE, captor.getValue().retention().mode());
    assertEquals(Boolean.TRUE, captor.getValue().bypassGovernanceRetention());
  }

  @Test
  void testUpdateObjectRetentionConfig_noCurrentRetention_throws() {
    String key = "test-key";
    when(mockS3Client.getObjectRetention(any(GetObjectRetentionRequest.class)))
        .thenReturn(GetObjectRetentionResponse.builder().build());

    ObjectRetentionConfig cfg =
        ObjectRetentionConfig.builder()
            .mode(RetentionMode.GOVERNANCE)
            .retainUntilDate(Instant.now().plusSeconds(3600))
            .build();

    assertThrows(
        FailedPreconditionException.class, () -> aws.updateObjectRetention(key, null, cfg));
  }

  @Test
  void testDoListBlobVersions() {
    String key = "obj-1";

    ObjectVersion matchingVersion =
        ObjectVersion.builder()
            .key("obj-1")
            .versionId("v1")
            .eTag("etag-v1")
            .size(123L)
            .lastModified(Instant.now())
            .build();
    ObjectVersion nonMatchingVersion =
        ObjectVersion.builder()
            .key("obj-1-extra")
            .versionId("v2")
            .eTag("etag-v2")
            .size(456L)
            .lastModified(Instant.now())
            .build();
    ListObjectVersionsResponse versionsResponse =
        ListObjectVersionsResponse.builder().versions(matchingVersion, nonMatchingVersion).build();

    ListObjectVersionsIterable iterable = mock(ListObjectVersionsIterable.class);
    when(iterable.iterator()).thenReturn(List.of(versionsResponse).iterator());
    when(mockS3Client.listObjectVersionsPaginator(any(ListObjectVersionsRequest.class)))
        .thenReturn(iterable);

    com.salesforce.multicloudj.blob.driver.ListBlobVersionsRequest request =
        ListBlobVersionsRequest.builder()
            .withKey(key)
            .build();
    Iterator<BlobMetadata> versions = aws.listBlobVersions(request);

    assertTrue(versions.hasNext());
    BlobMetadata metadata = versions.next();
    assertEquals("obj-1", metadata.getKey());
    assertEquals("v1", metadata.getVersionId());
    assertEquals("etag-v1", metadata.getETag());
    assertEquals(123L, metadata.getObjectSize());
    assertFalse(versions.hasNext());
  }

  @Test
  void testDoListBlobVersions_multiplePages() {
    String key = "obj-1";

    // Newest-first across pages, matching S3's ordering: page1 holds the newest version.
    Instant t1 = Instant.parse("2024-01-01T00:00:00Z");
    Instant t2 = Instant.parse("2024-01-02T00:00:00Z");
    Instant t3 = Instant.parse("2024-01-03T00:00:00Z");
    ObjectVersion version1 =
        ObjectVersion.builder()
            .key("obj-1")
            .versionId("v1")
            .eTag("etag-v1")
            .size(100L)
            .lastModified(t1)
            .build();
    ObjectVersion version2 =
        ObjectVersion.builder()
            .key("obj-1")
            .versionId("v2")
            .eTag("etag-v2")
            .size(200L)
            .lastModified(t2)
            .build();
    ObjectVersion version3 =
        ObjectVersion.builder()
            .key("obj-1")
            .versionId("v3")
            .eTag("etag-v3")
            .size(300L)
            .lastModified(t3)
            .build();

    ListObjectVersionsResponse page1 =
        ListObjectVersionsResponse.builder().versions(version3).build();
    ListObjectVersionsResponse page2 =
        ListObjectVersionsResponse.builder().versions(version2, version1).build();

    ListObjectVersionsIterable iterable = mock(ListObjectVersionsIterable.class);
    when(iterable.iterator()).thenReturn(List.of(page1, page2).iterator());
    when(mockS3Client.listObjectVersionsPaginator(any(ListObjectVersionsRequest.class)))
        .thenReturn(iterable);

    Iterator<BlobMetadata> versions = aws.listBlobVersions(
        ListBlobVersionsRequest.builder()
            .withKey(key).build());

    List<BlobMetadata> allVersions = new ArrayList<>();
    versions.forEachRemaining(allVersions::add);

    assertEquals(3, allVersions.size());
    assertEquals("v3", allVersions.get(0).getVersionId());
    assertEquals("v2", allVersions.get(1).getVersionId());
    assertEquals("v1", allVersions.get(2).getVersionId());
  }

  @Test
  void testDoListBlobVersions_emptyResult() {
    String key = "obj-1";

    ListObjectVersionsResponse emptyResponse =
        ListObjectVersionsResponse.builder().versions(List.of()).build();

    ListObjectVersionsIterable iterable = mock(ListObjectVersionsIterable.class);
    when(iterable.iterator()).thenReturn(List.of(emptyResponse).iterator());
    when(mockS3Client.listObjectVersionsPaginator(any(ListObjectVersionsRequest.class)))
        .thenReturn(iterable);

    Iterator<BlobMetadata> versions = aws.listBlobVersions(
        ListBlobVersionsRequest.builder()
            .withKey(key).build());

    assertFalse(versions.hasNext());
  }

  @Test
  void testDoListBlobVersions_noSuchElementException() {
    String key = "obj-1";

    ListObjectVersionsResponse emptyResponse =
        ListObjectVersionsResponse.builder().versions(List.of()).build();

    ListObjectVersionsIterable iterable = mock(ListObjectVersionsIterable.class);
    when(iterable.iterator()).thenReturn(List.of(emptyResponse).iterator());
    when(mockS3Client.listObjectVersionsPaginator(any(ListObjectVersionsRequest.class)))
        .thenReturn(iterable);

    Iterator<BlobMetadata> versions = aws.listBlobVersions(
        ListBlobVersionsRequest.builder()
            .withKey(key).build());

    assertThrows(NoSuchElementException.class, versions::next);
  }

  @Test
  void testGetBucketVersioning_enabled() {
    when(mockS3Client.getBucketVersioning(any(GetBucketVersioningRequest.class)))
        .thenReturn(
            GetBucketVersioningResponse.builder()
                .status(software.amazon.awssdk.services.s3.model.BucketVersioningStatus.ENABLED)
                .build());

    BucketVersioningConfiguration result = aws.getBucketVersioning();

    assertEquals(BucketVersioningStatus.ENABLED, result.getStatus());

    ArgumentCaptor<GetBucketVersioningRequest> captor =
        ArgumentCaptor.forClass(GetBucketVersioningRequest.class);
    verify(mockS3Client, times(1)).getBucketVersioning(captor.capture());
    assertEquals("bucket-1", captor.getValue().bucket());
  }

  @Test
  void testGetBucketVersioning_suspended() {
    when(mockS3Client.getBucketVersioning(any(GetBucketVersioningRequest.class)))
        .thenReturn(
            GetBucketVersioningResponse.builder()
                .status(software.amazon.awssdk.services.s3.model.BucketVersioningStatus.SUSPENDED)
                .build());

    BucketVersioningConfiguration result = aws.getBucketVersioning();

    assertEquals(BucketVersioningStatus.SUSPENDED, result.getStatus());
  }

  @Test
  void testGetBucketVersioning_neverConfiguredMapsToUnversioned() {
    // S3 returns a response with no status element for a bucket that has never had versioning
    // configured; the SDK surfaces this as a null status.
    when(mockS3Client.getBucketVersioning(any(GetBucketVersioningRequest.class)))
        .thenReturn(GetBucketVersioningResponse.builder().build());

    BucketVersioningConfiguration result = aws.getBucketVersioning();

    assertEquals(BucketVersioningStatus.UNVERSIONED, result.getStatus());
  }

  @Test
  void testGetBucketVersioning_nonexistentBucketThrowsS3Exception() {
    S3Exception noSuchBucket =
        (S3Exception)
            S3Exception.builder().message("NoSuchBucket").statusCode(404).build();
    when(mockS3Client.getBucketVersioning(any(GetBucketVersioningRequest.class)))
        .thenThrow(noSuchBucket);

    assertThrows(S3Exception.class, () -> aws.getBucketVersioning());
  }

  @Test
  void testGetBucketVersioning_serviceExceptionPropagates() {
    AwsServiceException exception =
        (AwsServiceException)
            AwsServiceException.builder().message("boom").statusCode(500).build();
    when(mockS3Client.getBucketVersioning(any(GetBucketVersioningRequest.class)))
        .thenThrow(exception);

    assertThrows(AwsServiceException.class, () -> aws.getBucketVersioning());
  }

  @Test
  void testBuildS3ClientWithMetricsEnabledAddsRequestMetricsPublisher() {
    AwsBlobStore.Builder builder = metricsStoreBuilder();
    builder.withMetricsEnabled(true);

    ClientOverrideConfiguration config = buildAndApplyOverrideConfiguration(builder);

    assertEquals(1, config.metricPublishers().size());
    assertInstanceOf(AwsRequestMetricsPublisher.class, config.metricPublishers().get(0));
    assertFalse(config.retryStrategy().isPresent());
  }

  @Test
  void testBuildS3ClientWithMetricsAndRetryConfigAppliesBoth() {
    AwsBlobStore.Builder builder = metricsStoreBuilder();
    builder.withMetricsEnabled(true);
    builder.withRetryConfig(
        RetryConfig.builder()
            .mode(RetryConfig.Mode.FIXED)
            .maxAttempts(2)
            .fixedDelayMillis(1L)
            .build());

    ClientOverrideConfiguration config = buildAndApplyOverrideConfiguration(builder);

    assertInstanceOf(AwsRequestMetricsPublisher.class, config.metricPublishers().get(0));
    assertTrue(config.retryStrategy().isPresent());
  }

  @Test
  void testBuildS3ClientWithMetricsDisabledSkipsOverrideConfiguration() {
    S3ClientBuilder mockBuilder = S3Client.builder();
    clearInvocations(mockBuilder);
    AwsBlobStore.Builder builder = metricsStoreBuilder();
    builder.withMetricsEnabled(false);

    builder.build();

    verify(mockBuilder, never()).overrideConfiguration(any(Consumer.class));
  }

  private AwsBlobStore.Builder metricsStoreBuilder() {
    AwsBlobStore.Builder builder = new AwsBlobStore.Builder();
    builder.withBucket("bucket-1");
    builder.withRegion("us-east-2");
    builder.withOpenTelemetry(OpenTelemetry.noop());
    return builder;
  }

  @SuppressWarnings("unchecked")
  private ClientOverrideConfiguration buildAndApplyOverrideConfiguration(
      AwsBlobStore.Builder builder) {
    S3ClientBuilder mockBuilder = S3Client.builder();
    clearInvocations(mockBuilder);

    builder.build();

    ArgumentCaptor<Consumer<ClientOverrideConfiguration.Builder>> captor =
        ArgumentCaptor.forClass(Consumer.class);
    verify(mockBuilder).overrideConfiguration(captor.capture());
    ClientOverrideConfiguration.Builder config = ClientOverrideConfiguration.builder();
    captor.getValue().accept(config);
    return config.build();
  }
}
