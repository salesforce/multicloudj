package com.salesforce.multicloudj.blob.ali;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;

import com.aliyun.sdk.service.oss2.Defaults;
import com.aliyun.sdk.service.oss2.models.CopyObjectResult;
import com.aliyun.sdk.service.oss2.models.DeleteMultipleObjectsResult;
import com.aliyun.sdk.service.oss2.models.DeletedInfo;
import com.aliyun.sdk.service.oss2.models.GetBucketVersioningResult;
import com.aliyun.sdk.service.oss2.models.GetObjectResult;
import com.aliyun.sdk.service.oss2.models.HeadObjectResult;
import com.aliyun.sdk.service.oss2.models.InitiateMultipartUpload;
import com.aliyun.sdk.service.oss2.models.InitiateMultipartUploadResult;
import com.aliyun.sdk.service.oss2.models.ListObjectsV2Request;
import com.aliyun.sdk.service.oss2.models.ListPartsResult;
import com.aliyun.sdk.service.oss2.models.Part;
import com.aliyun.sdk.service.oss2.models.PutObjectResult;
import com.aliyun.sdk.service.oss2.models.UploadPartResult;
import com.aliyun.sdk.service.oss2.models.VersioningConfiguration;
import com.aliyun.sdk.service.oss2.transport.BinaryData;
import com.aliyun.sdk.service.oss2.transport.HttpClientOptions;
import com.salesforce.multicloudj.blob.driver.BlobIdentifier;
import com.salesforce.multicloudj.blob.driver.BlobMetadata;
import com.salesforce.multicloudj.blob.driver.BucketVersioningStatus;
import com.salesforce.multicloudj.blob.driver.Checksum;
import com.salesforce.multicloudj.blob.driver.ChecksumMethod;
import com.salesforce.multicloudj.blob.driver.CopyRequest;
import com.salesforce.multicloudj.blob.driver.DownloadRequest;
import com.salesforce.multicloudj.blob.driver.ListBlobsPageRequest;
import com.salesforce.multicloudj.blob.driver.ListBlobsRequest;
import com.salesforce.multicloudj.blob.driver.MultipartPart;
import com.salesforce.multicloudj.blob.driver.MultipartUpload;
import com.salesforce.multicloudj.blob.driver.MultipartUploadRequest;
import com.salesforce.multicloudj.blob.driver.ObjectLockInfo;
import com.salesforce.multicloudj.blob.driver.PresignedOperation;
import com.salesforce.multicloudj.blob.driver.PresignedUrlRequest;
import com.salesforce.multicloudj.blob.driver.RetentionMode;
import com.salesforce.multicloudj.blob.driver.UploadPartResponse;
import com.salesforce.multicloudj.blob.driver.UploadRequest;
import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.exceptions.ItemFailure;
import com.salesforce.multicloudj.common.exceptions.SubstrateSdkException;
import com.salesforce.multicloudj.common.exceptions.UnSupportedOperationException;
import com.salesforce.multicloudj.common.exceptions.UnknownException;
import com.salesforce.multicloudj.common.observability.OperationContext;
import com.salesforce.multicloudj.common.retries.RetryConfig;
import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

public class AliTransformerTest {

  private static final String BUCKET = "some-bucket";
  private final AliTransformer transformer = new AliTransformer(BUCKET);

  @Test
  void testBucket() {
    assertEquals(BUCKET, transformer.getBucket());
  }

  @Test
  void testToPutObjectRequest() {
    var key = "some-key";
    var metadata = Map.of("some-key", "some-value");
    var tags = Map.of("tag-key", "tag-value");

    var request =
        UploadRequest.builder().withKey(key).withMetadata(metadata).withTags(tags).build();
    BinaryData body =
        BinaryData.fromBytes("data".getBytes());

    var actual = transformer.toPutObjectRequest(request, body);
    assertEquals(BUCKET, actual.bucket());
    assertEquals(key, actual.key());
    assertEquals("some-value", actual.metadata().get("some-key"));
    assertEquals("tag-key=tag-value", actual.tagging());
  }

  @Test
  void testToPutObjectRequest_tagValueWithReservedCharsIsUrlEncoded() {
    var request =
        UploadRequest.builder().withKey("key").withTags(Map.of("Env", "a b/c=d")).build();

    var actual = transformer.toPutObjectRequest(request, BinaryData.fromBytes("data".getBytes()));

    assertEquals("Env=a%20b%2Fc%3Dd", actual.tagging());
  }

  @Test
  void testToPutObjectRequest_nonAsciiTagValueIsUtf8PercentEncoded() {
    var request = UploadRequest.builder().withKey("key").withTags(Map.of("k", "é")).build();

    var actual = transformer.toPutObjectRequest(request, BinaryData.fromBytes("data".getBytes()));

    assertEquals("k=%C3%A9", actual.tagging());
  }

  @Test
  void testToPutObjectRequestWithCreateIfAbsentForbidsOverwrite() {
    UploadRequest request =
        UploadRequest.builder().withKey("some-key").withCreateIfAbsent(true).build();

    var actual =
        transformer.toPutObjectRequest(request, BinaryData.fromBytes("data".getBytes()));

    assertEquals(Boolean.TRUE, actual.forbidOverwrite());
  }

  @Test
  void testToPutObjectRequestWithKmsKey() {
    var key = "some-key";
    var metadata = Map.of("some-key", "some-value");
    var kmsKeyId = "alias/my-kms-key";

    var request =
        UploadRequest.builder().withKey(key).withMetadata(metadata).withKmsKeyId(kmsKeyId).build();
    BinaryData body =
        BinaryData.fromBytes("data".getBytes());

    var actual = transformer.toPutObjectRequest(request, body);
    assertEquals(BUCKET, actual.bucket());
    assertEquals(key, actual.key());
    assertEquals("some-value", actual.metadata().get("some-key"));
    assertEquals("KMS", actual.serverSideEncryption());
    assertEquals(kmsKeyId, actual.serverSideEncryptionKeyId());
  }

  @Test
  void testToPutObjectRequestWithoutKmsKey() {
    var key = "some-key";
    var metadata = Map.of("some-key", "some-value");

    var request = UploadRequest.builder().withKey(key).withMetadata(metadata).build();
    BinaryData body =
        BinaryData.fromBytes("data".getBytes());

    var actual = transformer.toPutObjectRequest(request, body);
    assertEquals(BUCKET, actual.bucket());
    assertEquals(key, actual.key());
    assertEquals("some-value", actual.metadata().get("some-key"));
    assertNull(actual.serverSideEncryption());
  }

  @Test
  void testToPutObjectRequest_useKmsManagedKey_setsKmsWithoutKeyId() {
    var request =
        UploadRequest.builder().withKey("some-key").withUseKmsManagedKey(true).build();
    BinaryData body =
        BinaryData.fromBytes("data".getBytes());

    var actual = transformer.toPutObjectRequest(request, body);

    assertEquals("KMS", actual.serverSideEncryption());
    assertNull(actual.serverSideEncryptionKeyId());
  }

  @Test
  void testToPutObjectRequest_explicitKmsKeyIdTakesPrecedenceOverManagedKey() {
    var kmsKeyId = "alias/my-kms-key";
    var request =
        UploadRequest.builder()
            .withKey("some-key")
            .withKmsKeyId(kmsKeyId)
            .withUseKmsManagedKey(true)
            .build();
    BinaryData body =
        BinaryData.fromBytes("data".getBytes());

    var actual = transformer.toPutObjectRequest(request, body);

    assertEquals("KMS", actual.serverSideEncryption());
    assertEquals(kmsKeyId, actual.serverSideEncryptionKeyId());
  }

  @Test
  void testToPutObjectRequest_correlationIdStamped() {
    var ctx = OperationContext.builder()
        .correlationId("req-abc-123").build();
    var request = UploadRequest.builder()
        .withKey("some-key")
        .withMetadata(Map.of("user-key", "user-value"))
        .withOperationContext(ctx)
        .build();
    BinaryData body = BinaryData.fromBytes("data".getBytes());

    var actual = transformer.toPutObjectRequest(request, body);

    assertEquals("user-value", actual.metadata().get("user-key"));
    assertEquals(
        "req-abc-123",
        actual.metadata().get(
            AliTransformer.CORRELATION_ID_METADATA_KEY),
        "transformer must persist the correlation_id under"
            + " the well-known metadata key");
  }

  @Test
  void testToPutObjectRequest_correlationIdNotInjectedWhenContextMissing() {
    var metadata = Map.of("user-key", "user-value");
    var request = UploadRequest.builder()
        .withKey("some-key")
        .withMetadata(metadata)
        .build();
    BinaryData body = BinaryData.fromBytes("data".getBytes());

    var actual = transformer.toPutObjectRequest(request, body);

    assertEquals(metadata, actual.metadata());
    assertFalse(
        actual.metadata().containsKey(
            AliTransformer.CORRELATION_ID_METADATA_KEY),
        "no injection when the request carries no"
            + " OperationContext");
  }

  @Test
  void testToPutObjectRequest_userSuppliedCorrelationIdNotOverwritten() {
    var ctx = OperationContext.builder()
        .correlationId("sdk-generated").build();
    var request = UploadRequest.builder()
        .withKey("some-key")
        .withMetadata(Map.of(
            AliTransformer.CORRELATION_ID_METADATA_KEY,
            "user-supplied"))
        .withOperationContext(ctx)
        .build();
    BinaryData body = BinaryData.fromBytes("data".getBytes());

    var actual = transformer.toPutObjectRequest(request, body);

    assertEquals(
        "user-supplied",
        actual.metadata().get(
            AliTransformer.CORRELATION_ID_METADATA_KEY),
        "application's explicit metadata value must take"
            + " precedence over the SDK's");
  }

  @Test
  void testToPutObjectRequest_customCorrelationIdKeyUsed() {
    var ctx = OperationContext.builder()
        .correlationId("req-abc-123")
        .correlationIdKey("x-custom-corr")
        .build();
    var request = UploadRequest.builder()
        .withKey("some-key")
        .withMetadata(Map.of("user-key", "user-value"))
        .withOperationContext(ctx)
        .build();
    BinaryData body = BinaryData.fromBytes("data".getBytes());

    var actual = transformer.toPutObjectRequest(request, body);

    assertEquals("user-value", actual.metadata().get("user-key"));
    assertEquals(
        "req-abc-123",
        actual.metadata().get("x-custom-corr"),
        "custom correlation id key must be used when provided");
    assertFalse(
        actual.metadata().containsKey(
            AliTransformer.CORRELATION_ID_METADATA_KEY),
        "default key must not be present when custom key is used");
  }

  @Test
  void testToPutObjectRequest_customKeyNotOverwrittenWhenAppSuppliesIt() {
    var ctx = OperationContext.builder()
        .correlationId("sdk-generated")
        .correlationIdKey("x-custom-corr")
        .build();
    var request = UploadRequest.builder()
        .withKey("some-key")
        .withMetadata(Map.of("x-custom-corr", "user-supplied"))
        .withOperationContext(ctx)
        .build();
    BinaryData body = BinaryData.fromBytes("data".getBytes());

    var actual = transformer.toPutObjectRequest(request, body);

    assertEquals(
        "user-supplied",
        actual.metadata().get("x-custom-corr"),
        "application's explicit metadata value must take"
            + " precedence over the SDK's even with custom key");
  }

  private Map<String, String> putMetadataFor(
      OperationContext ctx, Map<String, String> userMetadata) {
    var request = UploadRequest.builder()
        .withKey("some-key")
        .withMetadata(userMetadata)
        .withOperationContext(ctx)
        .build();
    return transformer
        .toPutObjectRequest(request, BinaryData.fromBytes("data".getBytes()))
        .metadata();
  }

  @Test
  void testToPutObjectRequest_serviceAndTenantIdStamped() {
    var ctx = OperationContext.builder()
        .serviceId("svc-1")
        .tenantId("tenant-1")
        .correlationId("req-abc-123")
        .build();

    var metadata = putMetadataFor(ctx, Map.of("user-key", "user-value"));

    assertEquals("svc-1", metadata.get("sdk-logging-service-id"));
    assertEquals("tenant-1", metadata.get("sdk-logging-tenant-id"));
    assertEquals("req-abc-123", metadata.get("sdk-logging-correlation-id"));
    assertEquals("user-value", metadata.get("user-key"));
  }

  @Test
  void testToPutObjectRequest_onlyServiceIdStampedWhenTenantIdMissing() {
    var ctx = OperationContext.builder().serviceId("svc-1").build();

    var metadata = putMetadataFor(ctx, Map.of());

    assertEquals("svc-1", metadata.get("sdk-logging-service-id"));
    assertFalse(metadata.containsKey("sdk-logging-tenant-id"));
  }

  @Test
  void testToPutObjectRequest_onlyTenantIdStampedWhenServiceIdMissing() {
    var ctx = OperationContext.builder().tenantId("tenant-1").build();

    var metadata = putMetadataFor(ctx, Map.of());

    assertEquals("tenant-1", metadata.get("sdk-logging-tenant-id"));
    assertFalse(metadata.containsKey("sdk-logging-service-id"));
  }

  @Test
  void testToPutObjectRequest_blankServiceAndTenantIdSkipped() {
    var ctx = OperationContext.builder()
        .serviceId("   ")
        .tenantId("")
        .build();

    var metadata = putMetadataFor(ctx, Map.of("user-key", "user-value"));

    assertEquals(Map.of("user-key", "user-value"), metadata);
  }

  @Test
  void testToPutObjectRequest_userSuppliedServiceAndTenantIdNotOverwritten() {
    var ctx = OperationContext.builder()
        .serviceId("sdk-service")
        .tenantId("sdk-tenant")
        .build();

    var metadata = putMetadataFor(ctx, Map.of(
        "sdk-logging-service-id", "user-service",
        "sdk-logging-tenant-id", "user-tenant"));

    assertEquals("user-service", metadata.get("sdk-logging-service-id"));
    assertEquals("user-tenant", metadata.get("sdk-logging-tenant-id"));
  }

  @Test
  void testToPutObjectRequest_userSuppliedServiceIdDoesNotBlockTenantId() {
    var ctx = OperationContext.builder()
        .serviceId("sdk-service")
        .tenantId("sdk-tenant")
        .build();

    var metadata = putMetadataFor(ctx, Map.of("sdk-logging-service-id", "user-service"));

    assertEquals("user-service", metadata.get("sdk-logging-service-id"));
    assertEquals("sdk-tenant", metadata.get("sdk-logging-tenant-id"));
  }

  @Test
  void testToPutObjectRequest_serviceAndTenantIdNotInjectedWhenContextMissing() {
    var metadata = putMetadataFor(null, Map.of("user-key", "user-value"));

    assertEquals(Map.of("user-key", "user-value"), metadata);
  }

  @Test
  void testToUploadResponse() {
    UploadRequest request =
        UploadRequest.builder()
            .withKey("some-key")
            .withMetadata(Map.of("some-key", "some-value"))
            .build();
    PutObjectResult result =
        mock(PutObjectResult.class);
    doReturn("\"etag\"").when(result).eTag();
    doReturn("version-1").when(result).versionId();

    var actual = transformer.toUploadResponse(request, result);

    assertEquals(request.getKey(), actual.getKey());
    assertEquals("version-1", actual.getVersionId());
    assertEquals("etag", actual.getETag());
  }

  @Test
  void testToDeleteObjectRequest() {
    var actual = transformer.toDeleteObjectRequest("key1", "v1");
    assertEquals(BUCKET, actual.bucket());
    assertEquals("key1", actual.key());
    assertEquals("v1", actual.versionId());

    var actualNoVersion = transformer.toDeleteObjectRequest("key2", null);
    assertEquals(BUCKET, actualNoVersion.bucket());
    assertEquals("key2", actualNoVersion.key());
    assertNull(actualNoVersion.versionId());
  }

  @Test
  void testToDeleteMultipleObjectsRequest() {
    Collection<BlobIdentifier> objects =
        List.of(
            new BlobIdentifier("key1", "v1"),
            new BlobIdentifier("key2", null),
            new BlobIdentifier("key3", "v3"));

    var actual = transformer.toDeleteMultipleObjectsRequest(objects);

    assertEquals(BUCKET, actual.bucket());
    var delete = actual.delete();
    assertFalse(delete.quiet());
    var ids = delete.objects();
    assertEquals(3, ids.size());
    assertEquals("key1", ids.get(0).key());
    assertEquals("v1", ids.get(0).versionId());
    assertEquals("key2", ids.get(1).key());
    assertNull(ids.get(1).versionId());
    assertEquals("key3", ids.get(2).key());
    assertEquals("v3", ids.get(2).versionId());
  }

  private static DeletedInfo deleted(String key, String versionId) {
    return DeletedInfo.newBuilder().key(key).versionId(versionId).build();
  }

  private static DeleteMultipleObjectsResult resultOf(DeletedInfo... infos) {
    return resultOf(List.of(infos));
  }

  private static DeleteMultipleObjectsResult resultOf(List<DeletedInfo> infos) {
    DeleteMultipleObjectsResult result = mock(DeleteMultipleObjectsResult.class);
    doReturn(infos).when(result).deletedObjects();
    return result;
  }

  private static List<String> failedIds(List<ItemFailure> failures) {
    List<String> ids = new ArrayList<>();
    for (ItemFailure failure : failures) {
      String versionId = failure.getAttributes().get(BlobIdentifier.VERSION_ID_ATTRIBUTE);
      ids.add(failure.getItemId() + (versionId == null ? "" : "@" + versionId));
    }
    return ids;
  }

  @Test
  void testToBatchDeleteFailures_allDeleted() {
    List<ItemFailure> failures =
        transformer.toBatchDeleteFailures(
            List.of(new BlobIdentifier("a", null), new BlobIdentifier("b", "v1")),
            resultOf(deleted("a", null), deleted("b", "v1")));

    assertTrue(failures.isEmpty());
  }

  @Test
  void testToBatchDeleteFailures_nullResultFailsEverything() {
    List<ItemFailure> failures =
        transformer.toBatchDeleteFailures(
            List.of(new BlobIdentifier("a", null), new BlobIdentifier("b", "v1")), null);

    assertEquals(List.of("a", "b@v1"), failedIds(failures));
  }

  @Test
  void testToBatchDeleteFailures_nullDeletedListFailsEverything() {
    DeleteMultipleObjectsResult result = mock(DeleteMultipleObjectsResult.class);
    doReturn(null).when(result).deletedObjects();

    List<ItemFailure> failures =
        transformer.toBatchDeleteFailures(List.of(new BlobIdentifier("a", null)), result);

    assertEquals(List.of("a"), failedIds(failures));
  }

  @Test
  void testToBatchDeleteFailures_emptyDeletedListFailsEverything() {
    List<ItemFailure> failures =
        transformer.toBatchDeleteFailures(
            List.of(new BlobIdentifier("a", null), new BlobIdentifier("b", null)), resultOf());

    assertEquals(List.of("a", "b"), failedIds(failures));
  }

  @Test
  void testToBatchDeleteFailures_partialFailureListsOnlyUnconfirmed() {
    List<ItemFailure> failures =
        transformer.toBatchDeleteFailures(
            List.of(
                new BlobIdentifier("a", null),
                new BlobIdentifier("held", null),
                new BlobIdentifier("c", null)),
            resultOf(deleted("a", null), deleted("c", null)));

    assertEquals(List.of("held"), failedIds(failures));
  }

  @Test
  void testToBatchDeleteFailures_missingVersionOfDeletedKeyIsReported() {
    List<ItemFailure> failures =
        transformer.toBatchDeleteFailures(
            List.of(new BlobIdentifier("k", "v1"), new BlobIdentifier("k", "v2")),
            resultOf(deleted("k", "v1")));

    assertEquals(List.of("k@v2"), failedIds(failures));
  }

  @Test
  void testToBatchDeleteFailures_versionedEntryDoesNotConfirmUnversionedRequest() {
    List<ItemFailure> failures =
        transformer.toBatchDeleteFailures(
            List.of(new BlobIdentifier("k", null)), resultOf(deleted("k", "v1")));

    assertEquals(List.of("k"), failedIds(failures));
  }

  @Test
  void testToBatchDeleteFailures_unversionedEntryDoesNotConfirmVersionedRequest() {
    List<ItemFailure> failures =
        transformer.toBatchDeleteFailures(
            List.of(new BlobIdentifier("k", "v1")), resultOf(deleted("k", null)));

    assertEquals(List.of("k@v1"), failedIds(failures));
  }

  @Test
  void testToBatchDeleteFailures_deleteMarkerConfirmsUnversionedRequestAndItsMarkerVersion() {
    DeletedInfo marker =
        DeletedInfo.newBuilder()
            .key("k")
            .deleteMarker(true)
            .deleteMarkerVersionId("marker-1")
            .build();

    assertTrue(
        transformer
            .toBatchDeleteFailures(List.of(new BlobIdentifier("k", null)), resultOf(marker))
            .isEmpty());
    assertTrue(
        transformer
            .toBatchDeleteFailures(List.of(new BlobIdentifier("k", "marker-1")), resultOf(marker))
            .isEmpty());
    assertEquals(
        List.of("k@other"),
        failedIds(
            transformer.toBatchDeleteFailures(
                List.of(new BlobIdentifier("k", "other")), resultOf(marker))));
  }

  @Test
  void testToBatchDeleteFailures_duplicateRequestsYieldOneFailure() {
    List<ItemFailure> failures =
        transformer.toBatchDeleteFailures(
            List.of(
                new BlobIdentifier("k", "v1"),
                new BlobIdentifier("k", "v1"),
                new BlobIdentifier("k", "v1")),
            resultOf());

    assertEquals(List.of("k@v1"), failedIds(failures));
  }

  @Test
  void testToBatchDeleteFailures_blankVersionIdTreatedAsUnversioned() {
    assertTrue(
        transformer
            .toBatchDeleteFailures(
                List.of(new BlobIdentifier("k", "  ")), resultOf(deleted("k", "")))
            .isEmpty());

    List<ItemFailure> failures =
        transformer.toBatchDeleteFailures(
            List.of(new BlobIdentifier("k", " ")), resultOf(deleted("k", "v1")));
    assertEquals(List.of("k"), failedIds(failures));
    assertTrue(failures.get(0).getAttributes().isEmpty());
  }

  @Test
  void testToBatchDeleteFailures_nullEntriesAndNullKeysAreIgnored() {
    List<DeletedInfo> deletedObjects = new ArrayList<>();
    deletedObjects.add(null);
    deletedObjects.add(DeletedInfo.newBuilder().versionId("v1").build());
    deletedObjects.add(deleted("b", null));
    DeleteMultipleObjectsResult result = resultOf(deletedObjects);

    List<ItemFailure> failures =
        transformer.toBatchDeleteFailures(
            List.of(new BlobIdentifier("a", null), new BlobIdentifier("b", null)), result);

    assertEquals(List.of("a"), failedIds(failures));
  }

  @Test
  void testToBatchDeleteFailures_specialCharacterKeysMatchExactly() {
    List<String> keys = List.of("a b", "a+b", "a%20b", "a&b", "é/テスト");
    List<BlobIdentifier> requested = new ArrayList<>();
    for (String key : keys) {
      requested.add(new BlobIdentifier(key, null));
    }

    assertTrue(
        transformer
            .toBatchDeleteFailures(
                requested,
                resultOf(
                    deleted("a b", null),
                    deleted("a+b", null),
                    deleted("a%20b", null),
                    deleted("a&b", null),
                    deleted("é/テスト", null)))
            .isEmpty());

    List<ItemFailure> failures =
        transformer.toBatchDeleteFailures(requested, resultOf(deleted("a b", null)));
    assertEquals(
        List.of("a+b", "a%20b", "a&b", "é/テスト"), failedIds(failures));
  }

  @Test
  void testToBatchDeleteFailures_preservesRequestOrder() {
    List<ItemFailure> failures =
        transformer.toBatchDeleteFailures(
            List.of(
                new BlobIdentifier("z", null),
                new BlobIdentifier("a", "v2"),
                new BlobIdentifier("m", null),
                new BlobIdentifier("a", "v1")),
            resultOf(deleted("m", null)));

    assertEquals(List.of("z", "a@v2", "a@v1"), failedIds(failures));
  }

  @Test
  void testToBatchDeleteFailures_attributesCarryVersionIdOnlyWhenRequested() {
    List<ItemFailure> failures =
        transformer.toBatchDeleteFailures(
            List.of(new BlobIdentifier("a", null), new BlobIdentifier("b", "v9")), resultOf());

    assertTrue(failures.get(0).getAttributes().isEmpty());
    assertEquals(
        Map.of(BlobIdentifier.VERSION_ID_ATTRIBUTE, "v9"), failures.get(1).getAttributes());
  }

  @Test
  void testToBatchDeleteFailures_itemExceptionIsPlainNonRetryableSdkException() {
    ItemFailure failure =
        transformer
            .toBatchDeleteFailures(List.of(new BlobIdentifier("k", "v1")), resultOf())
            .get(0);

    SubstrateSdkException exception = failure.getException();
    assertEquals(SubstrateSdkException.class, exception.getClass());
    assertFalse(exception instanceof UnknownException);
    assertFalse(exception.isRetryable());
    assertTrue(exception.getMessage().contains("key=k"));
    assertTrue(exception.getMessage().contains("versionId=v1"));
  }

  @Test
  void testToCopyObjectRequest() {
    CopyRequest request =
        CopyRequest.builder()
            .srcKey("key1")
            .srcVersionId("v1")
            .destBucket("bucket2")
            .destKey("key2")
            .build();

    var actual = transformer.toCopyObjectRequest(request);

    assertEquals(BUCKET, actual.sourceBucket());
    assertEquals("key1", actual.sourceKey());
    assertEquals("v1", actual.sourceVersionId());
    assertEquals("bucket2", actual.bucket());
    assertEquals("key2", actual.key());
  }

  @Test
  void testToCopyResponse_withLastModifiedHeader() {
    CopyObjectResult result =
        mock(CopyObjectResult.class);
    doReturn("v2").when(result).versionId();
    doReturn("\"etag\"").when(result).eTag();
    doReturn("Fri, 15 May 2026 10:30:00 GMT").when(result).lastModified();

    var actual = transformer.toCopyResponse("key2", result);

    assertEquals("key2", actual.getKey());
    assertEquals("v2", actual.getVersionId());
    assertEquals("etag", actual.getETag());
    assertNotNull(actual.getLastModified());
  }

  @Test
  void testToCopyResponse_withNullLastModifiedHeader() {
    CopyObjectResult result =
        mock(CopyObjectResult.class);
    doReturn("v2").when(result).versionId();
    doReturn("\"etag\"").when(result).eTag();
    doReturn(null).when(result).lastModified();

    var actual = transformer.toCopyResponse("key2", result);

    assertEquals("key2", actual.getKey());
    assertEquals("v2", actual.getVersionId());
    assertEquals("etag", actual.getETag());
    assertNull(actual.getLastModified());
  }

  @Test
  void testToInitiateMultipartUploadRequest() {
    Map<String, String> metadata = Map.of("key1", "value1", "key2", "value2");
    MultipartUploadRequest request =
        new MultipartUploadRequest.Builder().withKey("key").withMetadata(metadata).build();

    var actual = transformer.toInitiateMultipartUploadRequest(request);

    assertEquals(BUCKET, actual.bucket());
    assertEquals("key", actual.key());
    assertEquals(metadata, actual.metadata());
  }

  @Test
  void testToInitiateMultipartUploadRequest_tagValueWithReservedCharsIsUrlEncoded() {
    MultipartUploadRequest request =
        new MultipartUploadRequest.Builder()
            .withKey("key")
            .withTags(Map.of("Env", "a b/c=d"))
            .build();

    var actual = transformer.toInitiateMultipartUploadRequest(request);

    assertEquals("Env=a%20b%2Fc%3Dd", actual.tagging());
  }

  @Test
  void testToInitiateMultipartUploadRequest_tagDelimitersCannotInjectExtraTags() {
    MultipartUploadRequest request =
        new MultipartUploadRequest.Builder()
            .withKey("key")
            .withTags(Map.of("k&x=y", "v&z=1"))
            .build();

    var actual = transformer.toInitiateMultipartUploadRequest(request);

    assertEquals("k%26x%3Dy=v%26z%3D1", actual.tagging());
  }

  @Test
  void testToInitiateMultipartUploadRequest_plainTagsAreUnchanged() {
    MultipartUploadRequest request =
        new MultipartUploadRequest.Builder()
            .withKey("key")
            .withTags(Map.of("expiration-days", "30"))
            .build();

    var actual = transformer.toInitiateMultipartUploadRequest(request);

    assertEquals("expiration-days=30", actual.tagging());
  }

  private Map<String, String> initiateMetadataFor(
      OperationContext ctx, Map<String, String> userMetadata) {
    var request = new MultipartUploadRequest.Builder()
        .withKey("some-key")
        .withMetadata(userMetadata)
        .withOperationContext(ctx)
        .build();
    return transformer.toInitiateMultipartUploadRequest(request).metadata();
  }

  @Test
  void testToInitiateMultipartUploadRequest_serviceTenantAndCorrelationIdStamped() {
    var ctx = OperationContext.builder()
        .serviceId("svc-1")
        .tenantId("tenant-1")
        .correlationId("req-abc-123")
        .build();

    var metadata = initiateMetadataFor(ctx, Map.of("user-key", "user-value"));

    assertEquals("svc-1", metadata.get("sdk-logging-service-id"));
    assertEquals("tenant-1", metadata.get("sdk-logging-tenant-id"));
    assertEquals("req-abc-123", metadata.get("sdk-logging-correlation-id"));
    assertEquals("user-value", metadata.get("user-key"));
    assertEquals(4, metadata.size());
  }

  @Test
  void testToInitiateMultipartUploadRequest_onlyServiceIdStamped() {
    var ctx = OperationContext.builder().serviceId("svc-1").build();

    var metadata = initiateMetadataFor(ctx, Map.of());

    assertEquals(Map.of("sdk-logging-service-id", "svc-1"), metadata);
  }

  @Test
  void testToInitiateMultipartUploadRequest_onlyTenantIdStamped() {
    var ctx = OperationContext.builder().tenantId("tenant-1").build();

    var metadata = initiateMetadataFor(ctx, Map.of());

    assertEquals(Map.of("sdk-logging-tenant-id", "tenant-1"), metadata);
  }

  @Test
  void testToInitiateMultipartUploadRequest_blankIdsSkipped() {
    var ctx = OperationContext.builder()
        .serviceId("   ")
        .tenantId("")
        .correlationId(" ")
        .build();

    var metadata = initiateMetadataFor(ctx, Map.of("user-key", "user-value"));

    assertEquals(Map.of("user-key", "user-value"), metadata);
  }

  @Test
  void testToInitiateMultipartUploadRequest_callerSuppliedKeysNotOverwritten() {
    var ctx = OperationContext.builder()
        .serviceId("svc-1")
        .tenantId("tenant-1")
        .correlationId("req-abc-123")
        .build();

    var metadata = initiateMetadataFor(ctx, Map.of(
        "sdk-logging-service-id", "app-svc",
        "sdk-logging-tenant-id", "app-tenant",
        "sdk-logging-correlation-id", "app-corr"));

    assertEquals("app-svc", metadata.get("sdk-logging-service-id"));
    assertEquals("app-tenant", metadata.get("sdk-logging-tenant-id"));
    assertEquals("app-corr", metadata.get("sdk-logging-correlation-id"));
  }

  @Test
  void testToInitiateMultipartUploadRequest_oneCallerKeyDoesNotBlockOthers() {
    var ctx = OperationContext.builder()
        .serviceId("svc-1")
        .tenantId("tenant-1")
        .correlationId("req-abc-123")
        .build();

    var metadata = initiateMetadataFor(ctx, Map.of("sdk-logging-service-id", "app-svc"));

    assertEquals("app-svc", metadata.get("sdk-logging-service-id"));
    assertEquals("tenant-1", metadata.get("sdk-logging-tenant-id"));
    assertEquals("req-abc-123", metadata.get("sdk-logging-correlation-id"));
  }

  @Test
  void testToInitiateMultipartUploadRequest_nullContextLeavesMetadataUnchanged() {
    var metadata = initiateMetadataFor(null, Map.of("user-key", "user-value"));

    assertEquals(Map.of("user-key", "user-value"), metadata);
  }

  @Test
  void testToInitiateMultipartUploadRequest_noContextAndNoMetadataYieldsEmptyMetadata() {
    var request = new MultipartUploadRequest.Builder().withKey("some-key").build();

    assertTrue(transformer.toInitiateMultipartUploadRequest(request).metadata().isEmpty());
  }

  @Test
  void testToInitiateMultipartUploadRequest_customCorrelationIdKeyUsed() {
    var ctx = OperationContext.builder()
        .correlationId("req-abc-123")
        .correlationIdKey("x-custom-corr")
        .build();

    var metadata = initiateMetadataFor(ctx, Map.of());

    assertEquals(Map.of("x-custom-corr", "req-abc-123"), metadata);
    assertFalse(metadata.containsKey("sdk-logging-correlation-id"));
  }

  @Test
  void testToMultipartUpload_handleMetadataIsStampedMap() {
    var ctx = OperationContext.builder().serviceId("svc-1").tenantId("tenant-1").build();
    var request = new MultipartUploadRequest.Builder()
        .withKey("key")
        .withMetadata(Map.of("user-key", "user-value"))
        .withOperationContext(ctx)
        .build();

    var actual = transformer.toMultipartUpload(mockInitiateResult(), request);

    assertEquals(
        Map.of("user-key", "user-value",
            "sdk-logging-service-id", "svc-1",
            "sdk-logging-tenant-id", "tenant-1"),
        actual.getMetadata());
  }

  @Test
  void testToMultipartUpload_nullContextHandleMetadataEqualsInput() {
    Map<String, String> metadata = Map.of("user-key", "user-value");
    var request = new MultipartUploadRequest.Builder()
        .withKey("key").withMetadata(metadata).build();

    var actual = transformer.toMultipartUpload(mockInitiateResult(), request);

    assertEquals(metadata, actual.getMetadata());
  }

  private InitiateMultipartUploadResult mockInitiateResult() {
    InitiateMultipartUploadResult result = mock(InitiateMultipartUploadResult.class);
    InitiateMultipartUpload upload = mock(InitiateMultipartUpload.class);
    doReturn(upload).when(result).initiateMultipartUpload();
    doReturn(BUCKET).when(upload).bucket();
    doReturn("key").when(upload).key();
    doReturn("uploadId").when(upload).uploadId();
    return result;
  }

  @Test
  void testToInitiateMultipartUploadRequest_useKmsManagedKey_setsKmsWithoutKeyId() {
    MultipartUploadRequest request =
        new MultipartUploadRequest.Builder().withKey("key").withUseKmsManagedKey(true).build();

    var actual = transformer.toInitiateMultipartUploadRequest(request);

    assertEquals("KMS", actual.serverSideEncryption());
    assertNull(actual.serverSideEncryptionKeyId());
  }

  @Test
  void testToInitiateMultipartUploadRequest_explicitKmsKeyIdTakesPrecedenceOverManagedKey() {
    String kmsKeyId = "alias/my-kms-key";
    MultipartUploadRequest request =
        new MultipartUploadRequest.Builder()
            .withKey("key")
            .withKmsKeyId(kmsKeyId)
            .withUseKmsManagedKey(true)
            .build();

    var actual = transformer.toInitiateMultipartUploadRequest(request);

    assertEquals("KMS", actual.serverSideEncryption());
    assertEquals(kmsKeyId, actual.serverSideEncryptionKeyId());
  }

  @Test
  void testToMultipartUpload() {
    InitiateMultipartUploadResult result =
        mock(InitiateMultipartUploadResult.class);
    InitiateMultipartUpload upload =
        mock(InitiateMultipartUpload.class);
    doReturn(upload).when(result).initiateMultipartUpload();
    doReturn(BUCKET).when(upload).bucket();
    doReturn("key").when(upload).key();
    doReturn("uploadId").when(upload).uploadId();
    Map<String, String> metadata = Map.of("key1", "value1", "key2", "value2");
    MultipartUploadRequest request = new MultipartUploadRequest.Builder()
        .withKey("key").withMetadata(metadata).withContentType("text/plain").build();

    var actual = transformer.toMultipartUpload(result, request);

    assertEquals(BUCKET, actual.getBucket());
    assertEquals("key", actual.getKey());
    assertEquals("uploadId", actual.getId());
    assertEquals(metadata, actual.getMetadata());
    assertEquals("text/plain", actual.getContentType());
  }

  @Test
  void testToMultipartUploadWithKms() {
    InitiateMultipartUploadResult result =
        mock(InitiateMultipartUploadResult.class);
    InitiateMultipartUpload upload =
        mock(InitiateMultipartUpload.class);
    doReturn(upload).when(result).initiateMultipartUpload();
    doReturn(BUCKET).when(upload).bucket();
    doReturn("key").when(upload).key();
    doReturn("uploadId").when(upload).uploadId();
    Map<String, String> metadata = Map.of("key1", "value1", "key2", "value2");
    String kmsKeyId = "test-kms-key-id";
    MultipartUploadRequest request = new MultipartUploadRequest.Builder()
        .withKey("key").withMetadata(metadata).withKmsKeyId(kmsKeyId).build();

    var actual = transformer.toMultipartUpload(result, request);

    assertEquals(BUCKET, actual.getBucket());
    assertEquals("key", actual.getKey());
    assertEquals("uploadId", actual.getId());
    assertEquals(metadata, actual.getMetadata());
    assertEquals(kmsKeyId, actual.getKmsKeyId());
  }

  @Test
  void testToMultipartUpload_checksumEnabledNoAlgorithm_defaultsToCrc64() {
    // OSS's native object checksum is CRC64-ECMA. When checksumming is enabled without an explicit
    // algorithm, the stored MultipartUpload should reflect CRC64 so the value surfaced at
    // completion is honestly labeled.
    InitiateMultipartUploadResult result =
        mock(InitiateMultipartUploadResult.class);
    InitiateMultipartUpload upload =
        mock(InitiateMultipartUpload.class);
    doReturn(upload).when(result).initiateMultipartUpload();
    doReturn(BUCKET).when(upload).bucket();
    doReturn("key").when(upload).key();
    doReturn("uploadId").when(upload).uploadId();
    MultipartUploadRequest request = new MultipartUploadRequest.Builder()
        .withKey("key").withChecksumEnabled(true).build();

    var actual = transformer.toMultipartUpload(result, request);

    assertTrue(actual.isChecksumEnabled());
    assertEquals(ChecksumMethod.CRC64, actual.getChecksumAlgorithm());
  }

  @Test
  void testToMultipartUpload_explicitCrc64_preserved() {
    InitiateMultipartUploadResult result =
        mock(InitiateMultipartUploadResult.class);
    InitiateMultipartUpload upload =
        mock(InitiateMultipartUpload.class);
    doReturn(upload).when(result).initiateMultipartUpload();
    doReturn(BUCKET).when(upload).bucket();
    doReturn("key").when(upload).key();
    doReturn("uploadId").when(upload).uploadId();
    MultipartUploadRequest request = new MultipartUploadRequest.Builder()
        .withKey("key").withChecksumAlgorithm(ChecksumMethod.CRC64).build();

    var actual = transformer.toMultipartUpload(result, request);

    assertTrue(actual.isChecksumEnabled());
    assertEquals(ChecksumMethod.CRC64, actual.getChecksumAlgorithm());
  }

  @Test
  void testToMultipartUpload_checksumDisabled_algorithmStaysNull() {
    InitiateMultipartUploadResult result =
        mock(InitiateMultipartUploadResult.class);
    InitiateMultipartUpload upload =
        mock(InitiateMultipartUpload.class);
    doReturn(upload).when(result).initiateMultipartUpload();
    doReturn(BUCKET).when(upload).bucket();
    doReturn("key").when(upload).key();
    doReturn("uploadId").when(upload).uploadId();
    MultipartUploadRequest request = new MultipartUploadRequest.Builder()
        .withKey("key").build();

    var actual = transformer.toMultipartUpload(result, request);

    assertFalse(actual.isChecksumEnabled());
    assertNull(actual.getChecksumAlgorithm());
  }

  @Test
  void testRejectUnsupportedChecksum_allowsCrc64AndNull() {
    // CRC64 is OSS's native algorithm; null means "use the substrate default" — both allowed.
    AliTransformer.rejectUnsupportedChecksum(ChecksumMethod.CRC64);
    AliTransformer.rejectUnsupportedChecksum(null);
  }

  @Test
  void testRejectUnsupportedChecksum_rejectsCrc32cAndSha256() {
    assertThrows(UnSupportedOperationException.class,
        () -> AliTransformer.rejectUnsupportedChecksum(ChecksumMethod.CRC32C));
    assertThrows(UnSupportedOperationException.class,
        () -> AliTransformer.rejectUnsupportedChecksum(ChecksumMethod.SHA256));
  }

  @Test
  void testToUploadPartRequest() {
    MultipartUpload mpu =
        MultipartUpload.builder()
            .bucket(BUCKET)
            .key("key")
            .id("uploadId")
            .build();
    byte[] content = "Test data".getBytes();
    InputStream inputStream = new ByteArrayInputStream(content);
    MultipartPart mpp = new MultipartPart(1, inputStream, content.length);

    var actual = transformer.toUploadPartRequest(mpu, mpp);

    assertEquals(BUCKET, actual.bucket());
    assertEquals("key", actual.key());
    assertEquals("uploadId", actual.uploadId());
    assertEquals(1L, actual.partNumber());
    assertEquals((long) content.length, actual.contentLength());
  }

  @Test
  void testToUploadPartResponse() {
    byte[] content = "Test data".getBytes();
    InputStream inputStream = new ByteArrayInputStream(content);
    MultipartPart mpp = new MultipartPart(1, inputStream, content.length);
    UploadPartResult result =
        mock(UploadPartResult.class);
    doReturn("\"etag\"").when(result).eTag();

    var actual = transformer.toUploadPartResponse(mpp, result);

    assertEquals("etag", actual.getEtag());
    assertEquals(1, actual.getPartNumber());
    assertEquals(content.length, actual.getSizeInBytes());
  }

  @Test
  void testToCompleteMultipartUploadRequest() {
    MultipartUpload mpu =
        MultipartUpload.builder().bucket(BUCKET).key("key").id("uploadId").build();
    List<UploadPartResponse> parts =
        List.of(new UploadPartResponse(1, "etag1", 50), new UploadPartResponse(2, "etag2", 50));

    var actual = transformer.toCompleteMultipartUploadRequest(mpu, parts);

    assertEquals(BUCKET, actual.bucket());
    assertEquals("key", actual.key());
    assertEquals("uploadId", actual.uploadId());
    var actualParts = actual.completeMultipartUpload().parts();
    assertEquals(1L, actualParts.get(0).partNumber());
    assertEquals("etag1", actualParts.get(0).eTag());
    assertEquals(2L, actualParts.get(1).partNumber());
    assertEquals("etag2", actualParts.get(1).eTag());
  }

  @Test
  void testToListPartsRequest() {
    MultipartUpload mpu =
        MultipartUpload.builder().bucket(BUCKET).key("key").id("uploadId").build();

    var actual = transformer.toListPartsRequest(mpu);

    assertEquals(BUCKET, actual.bucket());
    assertEquals("key", actual.key());
    assertEquals("uploadId", actual.uploadId());
  }

  @Test
  void testToListUploadPartResponse() {
    ListPartsResult result =
        mock(ListPartsResult.class);
    Part part2 =
        Part.newBuilder()
            .partNumber(2L).eTag("\"etag2\"").size(50L).build();
    Part part1 =
        Part.newBuilder()
            .partNumber(1L).eTag("\"etag1\"").size(100L).build();
    doReturn(List.of(part2, part1)).when(result).parts();

    var actual = transformer.toListUploadPartResponse(result);

    assertEquals(1, actual.get(0).getPartNumber());
    assertEquals("etag1", actual.get(0).getEtag());
    assertEquals(100L, actual.get(0).getSizeInBytes());
    assertEquals(2, actual.get(1).getPartNumber());
    assertEquals("etag2", actual.get(1).getEtag());
    assertEquals(50L, actual.get(1).getSizeInBytes());
  }

  @Test
  void testToAbortMultipartUploadRequest() {
    MultipartUpload mpu =
        MultipartUpload.builder().bucket(BUCKET).key("key").id("uploadId").build();

    var actual = transformer.toAbortMultipartUploadRequest(mpu);

    assertEquals(BUCKET, actual.bucket());
    assertEquals("key", actual.key());
    assertEquals("uploadId", actual.uploadId());
  }

  @Test
  void testToPresignedUploadRequest() {
    Map<String, String> metadata = Map.of("key-1", "value-1");
    Map<String, String> tags = Map.of("tag-1", "tag-value-1");
    Duration duration = Duration.ofHours(12);
    PresignedUrlRequest presignedUploadRequest =
        PresignedUrlRequest.builder()
            .type(PresignedOperation.UPLOAD)
            .key("object-1")
            .metadata(metadata)
            .tags(tags)
            .duration(duration)
            .build();

    var actual = transformer.toPresignedPutObjectRequest(presignedUploadRequest);

    assertEquals(BUCKET, actual.bucket());
    assertEquals("object-1", actual.key());
    assertEquals("tag-1=tag-value-1", actual.tagging());
    assertEquals("value-1", actual.metadata().get("key-1"));
  }

  @Test
  void testToPresignedUploadRequest_tagValueWithReservedCharsIsUrlEncoded() {
    PresignedUrlRequest request =
        PresignedUrlRequest.builder()
            .type(PresignedOperation.UPLOAD)
            .key("object-1")
            .tags(Map.of("Env", "a b/c=d"))
            .duration(Duration.ofHours(1))
            .build();

    var actual = transformer.toPresignedPutObjectRequest(request);

    assertEquals("Env=a%20b%2Fc%3Dd", actual.tagging());
  }

  @Test
  void testToPresignedUploadRequestWithKmsKey() {
    Map<String, String> metadata = Map.of("key-1", "value-1");
    String kmsKeyId = "alias/my-kms-key";
    Duration duration = Duration.ofHours(12);
    PresignedUrlRequest presignedUploadRequest =
        PresignedUrlRequest.builder()
            .type(PresignedOperation.UPLOAD)
            .key("object-1")
            .metadata(metadata)
            .kmsKeyId(kmsKeyId)
            .duration(duration)
            .build();

    var actual = transformer.toPresignedPutObjectRequest(presignedUploadRequest);

    assertEquals(BUCKET, actual.bucket());
    assertEquals("object-1", actual.key());
    assertEquals("KMS", actual.serverSideEncryption());
    assertEquals(kmsKeyId, actual.serverSideEncryptionKeyId());
    assertEquals("value-1", actual.metadata().get("key-1"));
  }

  @Test
  void testToPresignedUploadRequestWithoutKmsKey() {
    Map<String, String> metadata = Map.of("key-1", "value-1");
    Duration duration = Duration.ofHours(12);
    PresignedUrlRequest presignedUploadRequest =
        PresignedUrlRequest.builder()
            .type(PresignedOperation.UPLOAD)
            .key("object-1")
            .metadata(metadata)
            .duration(duration)
            .build();

    var actual = transformer.toPresignedPutObjectRequest(presignedUploadRequest);

    assertEquals(BUCKET, actual.bucket());
    assertEquals("object-1", actual.key());
    assertNull(actual.serverSideEncryption());
    assertNull(actual.serverSideEncryptionKeyId());
    assertEquals("value-1", actual.metadata().get("key-1"));
  }

  @Test
  void testToPresignedPutObjectRequest_withConstraints() {
    PresignedUrlRequest request =
        PresignedUrlRequest.builder()
            .type(PresignedOperation.UPLOAD)
            .key("object-1")
            .duration(Duration.ofHours(1))
            .contentLength(1024)
            .contentType("application/json")
            .build();

    var actual = transformer.toPresignedPutObjectRequest(request);

    assertEquals(BUCKET, actual.bucket());
    assertEquals("object-1", actual.key());
    assertEquals(Integer.valueOf(1024), actual.contentLength());
    assertEquals("application/json", actual.contentType());
  }

  @Test
  void testToPresignedPutObjectRequest_contentLengthOverflow() {
    PresignedUrlRequest request =
        PresignedUrlRequest.builder()
            .type(PresignedOperation.UPLOAD)
            .key("object-1")
            .duration(Duration.ofHours(1))
            .contentLength((long) Integer.MAX_VALUE + 1)
            .build();

    assertThrows(
        InvalidArgumentException.class,
        () -> transformer.toPresignedPutObjectRequest(request));
  }

  @Test
  void testToPresignedPutObjectRequest_withChecksumCrc32c() {
    PresignedUrlRequest request =
        PresignedUrlRequest.builder()
            .type(PresignedOperation.UPLOAD)
            .key("object-1")
            .duration(Duration.ofHours(1))
            .checksumValue("abc123==")
            .checksumAlgorithm(ChecksumMethod.CRC32C)
            .build();

    var actual = transformer.toPresignedPutObjectRequest(request);

    assertEquals(BUCKET, actual.bucket());
    assertEquals("object-1", actual.key());
    assertEquals("abc123==", actual.headers().get("x-oss-hash-crc64ecma"));
  }

  @Test
  void testToPresignedPutObjectRequest_withChecksumSha256() {
    PresignedUrlRequest request =
        PresignedUrlRequest.builder()
            .type(PresignedOperation.UPLOAD)
            .key("object-1")
            .duration(Duration.ofHours(1))
            .checksumValue("sha256val==")
            .checksumAlgorithm(ChecksumMethod.SHA256)
            .build();

    var actual = transformer.toPresignedPutObjectRequest(request);

    assertEquals("sha256val==", actual.headers().get("x-oss-content-sha256"));
  }

  @Test
  void testToPresignedDownloadRequest() {
    Duration duration = Duration.ofHours(12);
    PresignedUrlRequest presignedDownloadRequest =
        PresignedUrlRequest.builder()
            .type(PresignedOperation.DOWNLOAD)
            .key("object-1")
            .duration(duration)
            .build();

    var actual = transformer.toPresignedGetObjectRequest(presignedDownloadRequest);

    assertEquals(BUCKET, actual.bucket());
    assertEquals("object-1", actual.key());
    assertNull(actual.responseContentDisposition());
  }

  @Test
  void testToPresignedGetObjectRequest_withContentDisposition() {
    PresignedUrlRequest presignedDownloadRequest =
        PresignedUrlRequest.builder()
            .type(PresignedOperation.DOWNLOAD)
            .key("object-1")
            .duration(Duration.ofHours(12))
            .contentDisposition("attachment; filename=\"report.pdf\"")
            .build();

    var actual = transformer.toPresignedGetObjectRequest(presignedDownloadRequest);

    assertEquals(BUCKET, actual.bucket());
    assertEquals("object-1", actual.key());
    assertEquals(
        "attachment; filename=\"report.pdf\"", actual.responseContentDisposition());
  }

  @Test
  void testToPresignedPutObjectRequest_ignoresContentDisposition() {
    PresignedUrlRequest presignedUploadRequest =
        PresignedUrlRequest.builder()
            .type(PresignedOperation.UPLOAD)
            .key("object-1")
            .duration(Duration.ofHours(12))
            .contentDisposition("attachment; filename=\"report.pdf\"")
            .build();

    var actual = transformer.toPresignedPutObjectRequest(presignedUploadRequest);

    assertEquals(BUCKET, actual.bucket());
    assertEquals("object-1", actual.key());
    assertNull(actual.contentDisposition());
  }

  @Test
  void testToPresignOptions() {
    Duration duration = Duration.ofHours(12);
    PresignedUrlRequest request =
        PresignedUrlRequest.builder()
            .type(PresignedOperation.UPLOAD)
            .key("object-1")
            .duration(duration)
            .build();

    var actual = transformer.toPresignOptions(request);

    assertTrue(actual.expiration().isPresent());
  }

  @Test
  void testToListObjectsRequest_fromPageRequest() {
    ListBlobsPageRequest request =
        ListBlobsPageRequest.builder()
            .withDelimiter(":")
            .withPrefix("some/prefix/path/thingie")
            .withPaginationToken("next-token")
            .withMaxResults(100)
            .build();

    ListObjectsV2Request actual =
        transformer.toListObjectsRequest(request);
    assertEquals(BUCKET, actual.bucket());
    assertEquals(request.getDelimiter(), actual.delimiter());
    assertEquals(request.getPrefix(), actual.prefix());
    assertEquals(request.getPaginationToken(), actual.continuationToken());
    assertEquals(request.getMaxResults().longValue(), actual.maxKeys());
  }

  @Test
  void testToListObjectsRequest_fromListBlobsRequest() {
    ListBlobsRequest request =
        new ListBlobsRequest.Builder().withPrefix("abc").withDelimiter("/").build();

    ListObjectsV2Request actual =
        transformer.toListObjectsRequest(request, "cont-token");
    assertEquals(BUCKET, actual.bucket());
    assertEquals("abc", actual.prefix());
    assertEquals("/", actual.delimiter());
    assertEquals("cont-token", actual.continuationToken());
  }

  @Test
  void testToListObjectsRequest_nullContinuationToken() {
    ListBlobsRequest request =
        new ListBlobsRequest.Builder().withPrefix("xyz").build();

    ListObjectsV2Request actual =
        transformer.toListObjectsRequest(request, null);
    assertEquals(BUCKET, actual.bucket());
    assertEquals("xyz", actual.prefix());
    assertNull(actual.continuationToken());
  }


  @Test
  void testToInitiateMultipartUploadRequestWithContentType() {
    MultipartUploadRequest request =
        new MultipartUploadRequest.Builder()
            .withKey("test-key")
            .withContentType("application/x-directory")
            .build();

    var result = transformer.toInitiateMultipartUploadRequest(request);

    assertEquals("application/x-directory", result.contentType());
  }

  @Test
  void testToPutObjectRequestWithStorageClass() {
    UploadRequest uploadRequest =
        UploadRequest.builder().withKey("test-key").withStorageClass("IA").build();

    BinaryData body =
        BinaryData.fromBytes("test data".getBytes());
    var result = transformer.toPutObjectRequest(uploadRequest, body);

    assertEquals(BUCKET, result.bucket());
    assertEquals("test-key", result.key());
    assertEquals("IA", result.storageClass());
  }

  @Test
  void testToPutObjectRequest_WithSha256Checksum() {
    UploadRequest uploadRequest =
        UploadRequest.builder()
            .withKey("test-key")
            .withChecksumValue("abc123sha256value")
            .withChecksumAlgorithm(ChecksumMethod.SHA256)
            .build();

    BinaryData body =
        BinaryData.fromBytes("data".getBytes());
    var result = transformer.toPutObjectRequest(uploadRequest, body);

    assertEquals("abc123sha256value", result.headers().get("x-oss-content-sha256"));
    assertNull(result.headers().get("x-oss-hash-crc64ecma"));
  }

  @Test
  void testToPutObjectRequest_WithCrc64Checksum() {
    UploadRequest uploadRequest =
        UploadRequest.builder()
            .withKey("test-key")
            .withChecksumValue("12345678901234")
            .build();

    BinaryData body =
        BinaryData.fromBytes("data".getBytes());
    var result = transformer.toPutObjectRequest(uploadRequest, body);

    assertEquals("12345678901234", result.headers().get("x-oss-hash-crc64ecma"));
    assertNull(result.headers().get("x-oss-content-sha256"));
  }

  @Test
  void testToMultipartUpload_WithChecksumAlgorithm() {
    InitiateMultipartUploadResult result =
        mock(InitiateMultipartUploadResult.class);
    InitiateMultipartUpload upload =
        mock(InitiateMultipartUpload.class);
    doReturn(upload).when(result).initiateMultipartUpload();
    doReturn(BUCKET).when(upload).bucket();
    doReturn("key").when(upload).key();
    doReturn("uploadId").when(upload).uploadId();
    MultipartUploadRequest request = new MultipartUploadRequest.Builder()
        .withKey("key")
        .withChecksumAlgorithm(ChecksumMethod.SHA256)
        .build();

    var actual = transformer.toMultipartUpload(result, request);

    assertEquals(BUCKET, actual.getBucket());
    assertEquals("key", actual.getKey());
    assertEquals("uploadId", actual.getId());
    assertEquals(ChecksumMethod.SHA256, actual.getChecksumAlgorithm());
  }

  @Test
  void testToPutObjectRequestWithContentType() {
    UploadRequest uploadRequest =
        UploadRequest.builder().withKey("test-key").withContentType("text/plain").build();

    BinaryData body =
        BinaryData.fromBytes("data".getBytes());
    var result = transformer.toPutObjectRequest(uploadRequest, body);

    assertEquals(BUCKET, result.bucket());
    assertEquals("test-key", result.key());
    assertEquals("text/plain", result.contentType());
  }

  @Test
  void testToAliRetryerExponentialMode() {
    RetryConfig config = RetryConfig.builder()
        .mode(RetryConfig.Mode.EXPONENTIAL)
        .maxAttempts(5)
        .initialDelayMillis(200L)
        .maxDelayMillis(10000L)
        .build();

    var retryer = AliTransformer.toAliRetryer(config);

    assertNotNull(retryer);
    assertEquals(5, retryer.maxAttempts());
    // Verify delay is within expected range (EqualJitterBackoff adds jitter)
    Duration delay = retryer.retryDelay(1, new RuntimeException("test"));
    assertNotNull(delay);
    assertTrue(delay.toMillis() >= 100);
    assertTrue(delay.toMillis() <= 10000);
  }

  @Test
  void testToAliRetryerFixedMode() {
    RetryConfig config = RetryConfig.builder()
        .mode(RetryConfig.Mode.FIXED)
        .maxAttempts(3)
        .fixedDelayMillis(500L)
        .build();

    var retryer = AliTransformer.toAliRetryer(config);

    assertNotNull(retryer);
    assertEquals(3, retryer.maxAttempts());
    Duration delay = retryer.retryDelay(1, new RuntimeException("test"));
    assertEquals(500L, delay.toMillis());
  }

  @Test
  void testToAliRetryerNullConfigThrows() {
    InvalidArgumentException ex = assertThrows(InvalidArgumentException.class,
        () -> AliTransformer.toAliRetryer(null));
    assertEquals("RetryConfig cannot be null", ex.getMessage());
  }

  @Test
  void testToAliRetryerNoModeUsesDefaults() {
    RetryConfig config = RetryConfig.builder()
        .maxAttempts(4)
        .build();

    var retryer = AliTransformer.toAliRetryer(config);

    assertNotNull(retryer);
    assertEquals(4, retryer.maxAttempts());
    // The SDK default is full-jitter backoff, which draws each delay uniformly from
    // [0, cap), so any single delay may legitimately be 0 ms.
    boolean anyPositive = false;
    for (int i = 0; i < 100; i++) {
      Duration delay = retryer.retryDelay(1, new RuntimeException("test"));
      assertNotNull(delay);
      assertFalse(delay.isNegative(), "Default backoff produced a negative delay: " + delay);
      assertTrue(delay.compareTo(Defaults.MAX_BACKOFF) <= 0,
          "Default backoff exceeded the SDK maximum: " + delay);
      anyPositive |= !delay.isZero();
    }
    assertTrue(anyPositive, "Default backoff produced only zero delays");
  }






  @Test
  void testToBlobMetadata_locked_populatesObjectLockInfoFromHeaders() {
    // OSS surfaces object-lock state on HeadObject as response headers (verified live against
    // a versioned + WORM-enabled bucket). The transformer must read those headers and build an
    // ObjectLockInfo.
    Map<String, String> headers =
        Map.of(
            "x-oss-object-worm-mode", "GOVERNANCE",
            "x-oss-object-worm-retain-until-date", "2026-06-10T23:49:51.000Z",
            "x-oss-object-worm-legal-hold", "ON");
    HeadObjectResult result =
        HeadObjectResult.newBuilder()
            .headers(headers)
            .build();

    BlobMetadata metadata = transformer.toBlobMetadata("k", result);

    ObjectLockInfo info = metadata.getObjectLockInfo();
    assertNotNull(info, "objectLockInfo should be populated when worm headers are present");
    assertEquals(
        RetentionMode.GOVERNANCE, info.getMode());
    assertEquals(Instant.parse("2026-06-10T23:49:51.000Z"), info.getRetainUntilDate());
    assertTrue(info.isLegalHold());
    // OSS has no event-based-hold concept; AWS leaves it null too.
    assertNull(info.getUseEventBasedHold());
  }

  @Test
  void testToBlobMetadata_complianceModeWithoutLegalHold_populatesPartial() {
    // COMPLIANCE retention with no legal hold: legalHold should be false, mode COMPLIANCE.
    Map<String, String> headers =
        Map.of(
            "x-oss-object-worm-mode", "COMPLIANCE",
            "x-oss-object-worm-retain-until-date", "2030-01-01T00:00:00.000Z");
    HeadObjectResult result =
        HeadObjectResult.newBuilder()
            .headers(headers)
            .build();

    ObjectLockInfo info =
        transformer.toBlobMetadata("k", result).getObjectLockInfo();

    assertNotNull(info);
    assertEquals(
        RetentionMode.COMPLIANCE, info.getMode());
    assertEquals(Instant.parse("2030-01-01T00:00:00.000Z"), info.getRetainUntilDate());
    assertFalse(info.isLegalHold());
  }

  @Test
  void testToBlobMetadata_legalHoldOnlyWithoutRetention_populatesObjectLockInfo() {
    // OSS allows legal hold without retention. The transformer must still surface
    // objectLockInfo with mode=null and legalHold=true so callers can act on the hold.
    Map<String, String> headers = Map.of("x-oss-object-worm-legal-hold", "ON");
    HeadObjectResult result =
        HeadObjectResult.newBuilder()
            .headers(headers)
            .build();

    ObjectLockInfo info =
        transformer.toBlobMetadata("k", result).getObjectLockInfo();

    assertNotNull(info,
        "objectLockInfo should be populated even when only legal hold is set");
    assertNull(info.getMode());
    assertNull(info.getRetainUntilDate());
    assertTrue(info.isLegalHold());
  }

  @Test
  void testToBlobMetadata_noWormHeaders_objectLockInfoIsNull() {
    // No worm-related headers on the response — objectLockInfo should remain null, matching
    // the AWS guard ("extract object lock info if present").
    Map<String, String> headers =
        Map.of(
            "Content-Type", "application/octet-stream",
            "ETag", "\"abc\"",
            "x-oss-storage-class", "Standard");
    HeadObjectResult result =
        HeadObjectResult.newBuilder()
            .headers(headers)
            .build();

    BlobMetadata metadata = transformer.toBlobMetadata("k", result);

    assertNull(metadata.getObjectLockInfo(),
        "objectLockInfo should be null when no x-oss-object-worm-* headers are present");
  }

  @Test
  void testToBlobMetadata_caseInsensitiveHeaderLookup() {
    // OSS header casing is conventionally lowercase, but the SDK headers Map should not
    // dictate behavior here. Use mixed casing to verify the lookup is case-insensitive.
    Map<String, String> headers =
        Map.of(
            "X-OSS-Object-Worm-Mode", "GOVERNANCE",
            "X-OSS-Object-Worm-Retain-Until-Date", "2026-06-10T23:49:51.000Z",
            "X-OSS-Object-Worm-Legal-Hold", "on");
    HeadObjectResult result =
        HeadObjectResult.newBuilder()
            .headers(headers)
            .build();

    ObjectLockInfo info =
        transformer.toBlobMetadata("k", result).getObjectLockInfo();

    assertNotNull(info);
    assertEquals(
        RetentionMode.GOVERNANCE, info.getMode());
    assertTrue(info.isLegalHold(),
        "legal-hold value comparison should be case-insensitive (\"on\" -> true)");
  }

  @Test
  void testToBlobMetadata_unknownWormMode_leavesModeNullBestEffort() {
    // OSS returns a worm-mode value the SDK enum does not recognize. The read is best-effort and
    // must not throw: objectLockInfo is still populated (the other worm headers are present),
    // mode falls back to null, and the remaining fields are unaffected.
    Map<String, String> headers =
        Map.of(
            "x-oss-object-worm-mode", "UNKNOWN_MODE",
            "x-oss-object-worm-retain-until-date", "2026-06-10T23:49:51.000Z",
            "x-oss-object-worm-legal-hold", "ON");
    HeadObjectResult result =
        HeadObjectResult.newBuilder()
            .headers(headers)
            .build();

    ObjectLockInfo info =
        transformer.toBlobMetadata("k", result).getObjectLockInfo();

    assertNotNull(info,
        "objectLockInfo should still be populated when other worm headers are present");
    assertNull(info.getMode(),
        "an unrecognized worm-mode must fall back to null rather than throw");
    assertEquals(Instant.parse("2026-06-10T23:49:51.000Z"), info.getRetainUntilDate());
    assertTrue(info.isLegalHold());
  }

  @Test
  void testToBlobMetadata_malformedRetainUntilDate_leavesRetainUntilNullBestEffort() {
    // OSS returns a retain-until-date that is not valid ISO-8601. The read is best-effort and must
    // not throw: objectLockInfo is still populated, retainUntilDate falls back to null, and the
    // mode/legal-hold fields parse normally.
    Map<String, String> headers =
        Map.of(
            "x-oss-object-worm-mode", "GOVERNANCE",
            "x-oss-object-worm-retain-until-date", "not-a-valid-date",
            "x-oss-object-worm-legal-hold", "ON");
    HeadObjectResult result =
        HeadObjectResult.newBuilder()
            .headers(headers)
            .build();

    ObjectLockInfo info =
        transformer.toBlobMetadata("k", result).getObjectLockInfo();

    assertNotNull(info);
    assertEquals(
        RetentionMode.GOVERNANCE, info.getMode());
    assertNull(info.getRetainUntilDate(),
        "an unparseable retain-until-date must fall back to null rather than throw");
    assertTrue(info.isLegalHold());
  }

  @Test
  void testToHttpClientOptionsAllNullKeepsSdkDefaults() {
    // When no inputs are supplied, the produced options must match the OSS SDK defaults so a
    // client built from them behaves identically to the SDK's own default client.
    var defaults = HttpClientOptions.custom().build();

    var options = AliTransformer.toHttpClientOptions(null, null, null, null);

    assertNotNull(options);
    assertEquals(defaults.maxConnections(), options.maxConnections());
    assertEquals(defaults.keepAliveTimeout(), options.keepAliveTimeout());
    assertEquals(defaults.readWriteTimeout(), options.readWriteTimeout());
    assertEquals(defaults.connectTimeout(), options.connectTimeout());
    assertNull(options.proxyHost());
  }

  @Test
  void testToHttpClientOptionsAppliesMaxConnectionsAndIdleTimeout() {
    var options = AliTransformer.toHttpClientOptions(
        null, null, 42, Duration.ofSeconds(75));

    assertEquals(42, options.maxConnections());
    assertEquals(Duration.ofSeconds(75), options.keepAliveTimeout());
  }

  @Test
  void testToHttpClientOptionsPreservesProxyHostAndReadWriteTimeout() {
    // Supplying a custom client bypasses the SDK's own option derivation, so the transport
    // fields the driver otherwise sets (proxyHost, readWriteTimeout) must survive.
    var options = AliTransformer.toHttpClientOptions(
        "proxy.example.com:8080", Duration.ofSeconds(20), 10, Duration.ofSeconds(50));

    assertEquals("proxy.example.com:8080", options.proxyHost());
    assertEquals(Duration.ofSeconds(20), options.readWriteTimeout());
    assertEquals(10, options.maxConnections());
    assertEquals(Duration.ofSeconds(50), options.keepAliveTimeout());
  }

  @Test
  void testToHttpClientOptionsOnlyIdleTimeoutLeavesMaxConnectionsDefault() {
    var defaults = HttpClientOptions.custom().build();

    var options = AliTransformer.toHttpClientOptions(
        null, null, null, Duration.ofSeconds(90));

    assertEquals(Duration.ofSeconds(90), options.keepAliveTimeout());
    assertEquals(defaults.maxConnections(), options.maxConnections(),
        "maxConnections must keep the SDK default when only idle timeout is set");
  }

  @Test
  void testToPutObjectRequest_md5_routesToContentMd5() {
    var request = UploadRequest.builder()
        .withKey("some-key")
        .withChecksumValue("rL0Y20zC+Fzt72VPzMSk2A==")
        .withChecksumAlgorithm(ChecksumMethod.MD5)
        .build();
    com.aliyun.sdk.service.oss2.transport.BinaryData body =
        com.aliyun.sdk.service.oss2.transport.BinaryData.fromBytes("data".getBytes());

    var actual = transformer.toPutObjectRequest(request, body);

    assertEquals("rL0Y20zC+Fzt72VPzMSk2A==", actual.contentMd5());
    // MD5 must NOT also be written to the inert OSS hash headers.
    assertNull(actual.headers().get("x-oss-hash-crc64ecma"));
    assertNull(actual.headers().get("x-oss-content-sha256"));
  }

  @Test
  void testToPutObjectRequest_crc64_stillUsesInertHeaderNotContentMd5() {
    // Option B: non-MD5 algorithms are unchanged (routed to the OSS hash header, not Content-MD5).
    var request = UploadRequest.builder()
        .withKey("some-key")
        .withChecksumValue("12345")
        .withChecksumAlgorithm(ChecksumMethod.CRC64)
        .build();
    com.aliyun.sdk.service.oss2.transport.BinaryData body =
        com.aliyun.sdk.service.oss2.transport.BinaryData.fromBytes("data".getBytes());

    var actual = transformer.toPutObjectRequest(request, body);

    assertNull(actual.contentMd5());
    assertEquals("12345", actual.headers().get("x-oss-hash-crc64ecma"));
  }

  @Test
  void testToPresignedPutObjectRequest_md5_routesToContentMd5() {
    PresignedUrlRequest request = PresignedUrlRequest.builder()
        .type(PresignedOperation.UPLOAD)
        .key("object-1")
        .duration(Duration.ofHours(1))
        .checksumValue("rL0Y20zC+Fzt72VPzMSk2A==")
        .checksumAlgorithm(ChecksumMethod.MD5)
        .build();

    var actual = transformer.toPresignedPutObjectRequest(request);

    assertEquals("rL0Y20zC+Fzt72VPzMSk2A==", actual.contentMd5());
    assertNull(actual.headers().get("x-oss-hash-crc64ecma"));
    assertNull(actual.headers().get("x-oss-content-sha256"));
  }

  @Test
  void testToGetBucketVersioningRequest() {
    var actual = transformer.toGetBucketVersioningRequest();
    assertEquals(BUCKET, actual.bucket());
  }

  @Test
  void testToBucketVersioningConfiguration_enabled() {
    VersioningConfiguration config =
        VersioningConfiguration.newBuilder().status("Enabled").build();
    GetBucketVersioningResult result = mock(GetBucketVersioningResult.class);
    doReturn(config).when(result).versioningConfiguration();

    var actual = transformer.toBucketVersioningConfiguration(result);

    assertEquals(BucketVersioningStatus.ENABLED, actual.getStatus());
  }

  @Test
  void testToBucketVersioningConfiguration_suspended() {
    VersioningConfiguration config =
        VersioningConfiguration.newBuilder().status("Suspended").build();
    GetBucketVersioningResult result = mock(GetBucketVersioningResult.class);
    doReturn(config).when(result).versioningConfiguration();

    var actual = transformer.toBucketVersioningConfiguration(result);

    assertEquals(BucketVersioningStatus.SUSPENDED, actual.getStatus());
  }

  @Test
  void testToBucketVersioningConfiguration_nullConfiguration_mapsToUnversioned() {
    GetBucketVersioningResult result = mock(GetBucketVersioningResult.class);
    doReturn(null).when(result).versioningConfiguration();

    var actual = transformer.toBucketVersioningConfiguration(result);

    assertEquals(BucketVersioningStatus.UNVERSIONED, actual.getStatus());
  }

  @Test
  void testToBucketVersioningConfiguration_nullStatus_mapsToUnversioned() {
    VersioningConfiguration config = VersioningConfiguration.newBuilder().build();
    GetBucketVersioningResult result = mock(GetBucketVersioningResult.class);
    doReturn(config).when(result).versioningConfiguration();

    var actual = transformer.toBucketVersioningConfiguration(result);

    assertEquals(BucketVersioningStatus.UNVERSIONED, actual.getStatus());
  }

  @Test
  void testToBucketVersioningConfiguration_unknownStatus_mapsToUnversioned() {
    VersioningConfiguration config =
        VersioningConfiguration.newBuilder().status("SomethingElse").build();
    GetBucketVersioningResult result = mock(GetBucketVersioningResult.class);
    doReturn(config).when(result).versioningConfiguration();

    var actual = transformer.toBucketVersioningConfiguration(result);

    assertEquals(BucketVersioningStatus.UNVERSIONED, actual.getStatus());
  }

  @Test
  void testToBlobMetadata_populatesCrc64ChecksumFromHashCrc64ecma() {
    HeadObjectResult result = mock(HeadObjectResult.class);
    doReturn("ali-crc64-value").when(result).hashCrc64ecma();

    Checksum checksum = transformer.toBlobMetadata("k", result).getChecksum();
    assertNotNull(checksum);
    assertEquals(ChecksumMethod.CRC64, checksum.getAlgorithm());
    assertEquals("ali-crc64-value", checksum.getValue());
  }

  @Test
  void testToBlobMetadata_noHashCrc64ecmaReturnsNullChecksum() {
    HeadObjectResult result = mock(HeadObjectResult.class);
    doReturn(null).when(result).hashCrc64ecma();

    assertNull(transformer.toBlobMetadata("k", result).getChecksum());
  }

  @Test
  void testToDownloadResponse_populatesCrc64ChecksumFromHashCrc64ecma() {
    GetObjectResult result = mock(GetObjectResult.class);
    doReturn("ali-crc64-value").when(result).hashCrc64ecma();

    Checksum checksum = transformer.toDownloadResponse("k", result).getMetadata().getChecksum();
    assertNotNull(checksum);
    assertEquals(ChecksumMethod.CRC64, checksum.getAlgorithm());
    assertEquals("ali-crc64-value", checksum.getValue());
  }

  @Test
  void testToDownloadResponse_noHashCrc64ecmaReturnsNullChecksum() {
    GetObjectResult result = mock(GetObjectResult.class);
    doReturn(null).when(result).hashCrc64ecma();

    assertNull(transformer.toDownloadResponse("k", result).getMetadata().getChecksum());
  }
}
