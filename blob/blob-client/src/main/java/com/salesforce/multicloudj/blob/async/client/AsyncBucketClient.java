package com.salesforce.multicloudj.blob.async.client;

import com.salesforce.multicloudj.blob.async.driver.AsyncBlobStore;
import com.salesforce.multicloudj.blob.async.driver.AsyncBlobStoreProvider;
import com.salesforce.multicloudj.blob.driver.BlobClientBuilder;
import com.salesforce.multicloudj.blob.driver.BlobIdentifier;
import com.salesforce.multicloudj.blob.driver.BlobMetadata;
import com.salesforce.multicloudj.blob.driver.BlobSpanNames;
import com.salesforce.multicloudj.blob.driver.ByteArray;
import com.salesforce.multicloudj.blob.driver.CopyRequest;
import com.salesforce.multicloudj.blob.driver.CopyResponse;
import com.salesforce.multicloudj.blob.driver.DirectoryDownloadRequest;
import com.salesforce.multicloudj.blob.driver.DirectoryDownloadResponse;
import com.salesforce.multicloudj.blob.driver.DirectoryUploadRequest;
import com.salesforce.multicloudj.blob.driver.DirectoryUploadResponse;
import com.salesforce.multicloudj.blob.driver.DownloadRequest;
import com.salesforce.multicloudj.blob.driver.DownloadResponse;
import com.salesforce.multicloudj.blob.driver.ListBlobsBatch;
import com.salesforce.multicloudj.blob.driver.ListBlobsPageRequest;
import com.salesforce.multicloudj.blob.driver.ListBlobsPageResponse;
import com.salesforce.multicloudj.blob.driver.ListBlobsRequest;
import com.salesforce.multicloudj.blob.driver.MultipartPart;
import com.salesforce.multicloudj.blob.driver.MultipartUpload;
import com.salesforce.multicloudj.blob.driver.MultipartUploadRequest;
import com.salesforce.multicloudj.blob.driver.MultipartUploadResponse;
import com.salesforce.multicloudj.blob.driver.PresignedUrlRequest;
import com.salesforce.multicloudj.blob.driver.PresignedUrlResponse;
import com.salesforce.multicloudj.blob.driver.UploadPartResponse;
import com.salesforce.multicloudj.blob.driver.UploadRequest;
import com.salesforce.multicloudj.blob.driver.UploadResponse;
import com.salesforce.multicloudj.common.exceptions.BatchOperationException;
import com.salesforce.multicloudj.common.exceptions.ExceptionHandler;
import com.salesforce.multicloudj.common.exceptions.FailedPreconditionException;
import com.salesforce.multicloudj.common.exceptions.ResourceAlreadyExistsException;
import com.salesforce.multicloudj.common.exceptions.ResourceConflictException;
import com.salesforce.multicloudj.common.exceptions.ResourceNotFoundException;
import com.salesforce.multicloudj.common.exceptions.SubstrateSdkException;
import com.salesforce.multicloudj.common.observability.MultiCloudJLogger;
import com.salesforce.multicloudj.common.observability.OperationContext;
import com.salesforce.multicloudj.common.observability.TracingPolicy;
import com.salesforce.multicloudj.common.retries.RetryConfig;
import com.salesforce.multicloudj.sts.model.CredentialsOverrider;
import java.io.File;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URI;
import java.net.URL;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.function.Consumer;

/** Entry point for async Client code to interact with the Blob storage. */
public class AsyncBucketClient implements AutoCloseable {

  private static final String SDK_SERVICE = "blob";

  protected AsyncBlobStore blobStore;
  protected final MultiCloudJLogger multiCloudJLogger;

  protected AsyncBucketClient(AsyncBlobStore blobStore) {
    this(blobStore, null);
  }

  protected AsyncBucketClient(AsyncBlobStore blobStore, TracingPolicy tracingPolicy) {
    this.blobStore = blobStore;
    this.multiCloudJLogger =
        new MultiCloudJLogger(
            tracingPolicy, SDK_SERVICE, blobStore != null ? blobStore.getProviderId() : null);
  }

  public static Builder builder(String providerId) {
    return new Builder(providerId);
  }

  protected <T> T handleException(Throwable ex) {
    throw blobStore.mapException(unwrapCompletion(ex));
  }

  // Async drivers complete futures exceptionally with CompletionException wrapping the native
  // failure, which mapException must see to classify it.
  private static Throwable unwrapCompletion(Throwable ex) {
    Throwable failure = ex;
    while (failure instanceof CompletionException && failure.getCause() != null) {
      failure = failure.getCause();
    }
    return failure;
  }

  private <T> T handleBatchDeleteException(Throwable ex) {
    Throwable failure = unwrapCompletion(ex);
    if (failure instanceof BatchOperationException) {
      throw (BatchOperationException) failure;
    }
    throw blobStore.mapException(failure);
  }

  private <T> T handleUploadException(UploadRequest request, Throwable ex) {
    throw mapUploadException(request, unwrapCompletion(ex));
  }

  private SubstrateSdkException mapUploadException(UploadRequest request, Throwable t) {
    SubstrateSdkException mapped = blobStore.mapException(t);
    if (!request.isCreateIfAbsent()) {
      return mapped;
    }

    Throwable cause = mapped.getCause() != null ? mapped.getCause() : mapped;
    if (mapped instanceof FailedPreconditionException) {
      return new ResourceAlreadyExistsException("Blob already exists", cause);
    }
    if (mapped instanceof ResourceConflictException) {
      return new ResourceConflictException(
          "Conditional blob upload conflicted", cause, true);
    }
    return mapped;
  }

  /**
   * Uploads the Blob content to substrate-specific Blob storage Note: Specifying the contentLength
   * in the UploadRequest can dramatically improve upload efficiency because the substrate SDKs do
   * not need to buffer the contents and calculate it themselves.
   */
  public CompletableFuture<UploadResponse> upload(
      UploadRequest uploadRequest, InputStream inputStream) {
    return multiCloudJLogger.traceAsyncOperation(
        BlobSpanNames.UPLOAD,
        bucketAttrs(),
        uploadRequest.getOperationContext(),
        ctx ->
            uploadResponseWithCorrelationId(
                    blobStore.upload(withResolvedContext(uploadRequest, ctx), inputStream), ctx)
                .exceptionally(ex -> handleUploadException(uploadRequest, ex)));
  }

  /** Uploads the Blob content to substrate-specific Blob storage */
  public CompletableFuture<UploadResponse> upload(UploadRequest uploadRequest, byte[] content) {
    return multiCloudJLogger.traceAsyncOperation(
        BlobSpanNames.UPLOAD,
        bucketAttrs(),
        uploadRequest.getOperationContext(),
        ctx ->
            uploadResponseWithCorrelationId(
                    blobStore.upload(withResolvedContext(uploadRequest, ctx), content), ctx)
                .exceptionally(ex -> handleUploadException(uploadRequest, ex)));
  }

  /** Uploads the Blob content to substrate-specific Blob storage */
  public CompletableFuture<UploadResponse> upload(UploadRequest uploadRequest, File file) {
    return multiCloudJLogger.traceAsyncOperation(
        BlobSpanNames.UPLOAD,
        bucketAttrs(),
        uploadRequest.getOperationContext(),
        ctx ->
            uploadResponseWithCorrelationId(
                    blobStore.upload(withResolvedContext(uploadRequest, ctx), file), ctx)
                .exceptionally(ex -> handleUploadException(uploadRequest, ex)));
  }

  /** Uploads the Blob content to substrate-specific Blob storage */
  public CompletableFuture<UploadResponse> upload(UploadRequest uploadRequest, Path path) {
    return multiCloudJLogger.traceAsyncOperation(
        BlobSpanNames.UPLOAD,
        bucketAttrs(),
        uploadRequest.getOperationContext(),
        ctx ->
            uploadResponseWithCorrelationId(
                    blobStore.upload(withResolvedContext(uploadRequest, ctx), path), ctx)
                .exceptionally(ex -> handleUploadException(uploadRequest, ex)));
  }

  /** Downloads the Blob content from substrate-specific Blob storage */
  public CompletableFuture<DownloadResponse> download(
      DownloadRequest downloadRequest, OutputStream outputStream) {
    return multiCloudJLogger.traceAsyncOperation(
        BlobSpanNames.DOWNLOAD,
        bucketAttrs(),
        downloadRequest.getOperationContext(),
        ctx ->
            downloadResponseWithCorrelationId(
                    blobStore.download(downloadRequest, outputStream), ctx)
                .exceptionally(this::handleException));
  }

  /** Downloads the Blob content from substrate-specific Blob storage */
  public CompletableFuture<DownloadResponse> download(
      DownloadRequest downloadRequest, ByteArray byteArray) {
    return multiCloudJLogger.traceAsyncOperation(
        BlobSpanNames.DOWNLOAD,
        bucketAttrs(),
        downloadRequest.getOperationContext(),
        ctx ->
            downloadResponseWithCorrelationId(blobStore.download(downloadRequest, byteArray), ctx)
                .exceptionally(this::handleException));
  }

  /** Downloads the Blob content from substrate-specific Blob storage. */
  public CompletableFuture<DownloadResponse> download(DownloadRequest downloadRequest, File file) {
    return multiCloudJLogger.traceAsyncOperation(
        BlobSpanNames.DOWNLOAD,
        bucketAttrs(),
        downloadRequest.getOperationContext(),
        ctx ->
            downloadResponseWithCorrelationId(blobStore.download(downloadRequest, file), ctx)
                .exceptionally(this::handleException));
  }

  /** Downloads the Blob content from substrate-specific Blob storage. */
  public CompletableFuture<DownloadResponse> download(DownloadRequest downloadRequest, Path path) {
    return multiCloudJLogger.traceAsyncOperation(
        BlobSpanNames.DOWNLOAD,
        bucketAttrs(),
        downloadRequest.getOperationContext(),
        ctx ->
            downloadResponseWithCorrelationId(blobStore.download(downloadRequest, path), ctx)
                .exceptionally(this::handleException));
  }

  /** Downloads the Blob content and returns an InputStream for reading the content */
  public CompletableFuture<DownloadResponse> download(DownloadRequest downloadRequest) {
    return multiCloudJLogger.traceAsyncOperation(
        BlobSpanNames.DOWNLOAD,
        bucketAttrs(),
        downloadRequest.getOperationContext(),
        ctx ->
            downloadResponseWithCorrelationId(blobStore.download(downloadRequest), ctx)
                .exceptionally(this::handleException));
  }

  /** Deletes a single Blob from substrate-specific Blob storage */
  public CompletableFuture<Void> delete(String key, String versionId) {
    return delete(key, versionId, null);
  }

  /**
   * Deletes a single Blob from substrate-specific Blob storage.
   *
   * @param operationContext Per-call observability context carrying the correlation ID. May be
   *     null, in which case tracing is treated as disabled.
   */
  public CompletableFuture<Void> delete(
      String key, String versionId, OperationContext operationContext) {
    return multiCloudJLogger.traceAsyncOperation(
        BlobSpanNames.DELETE,
        bucketAttrs(),
        operationContext,
        ctx -> blobStore.delete(key, versionId).exceptionally(this::handleException));
  }

  /**
   * Deletes a collection of Blobs from a substrate-specific Blob storage.
   *
   * <p>Blobs that do not exist count as deleted. If some blobs cannot be deleted, the future
   * completes exceptionally with a {@link BatchOperationException} whose failed item ids are the
   * keys of those blobs; every other blob was deleted. Providers that cannot report per-object
   * results may surface a request-level error instead.
   */
  public CompletableFuture<Void> delete(Collection<BlobIdentifier> objects) {
    return delete(objects, null);
  }

  /**
   * Deletes a collection of Blobs from a substrate-specific Blob storage.
   *
   * <p>Blobs that do not exist count as deleted. If some blobs cannot be deleted, the future
   * completes exceptionally with a {@link BatchOperationException} whose failed item ids are the
   * keys of those blobs; every other blob was deleted. Providers that cannot report per-object
   * results may surface a request-level error instead.
   *
   * @param operationContext Per-call observability context carrying the correlation ID. May be
   *     null, in which case tracing is treated as disabled.
   */
  public CompletableFuture<Void> delete(
      Collection<BlobIdentifier> objects, OperationContext operationContext) {
    return multiCloudJLogger.traceAsyncOperation(
        BlobSpanNames.DELETE,
        bucketAttrs(),
        operationContext,
        ctx -> blobStore.delete(objects).exceptionally(this::handleBatchDeleteException));
  }

  /** Copies the Blob to other bucket */
  public CompletableFuture<CopyResponse> copy(CopyRequest request) {
    return multiCloudJLogger.traceAsyncOperation(
        BlobSpanNames.COPY,
        bucketAttrs(),
        request.getOperationContext(),
        ctx ->
            copyResponseWithCorrelationId(blobStore.copy(request), ctx)
                .exceptionally(this::handleException));
  }

  /** Retrieves the metadata of the Blob */
  public CompletableFuture<BlobMetadata> getMetadata(String key, String versionId) {
    return getMetadata(key, versionId, null);
  }

  /**
   * Retrieves the metadata of the Blob.
   *
   * @param operationContext Per-call observability context carrying the correlation ID. May be
   *     null, in which case tracing is treated as disabled.
   */
  public CompletableFuture<BlobMetadata> getMetadata(
      String key, String versionId, OperationContext operationContext) {
    return multiCloudJLogger.traceAsyncOperation(
        BlobSpanNames.GET_METADATA,
        bucketAttrs(),
        operationContext,
        ctx ->
            blobMetadataWithCorrelationId(blobStore.getMetadata(key, versionId), ctx)
                .exceptionally(this::handleException));
  }

  /** Retrieves the list of Blob in the bucket */
  public CompletableFuture<Void> list(ListBlobsRequest request, Consumer<ListBlobsBatch> consumer) {
    return multiCloudJLogger.traceAsyncOperation(
        BlobSpanNames.LIST,
        bucketAttrs(),
        null,
        ctx -> blobStore.list(request, consumer).exceptionally(this::handleException));
  }

  /** Retrieves a single page of blobs from the bucket with pagination support */
  public CompletableFuture<ListBlobsPageResponse> listPage(ListBlobsPageRequest request) {
    return multiCloudJLogger.traceAsyncOperation(
        BlobSpanNames.LIST_PAGE,
        bucketAttrs(),
        request.getOperationContext(),
        ctx -> blobStore.listPage(request).exceptionally(this::handleException));
  }

  /** Initiates a multipartUpload for a Blob */
  public CompletableFuture<MultipartUpload> initiateMultipartUpload(
      MultipartUploadRequest request) {
    return multiCloudJLogger.traceAsyncOperation(
        BlobSpanNames.INITIATE_MULTIPART_UPLOAD,
        bucketAttrs(),
        request.getOperationContext(),
        ctx ->
            blobStore
                .initiateMultipartUpload(withResolvedContext(request, ctx))
                .exceptionally(this::handleException));
  }

  /** Uploads a part of the multipartUpload */
  public CompletableFuture<UploadPartResponse> uploadMultipartPart(
      MultipartUpload mpu, MultipartPart mpp) {
    return uploadMultipartPart(mpu, mpp, null);
  }

  /**
   * Uploads a part of the multipartUpload.
   *
   * @param operationContext Per-call observability context carrying the correlation ID. May be
   *     null, in which case tracing is treated as disabled.
   */
  public CompletableFuture<UploadPartResponse> uploadMultipartPart(
      MultipartUpload mpu, MultipartPart mpp, OperationContext operationContext) {
    return multiCloudJLogger.traceAsyncOperation(
        BlobSpanNames.UPLOAD_MULTIPART_PART,
        bucketAttrs(),
        operationContext,
        ctx -> blobStore.uploadMultipartPart(mpu, mpp).exceptionally(this::handleException));
  }

  /** Completes a multipartUpload */
  public CompletableFuture<MultipartUploadResponse> completeMultipartUpload(
      MultipartUpload mpu, List<UploadPartResponse> parts) {
    return completeMultipartUpload(mpu, parts, null);
  }

  /**
   * Completes a multipartUpload.
   *
   * @param operationContext Per-call observability context carrying the correlation ID. May be
   *     null, in which case tracing is treated as disabled.
   */
  public CompletableFuture<MultipartUploadResponse> completeMultipartUpload(
      MultipartUpload mpu, List<UploadPartResponse> parts, OperationContext operationContext) {
    return multiCloudJLogger.traceAsyncOperation(
        BlobSpanNames.COMPLETE_MULTIPART_UPLOAD,
        bucketAttrs(),
        operationContext,
        ctx -> blobStore.completeMultipartUpload(mpu, parts).exceptionally(this::handleException));
  }

  /** Returns a list of all uploaded parts for the given MultipartUpload */
  public CompletableFuture<List<UploadPartResponse>> listMultipartUpload(MultipartUpload mpu) {
    return listMultipartUpload(mpu, null);
  }

  /**
   * Returns a list of all uploaded parts for the given MultipartUpload.
   *
   * @param operationContext Per-call observability context carrying the correlation ID. May be
   *     null, in which case tracing is treated as disabled.
   */
  public CompletableFuture<List<UploadPartResponse>> listMultipartUpload(
      MultipartUpload mpu, OperationContext operationContext) {
    return multiCloudJLogger.traceAsyncOperation(
        BlobSpanNames.LIST_MULTIPART_UPLOAD,
        bucketAttrs(),
        operationContext,
        ctx -> blobStore.listMultipartUpload(mpu).exceptionally(this::handleException));
  }

  /** Aborts a multipartUpload */
  public CompletableFuture<Void> abortMultipartUpload(MultipartUpload mpu) {
    return abortMultipartUpload(mpu, null);
  }

  /**
   * Aborts a multipartUpload.
   *
   * @param operationContext Per-call observability context carrying the correlation ID. May be
   *     null, in which case tracing is treated as disabled.
   */
  public CompletableFuture<Void> abortMultipartUpload(
      MultipartUpload mpu, OperationContext operationContext) {
    return multiCloudJLogger.traceAsyncOperation(
        BlobSpanNames.ABORT_MULTIPART_UPLOAD,
        bucketAttrs(),
        operationContext,
        ctx -> blobStore.abortMultipartUpload(mpu).exceptionally(this::handleException));
  }

  /** Returns a map of all the tags associated with the blob */
  public CompletableFuture<Map<String, String>> getTags(String key) {
    return getTags(key, null);
  }

  /**
   * Returns a map of all the tags associated with the blob.
   *
   * @param operationContext Per-call observability context carrying the correlation ID. May be
   *     null, in which case tracing is treated as disabled.
   */
  public CompletableFuture<Map<String, String>> getTags(
      String key, OperationContext operationContext) {
    return multiCloudJLogger.traceAsyncOperation(
        BlobSpanNames.GET_TAGS,
        bucketAttrs(),
        operationContext,
        ctx -> blobStore.getTags(key).exceptionally(this::handleException));
  }

  /**
   * Sets tags on a blob.
   *
   * <p>{@code expiration-days} is a reserved tag key. Setting it with a positive integer
   * value marks the object as eligible for lifecycle-based expiration, where the value is
   * the number of days from the object's original creation time after which it should expire. The
   * SDK only classifies the object; the actual deletion is performed by a bucket lifecycle
   * rule that must be configured separately.
   *
   * <p>Replacing the reserved tag updates the expiration marker. Omitting it or setting a
   * non-positive or non-numeric value removes the expiration classification. An underlying
   * expiration marker may be postponed to a far-future timestamp when it cannot be removed.
   * Other bucket lifecycle rules remain applicable. Updating the marker may rewrite the object,
   * creating a new version with a new creation time and requiring permission to replace it.
   * A rewrite removes its source version after completion. If source cleanup fails, the operation
   * reports the failure even though the replacement may already exist. The expiration anchor
   * remains the original creation time across such replacements.
   *
   * <p>Rewriting object data may incur operation, data retrieval, and early-deletion charges,
   * including charges for minimum storage duration. The new creation time also restarts lifecycle
   * conditions based on object age, such as storage class transitions or deletion.
   */
  public CompletableFuture<Void> setTags(String key, Map<String, String> tags) {
    return multiCloudJLogger.traceAsyncOperation(
        BlobSpanNames.SET_TAGS,
        bucketAttrs(),
        null,
        ctx -> blobStore.setTags(key, tags).exceptionally(this::handleException));
  }

  /**
   * Removes all tags from a blob. Succeeds if the blob has no tags.
   *
   * <p>Removing the reserved {@code expiration-days} tag removes its expiration classification.
   * An underlying expiration marker may be postponed to a far-future timestamp when it cannot be
   * removed. Other bucket lifecycle rules remain applicable.
   *
   * <p>Re-enabling expiration afterward may require rewriting data. Such replacement may incur
   * operation, data retrieval, and early-deletion charges and restart lifecycle conditions based
   * on object age; see {@link #setTags(String, Map)}.
   *
   * @param key Name of the blob whose tags are to be removed
   * @return A future that completes when the tags have been removed
   * @throws ResourceNotFoundException through exceptional completion of the returned future if the
   *     blob does not exist
   */
  public CompletableFuture<Void> deleteTags(String key) {
    return multiCloudJLogger.traceAsyncOperation(
        BlobSpanNames.DELETE_TAGS,
        bucketAttrs(),
        null,
        ctx -> blobStore.deleteTags(key).exceptionally(this::handleException));
  }

  /**
   * Generates a presigned URL for uploading/downloading blobs
   *
   * <p>Only the URL is returned. If the request sets tags, a content type, or a checksum, the
   * uploader may need to send headers that were signed into the URL; use {@link
   * #presign(PresignedUrlRequest)} to obtain them.
   */
  public CompletableFuture<URL> generatePresignedUrl(PresignedUrlRequest request) {
    return multiCloudJLogger.traceAsyncOperation(
        BlobSpanNames.GENERATE_PRESIGNED_URL,
        bucketAttrs(),
        request.getOperationContext(),
        ctx -> blobStore.generatePresignedUrl(request).exceptionally(this::handleException));
  }

  /** Generates a presigned URL with full response including signed headers and expiration. */
  public CompletableFuture<PresignedUrlResponse> presign(PresignedUrlRequest request) {
    return multiCloudJLogger.traceAsyncOperation(
        BlobSpanNames.GENERATE_PRESIGNED_URL,
        bucketAttrs(),
        request.getOperationContext(),
        ctx -> blobStore.presign(request).exceptionally(this::handleException));
  }

  /** Determines if an object exists for a given key/versionId */
  public CompletableFuture<Boolean> doesObjectExist(String key, String versionId) {
    return multiCloudJLogger.traceAsyncOperation(
        BlobSpanNames.DOES_OBJECT_EXIST,
        bucketAttrs(),
        null,
        ctx -> blobStore.doesObjectExist(key, versionId).exceptionally(this::handleException));
  }

  /** Determines if the bucket exists */
  public CompletableFuture<Boolean> doesBucketExist() {
    return multiCloudJLogger.traceAsyncOperation(
        BlobSpanNames.DOES_BUCKET_EXIST,
        bucketAttrs(),
        null,
        ctx -> blobStore.doesBucketExist().exceptionally(this::handleException));
  }

  /** Uploads the directory content to substrate-specific Blob storage */
  public CompletableFuture<DirectoryUploadResponse> uploadDirectory(
      DirectoryUploadRequest directoryUploadRequest) {
    return multiCloudJLogger.traceAsyncOperation(
        BlobSpanNames.UPLOAD_DIRECTORY,
        bucketAttrs(),
        null,
        ctx ->
            blobStore
                .uploadDirectory(directoryUploadRequest)
                .exceptionally(this::handleException));
  }

  /** Downloads the directory content from substrate-specific Blob storage. */
  public CompletableFuture<DirectoryDownloadResponse> downloadDirectory(
      DirectoryDownloadRequest directoryDownloadRequest) {
    return multiCloudJLogger.traceAsyncOperation(
        BlobSpanNames.DOWNLOAD_DIRECTORY,
        bucketAttrs(),
        null,
        ctx ->
            blobStore
                .downloadDirectory(directoryDownloadRequest)
                .exceptionally(this::handleException));
  }

  /**
   * Deletes all blobs in the bucket which have keys that start with the given prefix.
   *
   * <p>If some blobs cannot be deleted, the future completes exceptionally with a {@link
   * BatchOperationException} whose failed item ids are the keys of those blobs; every other
   * matching blob was deleted. Providers that cannot report per-object results may surface a
   * request-level error instead.
   */
  public CompletableFuture<Void> deleteDirectory(String prefix) {
    return multiCloudJLogger.traceAsyncOperation(
        BlobSpanNames.DELETE_DIRECTORY,
        bucketAttrs(),
        null,
        ctx ->
            blobStore.deleteDirectory(prefix).exceptionally(this::handleBatchDeleteException));
  }

  /** Closes the underlying async blob store and releases any resources. */
  @Override
  public void close() throws Exception {
    if (blobStore != null) {
      blobStore.close();
    }
  }

  // ---- helpers ------------------------------------------------------------

  private Map<String, String> bucketAttrs() {
    String b = blobStore.getBucket();
    return b != null ? Map.of("bucket", b) : null;
  }

  private static CompletableFuture<UploadResponse> uploadResponseWithCorrelationId(
      CompletableFuture<UploadResponse> future, OperationContext ctx) {
    if (future == null) {
      return CompletableFuture.completedFuture(null);
    }
    return future.thenApply(r -> withCorrelationId(r, ctx));
  }

  private static CompletableFuture<DownloadResponse> downloadResponseWithCorrelationId(
      CompletableFuture<DownloadResponse> future, OperationContext ctx) {
    if (future == null) {
      return CompletableFuture.completedFuture(null);
    }
    return future.thenApply(r -> withCorrelationId(r, ctx));
  }

  private static CompletableFuture<BlobMetadata> blobMetadataWithCorrelationId(
      CompletableFuture<BlobMetadata> future, OperationContext ctx) {
    if (future == null) {
      return CompletableFuture.completedFuture(null);
    }
    return future.thenApply(m -> withCorrelationId(m, ctx));
  }

  private static CompletableFuture<CopyResponse> copyResponseWithCorrelationId(
      CompletableFuture<CopyResponse> future, OperationContext ctx) {
    if (future == null) {
      return CompletableFuture.completedFuture(null);
    }
    return future.thenApply(r -> withCorrelationId(r, ctx));
  }

  private static UploadResponse withCorrelationId(UploadResponse r, OperationContext ctx) {
    if (r == null) {
      return null;
    }
    return r.toBuilder().correlationId(ctx.getCorrelationId()).build();
  }

  private static DownloadResponse withCorrelationId(DownloadResponse r, OperationContext ctx) {
    if (r == null) {
      return null;
    }
    // The nested BlobMetadata rebuild is intentional — do not "simplify" it out. A plain
    // toBuilder().correlationId(...).build() would shallow-copy the driver's original BlobMetadata,
    // leaving its correlationId unstamped and defeating the purpose of this rebuild.
    return r.toBuilder()
        .metadata(withCorrelationId(r.getMetadata(), ctx))
        .correlationId(ctx.getCorrelationId())
        .build();
  }

  private static BlobMetadata withCorrelationId(BlobMetadata m, OperationContext ctx) {
    if (m == null) {
      return null;
    }
    return m.toBuilder().correlationId(ctx.getCorrelationId()).build();
  }

  private static CopyResponse withCorrelationId(CopyResponse r, OperationContext ctx) {
    if (r == null) {
      return null;
    }
    return r.toBuilder().correlationId(ctx.getCorrelationId()).build();
  }

  /**
   * See {@link com.salesforce.multicloudj.blob.client.BucketClient#withResolvedContext}.
   */
  static UploadRequest withResolvedContext(UploadRequest req, OperationContext ctx) {
    if (ctx == req.getOperationContext()) {
      return req;
    }
    return req.toBuilder().withOperationContext(ctx).build();
  }

  /**
   * See {@link com.salesforce.multicloudj.blob.client.BucketClient#withResolvedContext(
   * MultipartUploadRequest, OperationContext)}.
   */
  static MultipartUploadRequest withResolvedContext(
      MultipartUploadRequest req, OperationContext ctx) {
    if (ctx == req.getOperationContext()) {
      return req;
    }
    return req.toBuilder().withOperationContext(ctx).build();
  }

  public static class Builder extends BlobClientBuilder<AsyncBucketClient, AsyncBlobStore> {

    public Builder(String providerId) {
      super(ProviderSupplier.findAsyncBuilder(providerId));
    }

    public Builder(AsyncBlobStoreProvider.Builder storeBuilder) {
      super(storeBuilder);
    }

    @Override
    public Builder withProperties(Properties properties) {
      super.withProperties(properties);
      return this;
    }

    @Override
    public Builder withCredentialsOverrider(CredentialsOverrider credentialsOverrider) {
      super.withCredentialsOverrider(credentialsOverrider);
      return this;
    }

    @Override
    public Builder withEndpoint(URI endpoint) {
      super.withEndpoint(endpoint);
      return this;
    }

    @Override
    public Builder withProxyEndpoint(URI proxyEndpoint) {
      super.withProxyEndpoint(proxyEndpoint);
      return this;
    }

    @Override
    public Builder withRegion(String region) {
      super.withRegion(region);
      return this;
    }

    @Override
    public Builder withBucket(String bucket) {
      super.withBucket(bucket);
      return this;
    }

    @Override
    public Builder withMaxConnections(Integer maxConnections) {
      super.withMaxConnections(maxConnections);
      return this;
    }

    @Override
    public Builder withSocketTimeout(Duration socketTimeout) {
      super.withSocketTimeout(socketTimeout);
      return this;
    }

    @Override
    public Builder withConnectionAcquisitionTimeout(Duration timeout) {
      super.withConnectionAcquisitionTimeout(timeout);
      return this;
    }

    @Override
    public Builder withIdleConnectionTimeout(Duration idleConnectionTimeout) {
      super.withIdleConnectionTimeout(idleConnectionTimeout);
      return this;
    }

    @Override
    public Builder withExecutorService(ExecutorService executorService) {
      super.withExecutorService(executorService);
      return this;
    }

    @Override
    public Builder withThresholdBytes(Long thresholdBytes) {
      super.withThresholdBytes(thresholdBytes);
      return this;
    }

    @Override
    public Builder withPartBufferSize(Long partBufferSize) {
      super.withPartBufferSize(partBufferSize);
      return this;
    }

    /**
     * Method to enable/disable parallel uploads. Enabling this may incur additional
     * per-part request charges depending on the provider.
     *
     * @param parallelUploadsEnabled Whether to enable parallel uploads
     * @return An instance of self
     */
    @Override
    public Builder withParallelUploadsEnabled(Boolean parallelUploadsEnabled) {
      super.withParallelUploadsEnabled(parallelUploadsEnabled);
      return this;
    }

    @Override
    public Builder withParallelDownloadsEnabled(Boolean parallelDownloadsEnabled) {
      super.withParallelDownloadsEnabled(parallelDownloadsEnabled);
      return this;
    }

    @Override
    public Builder withTargetThroughputInGbps(Double targetThroughputInGbps) {
      super.withTargetThroughputInGbps(targetThroughputInGbps);
      return this;
    }

    @Override
    public Builder withMaxNativeMemoryLimitInBytes(Long maxNativeMemoryLimitInBytes) {
      super.withMaxNativeMemoryLimitInBytes(maxNativeMemoryLimitInBytes);
      return this;
    }

    @Override
    public Builder withRetryConfig(RetryConfig retryConfig) {
      super.withRetryConfig(retryConfig);
      return this;
    }

    @Override
    public Builder withUseSystemPropertyProxyValues(Boolean useSystemPropertyProxyValues) {
      super.withUseSystemPropertyProxyValues(useSystemPropertyProxyValues);
      return this;
    }

    @Override
    public Builder withUseEnvironmentVariableProxyValues(
        Boolean useEnvironmentVariableProxyValues) {
      super.withUseEnvironmentVariableProxyValues(useEnvironmentVariableProxyValues);
      return this;
    }

    /**
     * Method to supply the per-client tracing policy. Default is {@link TracingPolicy#DISABLED}.
     */
    @Override
    public Builder withTracingPolicy(TracingPolicy tracingPolicy) {
      super.withTracingPolicy(tracingPolicy);
      return this;
    }

    /**
     * Method to request gRPC transport for the storage client. Providers whose underlying SDK
     * supports gRPC will use it instead of the default HTTP/JSON transport; providers without gRPC
     * support ignore this setting.
     */
    @Override
    public Builder withGrpcEnabled(Boolean grpcEnabled) {
      super.withGrpcEnabled(grpcEnabled);
      return this;
    }

    /** Method to request that small uploads be sent in a single request. */
    @Override
    public Builder withSingleRequestUploadEnabled(Boolean singleRequestUploadEnabled) {
      super.withSingleRequestUploadEnabled(singleRequestUploadEnabled);
      return this;
    }

    public Builder withUseTransferListener(Boolean useTransferListener) {
      ((AsyncBlobStoreProvider.Builder) storeBuilder).withUseTransferListener(useTransferListener);
      return this;
    }

    /** {@inheritDoc} */
    @Override
    public AsyncBucketClient build() {
      return new AsyncBucketClient(storeBuilder.build(), storeBuilder.getTracingPolicy());
    }
  }
}
