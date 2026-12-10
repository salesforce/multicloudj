package com.salesforce.multicloudj.blob.gcp;

import com.google.api.client.http.HttpResponseException;
import com.google.api.client.http.apache.v2.ApacheHttpTransport;
import com.google.api.gax.paging.Page;
import com.google.api.gax.rpc.ApiException;
import com.google.api.gax.rpc.StatusCode;
import com.google.auth.Credentials;
import com.google.auto.service.AutoService;
import com.google.cloud.BatchResult;
import com.google.cloud.ReadChannel;
import com.google.cloud.http.HttpTransportOptions;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.BlobInfo.Retention;
import com.google.cloud.storage.Bucket;
import com.google.cloud.storage.GrpcStorageOptions;
import com.google.cloud.storage.HttpMethod;
import com.google.cloud.storage.HttpStorageOptions;
import com.google.cloud.storage.MultipartUploadClient;
import com.google.cloud.storage.MultipartUploadSettings;
import com.google.cloud.storage.ParallelCompositeUploadBlobWriteSessionConfig.PartNamingStrategy;
import com.google.cloud.storage.RequestBody;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageBatch;
import com.google.cloud.storage.StorageException;
import com.google.cloud.storage.StorageOptions;
import com.google.cloud.storage.multipartupload.model.AbortMultipartUploadRequest;
import com.google.cloud.storage.multipartupload.model.CompleteMultipartUploadRequest;
import com.google.cloud.storage.multipartupload.model.CompleteMultipartUploadResponse;
import com.google.cloud.storage.multipartupload.model.CompletedMultipartUpload;
import com.google.cloud.storage.multipartupload.model.CompletedPart;
import com.google.cloud.storage.multipartupload.model.CreateMultipartUploadRequest;
import com.google.cloud.storage.multipartupload.model.CreateMultipartUploadResponse;
import com.google.cloud.storage.multipartupload.model.ListPartsRequest;
import com.google.cloud.storage.multipartupload.model.ListPartsResponse;
import com.google.cloud.storage.multipartupload.model.ObjectLockMode;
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
import com.google.common.collect.Iterators;
import com.google.common.io.ByteStreams;
import com.salesforce.multicloudj.blob.driver.AbstractBlobStore;
import com.salesforce.multicloudj.blob.driver.BlobIdentifier;
import com.salesforce.multicloudj.blob.driver.BlobMetadata;
import com.salesforce.multicloudj.blob.driver.BlobStoreBuilder;
import com.salesforce.multicloudj.blob.driver.BucketVersioningConfiguration;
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
import com.salesforce.multicloudj.blob.driver.ObjectRetentionRules;
import com.salesforce.multicloudj.blob.driver.PresignedOperation;
import com.salesforce.multicloudj.blob.driver.PresignedUrlRequest;
import com.salesforce.multicloudj.blob.driver.PresignedUrlResponse;
import com.salesforce.multicloudj.blob.driver.RetentionMode;
import com.salesforce.multicloudj.blob.driver.UploadRequest;
import com.salesforce.multicloudj.blob.driver.UploadResponse;
import com.salesforce.multicloudj.common.exceptions.ArchiveInfo;
import com.salesforce.multicloudj.common.exceptions.BatchOperationException;
import com.salesforce.multicloudj.common.exceptions.ExceptionHandler;
import com.salesforce.multicloudj.common.exceptions.FailedPreconditionException;
import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.exceptions.ItemFailure;
import com.salesforce.multicloudj.common.exceptions.ResourceNotFoundException;
import com.salesforce.multicloudj.common.exceptions.SubstrateSdkException;
import com.salesforce.multicloudj.common.exceptions.UnSupportedOperationException;
import com.salesforce.multicloudj.common.exceptions.UnknownException;
import com.salesforce.multicloudj.common.gcp.CommonErrorCodeMapping;
import com.salesforce.multicloudj.common.gcp.GcpConstants;
import com.salesforce.multicloudj.common.gcp.GcpCredentialsProvider;
import com.salesforce.multicloudj.common.gcp.GcpRequestMetricsHttpTransport;
import com.salesforce.multicloudj.common.gcp.GcpRetryClassifier;
import com.salesforce.multicloudj.common.observability.ClientMetrics;
import com.salesforce.multicloudj.common.provider.Provider;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.SequenceInputStream;
import java.lang.reflect.Method;
import java.net.URI;
import java.net.URL;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import lombok.Getter;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.http.HttpHost;
import org.apache.http.HttpRequestInterceptor;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.client.protocol.HttpClientContext;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClientBuilder;

/** GCP implementation of BlobStore */
@AutoService(AbstractBlobStore.class)
public class GcpBlobStore extends AbstractBlobStore {

  /** Uploads up to this size use a single multipart request instead of a resumable session. */
  static final int SINGLE_REQUEST_UPLOAD_MAX_BYTES = 8 * 1024 * 1024;

  private static final String OBJECT_KEY_DIRECTORY_PREFIX_REGEX = "^.*/";

  private final Storage storage;
  private final Storage httpStorage;
  private final MultipartUploadClient multipartUploadClient;
  private final TransferManager transferManager;
  private final CloseableHttpClient ownedHttpClient;
  private final GcpTransformer transformer;
  private final boolean singleRequestUploadEnabled;
  private final GcpAccessTokenSigner accessTokenSigner = new GcpAccessTokenSigner();
  private static final String TAG_PREFIX = "gcp-tag-";
  private static final OffsetDateTime DISABLED_EXPIRATION =
      OffsetDateTime.parse("2100-01-01T00:00:00Z");
  private static final String RESPONSE_CONTENT_DISPOSITION = "response-content-disposition";

  public GcpBlobStore() {
    this(new Builder(), null, null, null);
  }

  public GcpBlobStore(
      Builder builder,
      Storage storage,
      MultipartUploadClient mpuClient,
      TransferManager transferManager) {
    this(builder, storage, storage, mpuClient, transferManager);
  }

  /**
   * @param storage the main storage client (HTTP/JSON or gRPC depending on the transport opt-in)
   * @param httpStorage an HTTP/JSON storage client backing operations the gRPC transport does not
   *     implement (signed URLs and batch/collection delete). When the gRPC transport is not
   *     selected this is the same instance as {@code storage}.
   */
  public GcpBlobStore(
      Builder builder,
      Storage storage,
      Storage httpStorage,
      MultipartUploadClient mpuClient,
      TransferManager transferManager) {
    super(builder);
    this.storage = storage;
    this.httpStorage = httpStorage;
    this.multipartUploadClient = mpuClient;
    this.transferManager = transferManager;
    this.transformer = builder.transformerSupplier.get(bucket);
    this.singleRequestUploadEnabled = Boolean.TRUE.equals(builder.getSingleRequestUploadEnabled());
    this.ownedHttpClient = builder.ownedHttpClient;
    builder.ownedHttpClient = null;
  }

  @Override
  public Provider.Builder builder() {
    return new Builder();
  }

  private void rejectUnsupportedChecksum(ChecksumMethod algorithm) {
    // GCS validates CRC32C and MD5 as caller-supplied object checksums, but not SHA256 or CRC64.
    // A null algorithm means "use the substrate default" (CRC32C) and is allowed.
    if (algorithm != null
        && algorithm != ChecksumMethod.CRC32C
        && algorithm != ChecksumMethod.MD5) {
      throw new UnsupportedOperationException(
          algorithm + " checksum is not supported by GCP Cloud Storage. Use CRC32C or MD5.");
    }
  }

  /** When opted in, small uploads without a caller checksum skip the resumable session. */
  private boolean canUploadInSingleRequest(UploadRequest uploadRequest) {
    // storage.create recomputes MD5/CRC32C itself, so a caller-supplied checksum needs createFrom.
    return singleRequestUploadEnabled && StringUtils.isEmpty(uploadRequest.getChecksumValue());
  }

  /** The client retries this request on transient errors only when createIfAbsent is set. */
  private UploadResponse uploadInSingleRequest(UploadRequest uploadRequest, byte[] content) {
    Blob blob =
        storage.create(
            transformer.toBlobInfo(uploadRequest),
            content,
            transformer.getBlobTargetOptions(uploadRequest));
    return transformer.toUploadResponse(blob);
  }

  @Override
  protected UploadResponse doUpload(UploadRequest uploadRequest, InputStream inputStream) {
    rejectUnsupportedChecksum(uploadRequest.getChecksumAlgorithm());
    try {
      long declared = uploadRequest.getContentLength();
      if (canUploadInSingleRequest(uploadRequest)
          && declared > 0
          && declared <= SINGLE_REQUEST_UPLOAD_MAX_BYTES) {
        // One byte past the declared length detects a stream longer than declared.
        byte[] head = inputStream.readNBytes((int) declared + 1);
        if (head.length <= declared) {
          return uploadInSingleRequest(uploadRequest, head);
        }
        inputStream = new SequenceInputStream(new ByteArrayInputStream(head), inputStream);
      }
      // createFrom returns the committed Blob with server-populated generation, crc32c, and etag
      // already set, so the response can be built directly from it without a follow-up get().
      Blob blob =
          storage.createFrom(
              transformer.toBlobInfo(uploadRequest),
              inputStream,
              transformer.getBlobWriteOptions(uploadRequest));
      return transformer.toUploadResponse(blob);
    } catch (IOException e) {
      throw new SubstrateSdkException("Request failed while uploading from input stream", e);
    }
  }

  @Override
  protected UploadResponse doUpload(UploadRequest uploadRequest, byte[] content) {
    rejectUnsupportedChecksum(uploadRequest.getChecksumAlgorithm());
    if (canUploadInSingleRequest(uploadRequest)
        && content.length <= SINGLE_REQUEST_UPLOAD_MAX_BYTES) {
      return uploadInSingleRequest(uploadRequest, content);
    }
    try {
      Blob blob =
          storage.createFrom(
              transformer.toBlobInfo(uploadRequest),
              new ByteArrayInputStream(content),
              transformer.getBlobWriteOptions(uploadRequest));
      return transformer.toUploadResponse(blob);
    } catch (IOException e) {
      throw new SubstrateSdkException("Request failed while uploading from byte array", e);
    }
  }

  @Override
  protected UploadResponse doUpload(UploadRequest uploadRequest, File file) {
    rejectUnsupportedChecksum(uploadRequest.getChecksumAlgorithm());
    return doUpload(uploadRequest, file.toPath());
  }

  @Override
  protected UploadResponse doUpload(UploadRequest uploadRequest, Path path) {
    rejectUnsupportedChecksum(uploadRequest.getChecksumAlgorithm());
    try {
      Blob blob =
          storage.createFrom(
              transformer.toBlobInfo(uploadRequest),
              path,
              transformer.getBlobWriteOptions(uploadRequest));
      return transformer.toUploadResponse(blob);
    } catch (IOException e) {
      throw new SubstrateSdkException("Request failed while uploading from path", e);
    }
  }

  @Override
  protected DownloadResponse doDownload(
      DownloadRequest downloadRequest, OutputStream outputStream) {
    BlobId blobId = transformer.toBlobId(downloadRequest);
    Blob blob = getRequiredBlobForDownload(downloadRequest, blobId);
    // Parallel download uses Transfer Manager / file paths only; OutputStream downloads always use
    // ReadChannel streaming (parallelDownload is ignored for this overload).
    try (ReadChannel reader = storage.reader(blobId);
        var channel = Channels.newInputStream(reader)) {
      applyRange(reader, downloadRequest, blob);
      ByteStreams.copy(channel, outputStream);
      return transformer.toDownloadResponse(blob);
    } catch (IOException e) {
      throw new SubstrateSdkException("Request failed during download", e);
    }
  }

  @Override
  protected DownloadResponse doDownload(DownloadRequest downloadRequest, ByteArray byteArray) {
    ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
    DownloadResponse downloadResponse = doDownload(downloadRequest, outputStream);
    byteArray.setBytes(outputStream.toByteArray());
    return downloadResponse;
  }

  @Override
  protected DownloadResponse doDownload(DownloadRequest downloadRequest, File file) {
    return doDownload(downloadRequest, file.toPath());
  }

  // parallelDownload not supported: TransferManager writes to disk,
  // cannot produce an InputStream directly.
  @Override
  protected DownloadResponse doDownload(DownloadRequest downloadRequest) {
    BlobId blobId = transformer.toBlobId(downloadRequest);
    Blob blob = getRequiredBlobForDownload(downloadRequest, blobId);
    try {
      ReadChannel reader = blob.reader();
      applyRange(reader, downloadRequest, blob);
      InputStream inputStream = Channels.newInputStream(reader);
      return transformer.toDownloadResponse(blob, inputStream);
    } catch (IOException e) {
      throw new SubstrateSdkException("Failed to create input stream for download", e);
    }
  }

  /**
   * Applies the requested byte range to a {@link ReadChannel} before streaming.
   *
   * <p>Full-object downloads skip range setup entirely: with no start or end, {@code computeRange}
   * would return {@code (null, null)} and neither {@code seek} nor {@code limit} would be applied,
   * so the emitted GCS GET is identical either way. Short-circuiting here avoids a needless
   * transformer call and keeps the request byte-for-byte the same as a plain full-object read.
   *
   * @param reader the channel to position/limit
   * @param downloadRequest the request carrying the optional start/end offsets
   * @param blob the resolved blob, used for its size when resolving a suffix range
   * @throws IOException if positioning the channel fails
   */
  private void applyRange(ReadChannel reader, DownloadRequest downloadRequest, Blob blob)
      throws IOException {
    boolean hasRange = downloadRequest.getStart() != null || downloadRequest.getEnd() != null;
    if (!hasRange) {
      return;
    }
    var range =
        transformer.computeRange(
            downloadRequest.getStart(), downloadRequest.getEnd(), blob.getSize());
    if (range.getLeft() != null) {
      reader.seek(range.getLeft());
    }
    if (range.getRight() != null) {
      reader.limit(range.getRight());
    }
  }

  /**
   * Performs Blob download
   *
   * @param downloadRequest Wrapper object containing download data
   * @param path The Path that blob content will be written to
   * @return Returns a DownloadResponse object that contains metadata about the blob
   */
  @Override
  protected DownloadResponse doDownload(DownloadRequest downloadRequest, Path path) {
    Path destinationPath = createDownloadDestinationPath(downloadRequest, path);
    // GCP TransferManager only supports full-file downloads;
    // fall back to ReadChannel for range requests.
    if (downloadRequest.isParallelDownload()
        && downloadRequest.getStart() == null
        && downloadRequest.getEnd() == null) {
      return doParallelDownload(downloadRequest, destinationPath);
    }
    try (OutputStream outputStream = Files.newOutputStream(destinationPath)) {
      return doDownload(downloadRequest, outputStream);
    } catch (IOException e) {
      throw new SubstrateSdkException("Request failed while saving content to path", e);
    }
  }

  /**
   * Parallel download using the GCS transfer manager when available (divide-and-conquer / sliced
   * Range GETs for large objects); otherwise {@link Blob#downloadTo(Path)}. Matches the shape of
   * {@code AwsBlobStore#doParallelDownload(GetObjectRequest, Path)}: request + resolved file path
   * only.
   */
  private DownloadResponse doParallelDownload(DownloadRequest downloadRequest, Path destination) {
    BlobId blobId = transformer.toBlobId(downloadRequest);
    Blob blob = getRequiredBlobForDownload(downloadRequest, blobId);
    ParallelTmPaths tmPaths = computeParallelTmPaths(downloadRequest, destination);
    if (transferManager == null || tmPaths == null) {
      return downloadBlobToPath(blob, destination);
    }
    executeTransferManagerDownload(blobId, downloadRequest.getKey(), tmPaths);
    return transformer.toDownloadResponse(blob);
  }

  private void executeTransferManagerDownload(
      BlobId blobId, String objectKey, ParallelTmPaths tmPaths) {
    BlobInfo blobInfo = BlobInfo.newBuilder(blobId).build();
    ParallelDownloadConfig parallelDownloadConfig =
        ParallelDownloadConfig.newBuilder()
            .setBucketName(getBucket())
            .setDownloadDirectory(tmPaths.downloadDirectory)
            .setStripPrefix(tmPaths.stripPrefix)
            .build();
    DownloadJob job =
        transferManager.downloadBlobs(
            Collections.singletonList(blobInfo), parallelDownloadConfig);
    DownloadResult result = job.getDownloadResults().get(0);
    if (result.getStatus() != TransferStatus.SUCCESS) {
      Exception failure = result.getException();
      throw new SubstrateSdkException(
          "Parallel download failed",
          failure != null ? failure : new IllegalStateException(result.getStatus().name()));
    }
    Path expected = tmPaths.expectedOutputPath(objectKey);
    Path actual = result.getOutputDestination().normalize();
    if (!actual.equals(expected.normalize())) {
      throw new SubstrateSdkException(
          "Parallel download wrote unexpected path (expected "
              + expected
              + ", got "
              + actual
              + ")");
    }
  }

  private DownloadResponse downloadBlobToPath(Blob blob, Path destinationPath) {
    blob.downloadTo(destinationPath);
    return transformer.toDownloadResponse(blob);
  }

  /** Derives the download directory and strip-prefix so the resolved destination is honored. */
  private static ParallelTmPaths computeParallelTmPaths(
      DownloadRequest request, Path destinationPath) {
    String key = request.getKey();
    Path normalizedDest = destinationPath.normalize();
    ParallelTmPaths paths;
    if (request.isCreateParentPath()) {
      Path downloadRoot = inferDownloadRootFromResolvedKeyPath(destinationPath, key);
      if (downloadRoot == null) {
        return null;
      }
      paths = new ParallelTmPaths(downloadRoot, "");
    } else {
      Path parent = destinationPath.getParent();
      Path downloadDir = parent != null ? parent.normalize() : Paths.get(".");
      Path name = destinationPath.getFileName();
      if (name == null) {
        return null;
      }
      String destFileName = name.toString();
      if (key.indexOf('/') < 0) {
        if (!key.equals(destFileName)) {
          return null;
        }
        paths = new ParallelTmPaths(downloadDir, "");
      } else {
        String suffix = key.replaceFirst(OBJECT_KEY_DIRECTORY_PREFIX_REGEX, "");
        if (!suffix.equals(destFileName)) {
          return null;
        }
        paths = new ParallelTmPaths(downloadDir, OBJECT_KEY_DIRECTORY_PREFIX_REGEX);
      }
    }
    if (!paths.expectedOutputPath(key).equals(normalizedDest)) {
      return null;
    }
    return paths;
  }

  /**
   * For {@code createParentPath}, {@code destinationPath} is {@code root.resolve(key)}; recover
   * {@code root} by walking parents and matching object key segments (same layout as {@link
   * #createDownloadDestinationPath}).
   */
  private static Path inferDownloadRootFromResolvedKeyPath(
      Path destinationPath, String objectKey) {
    List<String> segments =
        Arrays.stream(objectKey.split("/"))
            .filter(s -> !s.isEmpty())
            .collect(Collectors.toList());
    if (segments.isEmpty()) {
      return null;
    }
    Path current = destinationPath.normalize();
    for (int i = segments.size() - 1; i >= 0; i--) {
      Path fileName = current.getFileName();
      if (fileName == null || !fileName.toString().equals(segments.get(i))) {
        return null;
      }
      current = current.getParent();
      if (current == null && i > 0) {
        return null;
      }
    }
    return current;
  }

  private static final class ParallelTmPaths {
    private final Path downloadDirectory;
    private final String stripPrefix;

    private ParallelTmPaths(Path downloadDirectory, String stripPrefix) {
      this.downloadDirectory = downloadDirectory;
      this.stripPrefix = stripPrefix;
    }

    private Path expectedOutputPath(String objectKey) {
      String relative =
          stripPrefix.isEmpty()
              ? objectKey
              : objectKey.replaceFirst(stripPrefix, "");
      return downloadDirectory.resolve(relative).normalize();
    }
  }

  @Override
  protected void doDelete(String key, String versionId) {
    // GCS returns false for both a missing object and a missing bucket, so the bucket is probed
    // only on that path to keep the common case to a single request.
    if (!storage.delete(transformer.toBlobId(bucket, key, versionId))) {
      validateBucketExists(key);
    }
  }

  @Override
  protected void doDelete(Collection<BlobIdentifier> objects) {
    if (objects.isEmpty()) {
      return;
    }
    List<BlobId> blobIds =
        objects.stream()
            .map(obj -> transformer.toBlobId(bucket, obj.getKey(), obj.getVersionId()))
            .collect(Collectors.toList());
    AtomicBoolean anyAbsent = new AtomicBoolean();
    List<ItemFailure> failures = deleteBatch(blobIds, anyAbsent);
    // A missing bucket makes every item report false, so probe only when something was absent.
    // The probe uses a key from the batch, not the bucket root: prefix-scoped credentials can
    // list only under their allowed prefix, and every key the caller deletes is inside that scope.
    if (anyAbsent.get()) {
      validateBucketExists(objects.iterator().next().getKey());
    }
    if (!failures.isEmpty()) {
      throw new BatchOperationException(failures);
    }
  }

  /**
   * Deletes the given blobs with batch requests and returns the per-object failures. A blob that
   * does not exist is reported by the batch result as {@code false} and counts as deleted.
   *
   * <p>Batch delete is a JSON-API feature with no gRPC equivalent, so it runs on the HTTP client.
   * The client splits the batch into multiple HTTP requests when it exceeds the per-request call
   * limit.
   *
   * @param anyAbsent if non-null, set when the batch reports any blob as not existing
   */
  private List<ItemFailure> deleteBatch(List<BlobId> blobIds, AtomicBoolean anyAbsent) {
    List<ItemFailure> failures = new ArrayList<>();
    if (blobIds.isEmpty()) {
      return failures;
    }
    StorageBatch batch = httpStorage.batch();
    for (BlobId blobId : blobIds) {
      batch
          .delete(blobId)
          .notify(
              new BatchResult.Callback<Boolean, StorageException>() {
                @Override
                public void success(Boolean deleted) {
                  if (anyAbsent != null && !Boolean.TRUE.equals(deleted)) {
                    anyAbsent.set(true);
                  }
                }

                @Override
                public void error(StorageException e) {
                  failures.add(
                      new ItemFailure(
                          blobId.getName(),
                          mapException(e),
                          blobId.getGeneration() == null
                              ? null
                              : Map.of(
                                  BlobIdentifier.VERSION_ID_ATTRIBUTE,
                                  String.valueOf(blobId.getGeneration()))));
                }
              });
    }
    batch.submit();
    return failures;
  }

  @Override
  protected CopyResponse doCopy(CopyRequest request) {
    Storage.CopyRequest copyReq = transformer.toCopyRequest(request);
    Blob blob = storage.copy(copyReq).getResult();
    return transformer.toCopyResponse(blob);
  }

  @Override
  protected CopyResponse doCopyFrom(CopyFromRequest request) {
    Storage.CopyRequest copyReq = transformer.toCopyRequest(request);
    Blob blob = storage.copy(copyReq).getResult();
    return transformer.toCopyResponse(blob);
  }

  @Override
  protected BlobMetadata doGetMetadata(String key, String versionId) {
    BlobId blobId = transformer.toBlobId(bucket, key, versionId);
    Blob blob = getRequiredBlob(blobId);
    return transformer.toBlobMetadata(blob);
  }

  @Override
  protected Iterator<com.salesforce.multicloudj.blob.driver.BlobInfo> doList(
      ListBlobsRequest request) {
    boolean includeCommonPrefixes =
        request.isIncludeCommonPrefixes() && StringUtils.isNotEmpty(request.getDelimiter());
    List<Storage.BlobListOption> listOptions = new ArrayList<>();
    listOptions.add(Storage.BlobListOption.includeFolders(false));
    if (request.getPrefix() != null) {
      listOptions.add(Storage.BlobListOption.prefix(request.getPrefix()));
    }
    if (request.getDelimiter() != null) {
      listOptions.add(Storage.BlobListOption.delimiter(request.getDelimiter()));
    }
    Storage.BlobListOption[] listOptionsArray = listOptions.toArray(new Storage.BlobListOption[0]);
    Page<Blob> firstPage = storage.list(getBucket(), listOptionsArray);
    return new BlobInfoIterator(firstPage, includeCommonPrefixes);
  }

  /**
   * Lists a single page of objects in the bucket with pagination support
   *
   * @param request The list request containing filters and optional pagination token
   * @return ListBlobsPageResult containing the blobs, truncation status, and next page token
   */
  @Override
  protected ListBlobsPageResponse doListPage(ListBlobsPageRequest request) {
    // Use the Page API to get proper pagination support
    Page<Blob> page = storage.list(getBucket(), transformer.toBlobListOptions(request));

    List<com.salesforce.multicloudj.blob.driver.BlobInfo> blobs = new ArrayList<>();
    List<String> commonPrefixes = new ArrayList<>();

    for (Blob blob : page.getValues()) {
      if (blob.isDirectory()) {
        commonPrefixes.add(blob.getName());
      } else {
        blobs.add(
            com.salesforce.multicloudj.blob.driver.BlobInfo.builder()
                .withKey(blob.getName())
                .withObjectSize(blob.getSize())
                .withLastModified(
                    blob.getUpdateTimeOffsetDateTime() != null
                        ? blob.getUpdateTimeOffsetDateTime().toInstant()
                        : null)
                .build());
      }
    }

    return new ListBlobsPageResponse(
        blobs, commonPrefixes, page.hasNextPage(), page.getNextPageToken());
  }

  /**
   * Lists all generations for an exact object key using a bounded lexicographic range.
   *
   * <p>GCS version listing does not provide exact-name matching, and prefix-based listing can
   * over-fetch sibling keys (for example, {@code key-1} when searching for {@code key}). To avoid
   * that, this uses {@code [key, key + '\0')} bounds and still applies an exact-name filter as a
   * defensive guard.
   *
   * <p>GCS represents a deletion of the live object by archiving the current generation and setting
   * its time-deleted; there is no separate delete-marker object, so the {@code includeArchived}
   * request flag surfaces no extra entries here. The flag does, however, gate the cloud-neutral
   * {@code archivedAt} supersession instant: only when it is set does a no-longer-current
   * generation report the time it stopped being current. The default listing streams generations
   * without {@code archivedAt}, preserving the backward-compatible listing contract.
   */
  @Override
  protected Iterator<BlobMetadata> doListBlobVersions(ListBlobVersionsRequest request) {
    String key = request.getKey();
    boolean includeArchived = request.isIncludeArchived();
    List<Storage.BlobListOption> listOptions = new ArrayList<>();
    listOptions.add(Storage.BlobListOption.startOffset(key));
    listOptions.add(Storage.BlobListOption.endOffset(key + "\u0000"));
    listOptions.add(Storage.BlobListOption.versions(true));

    Iterable<Blob> blobs =
        storage.list(getBucket(), listOptions.toArray(new Storage.BlobListOption[0])).iterateAll();
    Iterator<Blob> blobIterator =
        Iterators.filter(blobs.iterator(), blob -> key.equals(blob.getName()));

    return new Iterator<>() {
      @Override
      public boolean hasNext() {
        return blobIterator.hasNext();
      }

      @Override
      public BlobMetadata next() {
        Blob blob = blobIterator.next();
        OffsetDateTime versionTimestamp = blob.getCreateTimeOffsetDateTime();
        Instant createdTime = versionTimestamp != null ? versionTimestamp.toInstant() : null;
        // A generation that is no longer current reports the instant it was superseded/deleted, but
        // only the opt-in delete-history view derives archivedAt; the default listing omits it.
        OffsetDateTime deletedTimestamp = blob.getDeleteTimeOffsetDateTime();
        Instant archivedAt =
            (includeArchived && deletedTimestamp != null) ? deletedTimestamp.toInstant() : null;
        return BlobMetadata.builder()
            .key(blob.getName())
            .versionId(blob.getGeneration() != null ? blob.getGeneration().toString() : null)
            .eTag(blob.getEtag())
            .objectSize(blob.getSize() != null ? blob.getSize() : 0L)
            .lastModified(createdTime)
            .createdTime(createdTime)
            .archivedAt(archivedAt)
            .build();
      }
    };
  }

  @Override
  protected MultipartUpload doInitiateMultipartUpload(MultipartUploadRequest request) {
    rejectUnsupportedChecksum(request.getChecksumAlgorithm());
    validateBucketExists(request.getKey());

    CreateMultipartUploadRequest.Builder createRequestBuilder =
        CreateMultipartUploadRequest.builder().bucket(getBucket()).key(request.getKey());
    if (request.getKmsKeyId() != null && !request.getKmsKeyId().isEmpty()) {
      createRequestBuilder.kmsKeyName(request.getKmsKeyId());
    }

    // Build a mutable metadata map so the SDK's correlation id, service id and tenant id can be
    // stamped onto the created object alongside any user-supplied metadata, mirroring the
    // single-shot upload path. Stamping happens even when the caller supplied no metadata.
    Map<String, String> metadata =
        request.getMetadata() != null ? new HashMap<>(request.getMetadata()) : new HashMap<>();
    transformer.stampContextMetadata(metadata, request.getOperationContext());
    if (!metadata.isEmpty()) {
      createRequestBuilder.metadata(metadata);
    }

    if (request.getContentType() != null && !request.getContentType().isEmpty()) {
      createRequestBuilder.contentType(request.getContentType());
    }

    if (request.getObjectLock() != null) {
      if (request.getObjectLock().getMode() != null) {
        createRequestBuilder.objectLockMode(toGcpObjectLockMode(request.getObjectLock().getMode()));
      }
      if (request.getObjectLock().getRetainUntilDate() != null) {
        createRequestBuilder.objectLockRetainUntilDate(
            toOffsetDateTimeUtc(request.getObjectLock().getRetainUntilDate()));
      }
    }

    CreateMultipartUploadResponse gcpMultipartUpload =
        multipartUploadClient.createMultipartUpload(createRequestBuilder.build());

    // GCS's native object checksum is CRC32C. When checksumming is enabled without an explicit
    // algorithm, resolve the substrate-native default (CRC32C) so the stored algorithm honestly
    // reflects what GCS produces. Unsupported algorithms were rejected above.
    ChecksumMethod algorithm = request.getChecksumAlgorithm();
    if (algorithm == null && request.isChecksumEnabled()) {
      algorithm = ChecksumMethod.CRC32C;
    }

    return MultipartUpload.builder()
        .bucket(getBucket())
        .key(request.getKey())
        .id(gcpMultipartUpload.uploadId())
        // Echo the stamped metadata (user-supplied entries plus the SDK's correlation/service/
        // tenant ids) so the handle reflects what actually lands on the multipart object, matching
        // the create request and a subsequent getMetadata read-back.
        .metadata(metadata)
        .tags(request.getTags())
        .kmsKeyId(request.getKmsKeyId())
        .checksumEnabled(request.isChecksumEnabled())
        .checksumAlgorithm(algorithm)
        .objectLock(request.getObjectLock())
        .contentType(request.getContentType())
        .build();
  }

  @Override
  protected com.salesforce.multicloudj.blob.driver.UploadPartResponse doUploadMultipartPart(
      MultipartUpload mpu, MultipartPart mpp) {
    try {
      // Read the InputStream into a byte array, then wrap in ByteBuffer
      byte[] data = ByteStreams.toByteArray(mpp.getInputStream());
      ByteBuffer buffer = ByteBuffer.wrap(data);

      UploadPartRequest uploadPartRequest =
          UploadPartRequest.builder()
              .bucket(getBucket())
              .key(mpu.getKey())
              .partNumber(mpp.getPartNumber())
              .uploadId(mpu.getId())
              .build();

      UploadPartResponse gcpResponse =
          multipartUploadClient.uploadPart(uploadPartRequest, RequestBody.of(buffer));

      return new com.salesforce.multicloudj.blob.driver.UploadPartResponse(
          mpp.getPartNumber(), gcpResponse.eTag(), -1);
    } catch (IOException e) {
      throw new SubstrateSdkException("Failed to upload multipart part", e);
    }
  }

  @Override
  protected MultipartUploadResponse doCompleteMultipartUpload(
      MultipartUpload mpu, List<com.salesforce.multicloudj.blob.driver.UploadPartResponse> parts) {
    List<CompletedPart> completedParts =
        parts.stream()
            // Google cloud rejects the multipart upload if the parts are not in order,
            // we need to bring it to parity with other cloud providers.
            .sorted(
                Comparator.comparingInt(
                    com.salesforce.multicloudj.blob.driver.UploadPartResponse::getPartNumber))
            .map(
                part ->
                    CompletedPart.builder()
                        .partNumber(part.getPartNumber())
                        .eTag(part.getEtag())
                        .build())
            .collect(Collectors.toList());

    CompletedMultipartUpload completedMultipartUpload =
        CompletedMultipartUpload.builder().parts(completedParts).build();

    CompleteMultipartUploadRequest completeRequest =
        CompleteMultipartUploadRequest.builder()
            .bucket(getBucket())
            .key(mpu.getKey())
            .uploadId(mpu.getId())
            .multipartUpload(completedMultipartUpload)
            .build();

    CompleteMultipartUploadResponse response =
        multipartUploadClient.completeMultipartUpload(completeRequest);

    // Tags are written after completion so they are stored exactly as given and the
    // lifecycle-expiration custom time is anchored to the object's creation time.
    // The object is already committed, so the legal hold is applied even if the tag write fails.
    // If both fail, the legal hold failure is thrown with the tag failure attached as suppressed.
    boolean hasTags = mpu.getTags() != null && !mpu.getTags().isEmpty();
    ObjectLockConfiguration lockConfig = mpu.getObjectLock();
    boolean hasLegalHold = lockConfig != null && lockConfig.isLegalHold();
    if (!hasTags && !hasLegalHold) {
      return new MultipartUploadResponse(response.etag(), response.crc32c());
    }

    Blob completed = getCompletedMultipartBlob(mpu, response);
    RuntimeException tagFailure = null;
    try {
      if (hasTags) {
        storage.update(
            toTagUpdate(completed, mpu.getTags()), Storage.BlobTargetOption.generationMatch());
      }
    } catch (RuntimeException e) {
      tagFailure = e;
    }
    try {
      if (hasLegalHold) {
        applyMultipartLegalHold(completed, lockConfig);
      }
    } catch (RuntimeException e) {
      if (tagFailure != null) {
        e.addSuppressed(tagFailure);
      }
      throw e;
    }
    if (tagFailure != null) {
      throw tagFailure;
    }

    return new MultipartUploadResponse(response.etag(), response.crc32c());
  }

  /**
   * Reads the object produced by a completed multipart upload. The completion response does not
   * expose the object generation, so the latest generation is read and its CRC32C is compared with
   * the one returned by completion. A mismatch means another writer replaced the key after
   * completion, and that object must not receive this upload's tags, expiration, or legal hold.
   * Updates made with the returned blob use {@code generationMatch} to reject a replacement that
   * happens after this read.
   */
  private Blob getCompletedMultipartBlob(
      MultipartUpload mpu, CompleteMultipartUploadResponse response) {
    Blob blob = getRequiredBlob(transformer.toBlobId(bucket, mpu.getKey(), null));
    if (response.crc32c() != null && !response.crc32c().equals(blob.getCrc32c())) {
      throw new FailedPreconditionException(
          "Object "
              + bucket
              + "/"
              + mpu.getKey()
              + " was replaced after multipart upload "
              + mpu.getId()
              + " completed; its tags and legal hold were not applied");
    }
    return blob;
  }

  private void applyMultipartLegalHold(Blob blob, ObjectLockConfiguration lockConfig) {
    BlobInfo.Builder builder = blob.toBuilder();
    if (Boolean.TRUE.equals(lockConfig.getUseEventBasedHold())) {
      builder.setEventBasedHold(true);
      builder.setTemporaryHold(false);
    } else {
      builder.setTemporaryHold(true);
      builder.setEventBasedHold(false);
    }
    storage.update(builder.build(), Storage.BlobTargetOption.generationMatch());
  }

  @Override
  protected List<com.salesforce.multicloudj.blob.driver.UploadPartResponse> doListMultipartUpload(
      MultipartUpload mpu) {
    ListPartsRequest listPartsRequest =
        ListPartsRequest.builder()
            .bucket(getBucket())
            .key(mpu.getKey())
            .uploadId(mpu.getId())
            .build();
    ListPartsResponse response = multipartUploadClient.listParts(listPartsRequest);

    return response.parts().stream()
        .map(
            part ->
                new com.salesforce.multicloudj.blob.driver.UploadPartResponse(
                    part.partNumber(), part.eTag(), part.size()))
        .collect(Collectors.toList());
  }

  @Override
  protected void doAbortMultipartUpload(MultipartUpload mpu) {
    AbortMultipartUploadRequest abortRequest =
        AbortMultipartUploadRequest.builder()
            .bucket(getBucket())
            .key(mpu.getKey())
            .uploadId(mpu.getId())
            .build();
    multipartUploadClient.abortMultipartUpload(abortRequest);
  }

  /**
   * Retrieves a blob by its BlobId, throwing ResourceNotFoundException if not found.
   *
   * @param blobId The BlobId of the blob to retrieve
   * @return The non-null Blob object
   * @throws ResourceNotFoundException if the blob does not exist
   */
  private Blob getRequiredBlob(BlobId blobId) {
    Blob blob = storage.get(blobId);
    if (blob == null) {
      throw new ResourceNotFoundException(
          "Blob not found: " + blobId.getBucket() + "/" + blobId.getName());
    }
    return blob;
  }

  private Blob getRequiredBlobForDownload(DownloadRequest downloadRequest, BlobId blobId) {
    Blob blob = storage.get(blobId);
    if (blob != null) {
      return blob;
    }
    if (downloadRequest.isCheckArchived()) {
      handleArchived(blobId);
    }
    throw new ResourceNotFoundException(
        "Blob not found: " + blobId.getBucket() + "/" + blobId.getName());
  }

  private void handleArchived(BlobId blobId) {
    Page<Blob> versions = storage.list(
        blobId.getBucket(),
        Storage.BlobListOption.prefix(blobId.getName()),
        Storage.BlobListOption.versions(true),
        Storage.BlobListOption.pageSize(1));
    for (Blob archivedBlob : versions.iterateAll()) {
      if (archivedBlob.getName().equals(blobId.getName())) {
        throw new ResourceNotFoundException(
            "Object is archived: " + blobId.getName(),
            null,
            ArchiveInfo.builder()
                .archived(true)
                .versionId(archivedBlob.getGeneration().toString())
                .build());
      }
    }
  }

  /**
   * Validates that the bucket is accessible by attempting to list objects with a prefix filter.
   *
   * Performs a lightweight probe using {@code storage.list()} with {@code pageSize(1)} and
   * a prefix filter. This requires only {@code storage.objects.list} IAM permission, not
   * {@code storage.buckets.get}.
   *
   * Using a prefix filter enables validation when IAM permissions are scoped to specific
   * prefixes within the bucket. For example, a service account with permission to list only
   * objects under {@code "user-data/"} can validate access by passing that prefix.
   *
   * @param keyPrefix the object key prefix to filter by; must match the caller's IAM
   *     permission scope for validation to succeed
   * @throws ResourceNotFoundException if the list operation returns HTTP 404 (bucket does not
   *     exist or caller lacks permission to see it)
   * @throws UnknownException if the list operation fails with any other error
   */
  private void validateBucketExists(String keyPrefix) {
    try {
      storage.list(
          getBucket(),
          Storage.BlobListOption.prefix(keyPrefix),
          Storage.BlobListOption.pageSize(1));
    } catch (StorageException e) {
      if (e.getCode() == 404) {
        throw new ResourceNotFoundException("Bucket not found: " + bucket, e);
      }
      throw new UnknownException("Failed to check bucket existence", e);
    }
  }

  @Override
  protected Map<String, String> doGetTags(String key) {
    Blob blob = getRequiredBlob(transformer.toBlobId(key, null));
    if (blob.getMetadata() == null) {
      return Collections.emptyMap();
    }
    return blob.getMetadata().entrySet().stream()
        .filter(entry -> entry.getKey().startsWith(TAG_PREFIX))
        .filter(entry -> entry.getValue() != null)
        .map(entry -> Map.entry(entry.getKey().substring(TAG_PREFIX.length()), entry.getValue()))
        .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
  }

  /**
   * Stores logical tags in metadata and translates expiration-days into Custom-Time.
   *
   * <p>GCS lifecycle rules cannot match these metadata tags, and Custom-Time cannot be decreased
   * by a metadata update. An earlier expiration therefore requires a server-side rewrite; the
   * original expiration anchor is preserved separately.
   *
   * <p>A rewrite incurs a Class A operation charge and may incur retrieval and early-deletion
   * charges. Minimum storage durations are 30 days for Nearline, 90 for Coldline, and 365 for
   * Archive. Its new creation time also restarts lifecycle conditions based on object age,
   * including storage class transitions and deletion.
   *
   * @see <a href="https://cloud.google.com/storage/pricing">Cloud Storage pricing</a>
   */
  @Override
  protected void doSetTags(String key, Map<String, String> tags) {
    Blob blob = getRequiredBlob(transformer.toBlobId(key, null));
    updateTags(blob, tags);
  }

  /**
   * Removes tag metadata and postpones the expiration marker with a metadata update. Re-enabling
   * expiration through setTags may require a rewrite, incurring operation, retrieval, and
   * early-deletion charges and restarting lifecycle conditions based on object age; see
   * {@link #doSetTags(String, Map)}.
   */
  @Override
  protected void doDeleteTags(String key) {
    Blob blob = getRequiredBlob(transformer.toBlobId(key, null));
    Map<String, String> metadata = blob.getMetadata();
    if (metadata == null || metadata.keySet().stream().noneMatch(k -> k.startsWith(TAG_PREFIX))) {
      return;
    }
    updateTags(blob, Collections.emptyMap());
  }

  private void updateTags(Blob blob, Map<String, String> tags) {
    BlobInfo updated = toTagUpdate(blob, tags);
    OffsetDateTime existing = blob.getCustomTimeOffsetDateTime();
    OffsetDateTime requested = updated.getCustomTimeOffsetDateTime();
    if (existing != null && requested != null && requested.isBefore(existing)) {
      // GCS rejects decreasing Custom-Time in a metadata update. A guarded server-side rewrite
      // preserves the content and writable metadata while creating a new object generation.
      Map<String, String> metadata = new HashMap<>(updated.getMetadata());
      metadata.values().removeIf(Objects::isNull);
      BlobInfo target =
          updated.toBuilder()
              .setBlobId(BlobId.of(blob.getBucket(), blob.getName()))
              .setMetadata(metadata)
              .build();
      List<Storage.BlobTargetOption> options = new ArrayList<>();
      options.add(Storage.BlobTargetOption.generationMatch(blob.getGeneration()));
      options.add(Storage.BlobTargetOption.metagenerationMatch(blob.getMetageneration()));
      if (blob.getKmsKeyName() != null) {
        options.add(Storage.BlobTargetOption.kmsKeyName(blob.getKmsKeyName()));
      }
      storage
          .copy(
              Storage.CopyRequest.newBuilder()
                  .setSource(blob.getBlobId())
                  .setSourceOptions(
                      Storage.BlobSourceOption.metagenerationMatch(blob.getMetageneration()))
                  .setTarget(target, options)
                  .build())
          .getResult();
      // Versioned buckets retain the source after replacement. Delete only that generation,
      // after the rewrite completes; an already absent source is a successful cleanup.
      storage.delete(
          blob.getBlobId(),
          Storage.BlobSourceOption.generationMatch(blob.getGeneration()),
          Storage.BlobSourceOption.metagenerationMatch(blob.getMetageneration()));
    } else {
      storage.update(
          updated,
          Storage.BlobTargetOption.generationMatch(),
          Storage.BlobTargetOption.metagenerationMatch());
    }
  }

  private BlobInfo toTagUpdate(Blob blob, Map<String, String> tags) {
    // Copy all existing metadata
    Map<String, String> metadata =
        blob.getMetadata() != null ? new HashMap<>(blob.getMetadata()) : new HashMap<>();

    // Delete all existing tags by setting them to null
    // In GCP Storage, setting a metadata key to null means "delete this key"
    // The storage.update method only add new tags, it does not remove existing tags.
    for (String k : new ArrayList<>(metadata.keySet())) {
      if (k.startsWith(TAG_PREFIX)) {
        metadata.put(k, null);
      }
    }

    // Add new tags (these will overwrite the nulls for those keys)
    if (tags != null) {
      tags.forEach((tagName, tagValue) -> metadata.put(TAG_PREFIX + tagName, tagValue));
    }

    Blob.Builder builder = blob.toBuilder();

    // Expiration uses the original creation time even when a rewrite changes the generation.
    Integer expirationDays =
        tags != null
            ? GcpTransformer.parseExpirationDays(
                tags.get(GcpConstants.LIFECYCLE_EXPIRATION_TAG_KEY))
            : null;
    if (expirationDays != null) {
      OffsetDateTime anchor = expirationAnchor(blob);
      OffsetDateTime expiry = anchor.plusDays(expirationDays);
      builder.setCustomTimeOffsetDateTime(expiry);
      OffsetDateTime existing = blob.getCustomTimeOffsetDateTime();
      if (existing != null && expiry.isBefore(existing)) {
        // Non-tag metadata survives tag deletion and preserves the anchor across rewrites.
        metadata.put(GcpTransformer.EXPIRATION_ANCHOR_METADATA_KEY, anchor.toString());
      }
    } else if (blob.getMetadata() != null
        && GcpTransformer.parseExpirationDays(
                blob.getMetadata().get(TAG_PREFIX + GcpConstants.LIFECYCLE_EXPIRATION_TAG_KEY))
            != null) {
      // A metadata update cannot clear Custom-Time. Postpone only an SDK expiration marker;
      // unrelated Custom-Time values and deadlines already beyond the sentinel are preserved.
      OffsetDateTime existing = blob.getCustomTimeOffsetDateTime();
      if (existing != null && existing.isBefore(DISABLED_EXPIRATION)) {
        builder.setCustomTimeOffsetDateTime(DISABLED_EXPIRATION);
      }
    }

    return builder.setMetadata(metadata).build();
  }

  private OffsetDateTime expirationAnchor(Blob blob) {
    String stored =
        blob.getMetadata() != null
            ? blob.getMetadata().get(GcpTransformer.EXPIRATION_ANCHOR_METADATA_KEY)
            : null;
    if (stored != null) {
      try {
        return OffsetDateTime.parse(stored);
      } catch (DateTimeParseException ignored) {
        // Unparseable metadata cannot supply an anchor; a rewrite will persist a valid timestamp.
      }
    }
    OffsetDateTime creationTime = blob.getCreateTimeOffsetDateTime();
    return creationTime != null ? creationTime : OffsetDateTime.now(ZoneOffset.UTC);
  }

  @Override
  protected PresignedUrlResponse doPresign(PresignedUrlRequest request) {
    Instant expiration = Instant.now().plus(request.getDuration());
    var blobInfo = transformer.toPresignBlobInfo(request);
    HttpMethod httpMethod = null;
    switch (request.getType()) {
      case UPLOAD:
        httpMethod = HttpMethod.PUT;
        break;
      case DOWNLOAD:
        httpMethod = HttpMethod.GET;
        break;
      default:
        throw new InvalidArgumentException(
            "Unsupported PresignedOperation. type=" + request.getType());
    }

    Map<String, String> signedHeaders = new LinkedHashMap<>();
    Map<String, String> extHeaders = new LinkedHashMap<>();
    if (request.getMetadata() != null) {
      extHeaders.putAll(request.getMetadata());
    }

    List<Storage.SignUrlOption> options = new ArrayList<>();
    options.add(Storage.SignUrlOption.httpMethod(httpMethod));
    options.add(Storage.SignUrlOption.withV4Signature());

    if (request.getType() == PresignedOperation.UPLOAD) {
      extHeaders.putAll(transformer.toPresignTagHeaders(request));
      if (request.getContentType() != null) {
        options.add(Storage.SignUrlOption.withContentType());
        signedHeaders.put("Content-Type", request.getContentType());
      }
      // Content-Length is not signable on GCS (extHeaders must be x-goog-* prefixed).
      // HTTP enforces content-length naturally; no signature-level enforcement available.
      if (request.getChecksumValue() != null) {
        ChecksumMethod algo = request.getChecksumAlgorithm() != null
            ? request.getChecksumAlgorithm() : ChecksumMethod.CRC32C;
        if (algo == ChecksumMethod.MD5) {
          // Content-MD5 is folded into the V4 signature via withMd5() (the value is read from the
          // BlobInfo, which toPresignBlobInfo populates). The uploader must send a matching
          // Content-MD5, and GCS validates the body against it.
          options.add(Storage.SignUrlOption.withMd5());
          signedHeaders.put("Content-MD5", request.getChecksumValue());
        } else if (algo == ChecksumMethod.SHA256) {
          throw new UnSupportedOperationException(
              "SHA256 presigned-URL upload integrity is not supported on GCS; use CRC32C or MD5");
        } else {
          String hashHeader = "crc32c=" + request.getChecksumValue();
          extHeaders.put("x-goog-hash", hashHeader);
          signedHeaders.put("x-goog-hash", hashHeader);
        }
      }
    }

    if (!extHeaders.isEmpty()) {
      options.add(Storage.SignUrlOption.withExtHeaders(extHeaders));
      signedHeaders.putAll(extHeaders);
    }
    if (request.getContentDisposition() != null
        && request.getType() == PresignedOperation.DOWNLOAD) {
      Map<String, String> queryParams = new HashMap<>();
      queryParams.put(RESPONSE_CONTENT_DISPOSITION, request.getContentDisposition());
      options.add(Storage.SignUrlOption.withQueryParams(queryParams));
    }
    accessTokenSigner.signerFor(httpStorage.getOptions())
        .ifPresent(signer -> options.add(Storage.SignUrlOption.signWith(signer)));

    // Signed URLs are an HTTP/JSON feature with no gRPC equivalent, so they run on the HTTP client.
    URL url = httpStorage.signUrl(
        blobInfo,
        request.getDuration().toMillis(),
        TimeUnit.MILLISECONDS,
        options.toArray(new Storage.SignUrlOption[0]));

    return PresignedUrlResponse.builder()
        .url(url)
        .signedHeaders(signedHeaders)
        .expiration(expiration)
        .build();
  }

  @Override
  protected boolean doDoesObjectExist(String key, String versionId) {
    return storage.get(transformer.toBlobId(key, versionId)) != null;
  }

  /**
   * Determines if the bucket exists
   *
   * @return Returns true if the bucket exists. Returns false if it doesn't exist.
   */
  @Override
  protected boolean doDoesBucketExist() {
    try {
      Bucket bucketObj = storage.get(bucket);
      return bucketObj != null;
    } catch (StorageException e) {
      if (e.getCode() == 404) {
        return false;
      }
      throw new SubstrateSdkException("Failed to check bucket existence", e);
    }
  }

  @Override
  protected BucketVersioningConfiguration doGetBucketVersioning() {
    Bucket bucketObj = storage.get(bucket);
    if (bucketObj == null) {
      throw new ResourceNotFoundException("Bucket does not exist: " + bucket);
    }
    return transformer.toBucketVersioningConfiguration(bucketObj.versioningEnabled());
  }

  /**
   * Maximum number of objects that can be deleted in a single batch operation. GCP supports up to
   * 1000 objects per batch delete.
   */
  private static final int MAX_OBJECTS_PER_BATCH_DELETE = 1000;

  @Override
  protected DirectoryUploadResponse doUploadDirectory(
      DirectoryUploadRequest directoryUploadRequest) {
    try {
      // Resolve sourceDir to absolute form so Path#relativize works in the factory:
      // the TransferManager always passes us an absolute filename per file.
      final Path sourceDir =
          Paths.get(directoryUploadRequest.getLocalSourceDirectory()).toAbsolutePath();
      List<Path> filePaths = transformer.toFilePaths(directoryUploadRequest);
      if (filePaths.isEmpty()) {
        return DirectoryUploadResponse.builder().failedTransfers(new ArrayList<>()).build();
      }

      final String prefix = directoryUploadRequest.getPrefix();
      final Map<String, String> metadata = buildTagMetadata(directoryUploadRequest);

      // The factory populates this map (key -> absolute source path) as it builds each
      // BlobInfo, so failures returned by the TransferManager can be attributed back
      // to the originating file.
      final Map<String, Path> keyToSource = new ConcurrentHashMap<>();
      ParallelUploadConfig.Builder configBuilder =
          ParallelUploadConfig.newBuilder()
              .setBucketName(getBucket())
              .setUploadBlobInfoFactory(
                  buildUploadFactory(
                      sourceDir,
                      prefix,
                      metadata,
                      keyToSource,
                      directoryUploadRequest.getObjectLock()));

      // GCS CMEK is expressed on each write via BlobWriteOption.kmsKeyName. BlobInfo.kmsKeyName is
      // read-back-only, so the KMS key must be threaded through ParallelUploadConfig rather than
      // the UploadBlobInfoFactory.
      String kmsKeyId = directoryUploadRequest.getKmsKeyId();
      if (kmsKeyId != null && !kmsKeyId.isEmpty()) {
        configBuilder.setWriteOptsPerRequest(
            List.of(Storage.BlobWriteOption.kmsKeyName(kmsKeyId)));
      }

      ParallelUploadConfig uploadConfig = configBuilder.build();

      UploadJob job = transferManager.uploadFiles(filePaths, uploadConfig);
      return DirectoryUploadResponse.builder()
          .failedTransfers(collectFailedUploads(job, sourceDir, keyToSource))
          .build();
    } catch (Exception e) {
      throw new SubstrateSdkException("Failed to upload directory", e);
    }
  }

  // Build metadata map with tags if provided; the same tags are applied to every
  // file in the directory.
  private static Map<String, String> buildTagMetadata(DirectoryUploadRequest request) {
    Map<String, String> metadata = new HashMap<>();
    if (request.getTags() != null && !request.getTags().isEmpty()) {
      request.getTags().forEach((name, value) -> metadata.put(TAG_PREFIX + name, value));
    }
    return metadata;
  }

  /**
   * Builds the {@link ParallelUploadConfig.UploadBlobInfoFactory} the TransferManager
   * uses to derive each upload's destination {@code BlobInfo}, and records the
   * {@code blobKey -> sourcePath} mapping into {@code keyToSource} for failure
   * attribution.
   */
  private ParallelUploadConfig.UploadBlobInfoFactory buildUploadFactory(
      Path sourceDir,
      String prefix,
      Map<String, String> metadata,
      Map<String, Path> keyToSource,
      ObjectLockConfiguration objectLock) {
    return (bucketName, filename) -> {
      Path filePath = Paths.get(filename);
      String blobKey = transformer.toBlobKey(sourceDir, filePath, prefix);
      keyToSource.put(blobKey, filePath);
      if (objectLock != null) {
        return transformer.toBlobInfo(blobKey, metadata, null, null, null, objectLock, null);
      }
      BlobInfo.Builder b = BlobInfo.newBuilder(bucketName, blobKey);
      if (!metadata.isEmpty()) {
        b.setMetadata(metadata);
      }
      transformer.applyLifecycleExpiration(b, metadata);
      return b.build();
    };
  }

  // True when this blob is a folder marker (a 0-byte object whose key ends with "/").
  // Mirrors AWS S3TransferManager's default DownloadFilter.allObjects() definition.
  private static boolean isFolderMarker(Blob blob) {
    Long size = blob.getSize();
    return blob.getName().endsWith("/") && size != null && size == 0L;
  }

  // Translates GCS UploadResult -> portable FailedBlobUpload: keeps non-SUCCESS only,
  // recovers the source path from keyToSource (UploadResult only carries the blob key).
  // The GCS SDK guarantees a non-null exception for FAILED_TO_START / FAILED_TO_FINISH
  // (verified via UploadResult.Builder#build), and we never enable SKIPPED, so we pass
  // result.getException() through directly (matching the AWS implementation).
  private static List<FailedBlobUpload> collectFailedUploads(
      UploadJob job, Path sourceDir, Map<String, Path> keyToSource) {
    List<FailedBlobUpload> failedUploads = new ArrayList<>();
    for (UploadResult result : job.getUploadResults()) {
      if (result.getStatus() != TransferStatus.SUCCESS) {
        String blobKey = result.getInput().getName();
        Path source = keyToSource.getOrDefault(blobKey, sourceDir.resolve(blobKey));
        failedUploads.add(
            FailedBlobUpload.builder().source(source).exception(result.getException()).build());
      }
    }
    return failedUploads;
  }

  @Override
  protected DirectoryDownloadResponse doDownloadDirectory(DirectoryDownloadRequest req) {
    try {
      Path targetDir = Paths.get(req.getLocalDestinationDirectory());
      Files.createDirectories(targetDir);

      final String rawPrefix = req.getPrefixToDownload();
      final String prefix =
          (rawPrefix != null && !rawPrefix.isEmpty() && !rawPrefix.endsWith("/"))
              ? rawPrefix + "/"
              : rawPrefix;

      // Fetch name + size: name to build the destination, size to identify folder
      // markers (matches AWS S3TransferManager DownloadFilter.allObjects, which is
      // the default filter on AWS).
      List<Storage.BlobListOption> listOptions = new ArrayList<>();
      if (prefix != null) {
        listOptions.add(Storage.BlobListOption.prefix(prefix));
      }
      listOptions.add(
          Storage.BlobListOption.fields(
              Storage.BlobField.NAME,
              Storage.BlobField.SIZE,
              Storage.BlobField.GENERATION));

      List<BlobInfo> blobInfos = new ArrayList<>();
      for (Blob blob :
          storage.list(getBucket(), listOptions.toArray(new Storage.BlobListOption[0]))
              .iterateAll()) {
        // GCS TransferManager has no filter hook, so folder markers and excluded keys
        // are dropped here before it sees the list. A folder marker would otherwise
        // become a 0-byte file at the marker's path, blocking the real files inside
        // that virtual folder.
        if (!isFolderMarker(blob) && !req.isExcluded(blob.getName())) {
          blobInfos.add(blob);
        }
      }

      List<FailedBlobDownload> failed = new ArrayList<>();
      if (blobInfos.isEmpty()) {
        return DirectoryDownloadResponse.builder()
            .failedTransfers(failed)
            .totalBytesTransferred(0L)
            .build();
      }

      ParallelDownloadConfig.Builder downloadConfigBuilder =
          ParallelDownloadConfig.newBuilder()
              .setBucketName(getBucket())
              .setDownloadDirectory(targetDir);
      if (prefix != null) {
        downloadConfigBuilder.setStripPrefix(prefix);
      }

      DownloadJob job = transferManager.downloadBlobs(blobInfos, downloadConfigBuilder.build());

      // GCS TransferManager has no per-transfer listener and DownloadResult carries no byte
      // count, so bytes are derived from the listed object size of each successful download.
      long succeededBytes = 0L;
      for (DownloadResult result : job.getDownloadResults()) {
        if (result.getStatus() == TransferStatus.SUCCESS) {
          Long size = result.getInput().getSize();
          succeededBytes += size != null ? size : 0L;
        } else {
          // DownloadResult#getOutputDestination() throws when status is not SUCCESS,
          // so we always compute the destination from the blob name for failed transfers.
          String name = result.getInput().getName();
          String relative =
              (prefix != null && name.startsWith(prefix))
                  ? name.substring(prefix.length())
                  : name;
          Path destination = targetDir.resolve(relative).normalize();
          failed.add(
              FailedBlobDownload.builder()
                  .destination(destination)
                  .exception(result.getException())
                  .build());
        }
      }

      return DirectoryDownloadResponse.builder()
          .failedTransfers(failed)
          .totalBytesTransferred(succeededBytes)
          .build();

    } catch (Exception e) {
      throw new SubstrateSdkException("Failed to download directory", e);
    }
  }

  @Override
  protected void doDeleteDirectory(String prefix) {
    // List all blobs with the given prefix and delete them in batches
    Storage.BlobListOption[] options =
        prefix != null
            ? new Storage.BlobListOption[] {Storage.BlobListOption.prefix(prefix)}
            : new Storage.BlobListOption[0];

    List<ItemFailure> failures = new ArrayList<>();
    // Delete while listing to bound memory; later pages resume after the last listed name,
    // so deleting earlier objects does not skip any.
    List<BlobId> batch = new ArrayList<>(MAX_OBJECTS_PER_BATCH_DELETE);
    for (Blob blob : storage.list(getBucket(), options).iterateAll()) {
      batch.add(BlobId.of(getBucket(), blob.getName()));
      if (batch.size() == MAX_OBJECTS_PER_BATCH_DELETE) {
        failures.addAll(deleteBatch(batch, null));
        batch = new ArrayList<>(MAX_OBJECTS_PER_BATCH_DELETE);
      }
    }
    if (!batch.isEmpty()) {
      failures.addAll(deleteBatch(batch, null));
    }
    if (!failures.isEmpty()) {
      throw new BatchOperationException(failures);
    }
  }

  /** Gets object lock configuration for a blob. */
  @Override
  public ObjectLockInfo getObjectLock(String key, String versionId) {
    Blob blob = getRequiredBlob(transformer.toBlobId(bucket, key, versionId));

    // Check for object retention
    Retention retention = blob.getRetention();
    boolean hasRetention = retention != null;

    // Check for object holds
    Boolean tempHold = blob.getTemporaryHold();
    Boolean eventHold = blob.getEventBasedHold();
    boolean hasHold = (tempHold != null && tempHold) || (eventHold != null && eventHold);

    if (!hasRetention && !hasHold) {
      return null;
    }

    RetentionMode mode = null;
    Instant retainUntilDate = null;

    if (hasRetention) {
      // Map provider retention mode to SDK retention mode
      mode =
          retention.getMode() == Retention.Mode.LOCKED
              ? RetentionMode.COMPLIANCE
              : RetentionMode.GOVERNANCE;
      retainUntilDate =
          retention.getRetainUntilTime() != null
              ? retention.getRetainUntilTime().toInstant()
              : null;
    }

    return ObjectLockInfo.builder()
        .mode(mode)
        .retainUntilDate(retainUntilDate)
        .legalHold(hasHold)
        .useEventBasedHold(eventHold != null && eventHold)
        .build();
  }

  /**
   * Updates object retention date.
   *
   * <p>For provider:
   *
   * <ul>
   *   <li>GOVERNANCE mode (UNLOCKED): Can be updated with bypass header if user has permission
   *   <li>COMPLIANCE mode (LOCKED): Cannot be shortened or removed, only increased
   * </ul>
   */
  @Override
  public void updateObjectRetention(
      String key, String versionId, Instant retainUntilDate) {
    Blob blob = getRequiredBlob(transformer.toBlobId(bucket, key, versionId));

    Retention currentRetention = blob.getRetention();
    if (currentRetention == null) {
      throw new FailedPreconditionException(
          "Object does not have retention configured. Cannot update retention.");
    }

    Retention.Mode currentMode = currentRetention.getMode();

    // Check if trying to shorten retention (not allowed for LOCKED/COMPLIANCE mode)
    if (currentMode == Retention.Mode.LOCKED) {
      Instant currentRetainUntil =
          currentRetention.getRetainUntilTime() != null
              ? currentRetention.getRetainUntilTime().toInstant()
              : null;
      if (currentRetainUntil != null && retainUntilDate.isBefore(currentRetainUntil)) {
        throw new FailedPreconditionException(
            "Cannot reduce retention for objects in COMPLIANCE (LOCKED) mode. "
                + "Only GOVERNANCE (UNLOCKED) mode objects can have their retention reduced, "
                + "and COMPLIANCE mode retention can only be increased.");
      }
    }

    // Build updated retention with same mode but new retain-until time
    Retention updatedRetention =
        currentRetention.toBuilder()
            .setRetainUntilTime(
                toOffsetDateTimeUtc(retainUntilDate))
            .build();

    BlobInfo updatedBlobInfo =
        blob.toBuilder().setRetention(updatedRetention).build();

    // For GOVERNANCE (UNLOCKED) mode, use bypass header if shortening retention
    if (currentMode == Retention.Mode.UNLOCKED) {
      Instant currentRetainUntil =
          currentRetention.getRetainUntilTime() != null
              ? currentRetention.getRetainUntilTime().toInstant()
              : null;
      if (currentRetainUntil != null && retainUntilDate.isBefore(currentRetainUntil)) {
        // Shortening retention requires bypass header. overrideUnlockedRetention is an
        // HTTP/JSON-only option with no gRPC equivalent, so this update runs on the HTTP client.
        httpStorage.update(
            updatedBlobInfo, Storage.BlobTargetOption.overrideUnlockedRetention(true));
      } else {
        // Increasing retention doesn't need bypass header
        storage.update(updatedBlobInfo);
      }
    } else {
      // COMPLIANCE (LOCKED) mode - only allow increasing
      storage.update(updatedBlobInfo);
    }
  }

  /**
   * Provider hook for {@link
   * com.salesforce.multicloudj.blob.driver.BlobStore#updateObjectRetention(String, String,
   * ObjectRetentionConfig)}.
   *
   * <p>Stateless validation has already run; this method enforces the state-dependent rules from
   * {@link ObjectRetentionRules} (no-current-retention, mode-downgrade, shorten-with-bypass) so
   * the GCP impl surfaces the same {@code FailedPreconditionException} types and messages as
   * AWS and the in-memory provider.
   */
  @Override
  protected void doUpdateObjectRetention(
      String key, String versionId, ObjectRetentionConfig config) {
    Blob blob = getRequiredBlob(transformer.toBlobId(bucket, key, versionId));
    Retention currentRetention = blob.getRetention();
    java.time.Instant currentRetainUntil =
        currentRetention != null && currentRetention.getRetainUntilTime() != null
            ? currentRetention.getRetainUntilTime().toInstant()
            : null;
    RetentionMode currentMode =
        currentRetention != null
            ? toMulticloudMode(currentRetention.getMode())
            : null;

    RetentionMode resolvedMode =
        ObjectRetentionRules.resolveAndValidate(currentMode, currentRetainUntil, config);

    Retention updatedRetention =
        Retention.newBuilder()
            .setMode(toGcsRetentionMode(resolvedMode))
            .setRetainUntilTime(toUtcOffsetDateTime(config.getRetainUntilDate()))
            .build();
    BlobInfo updatedBlobInfo = blob.toBuilder().setRetention(updatedRetention).build();

    // GCS has no dedicated retention-only API (unlike AWS s3Client.putObjectRetention).
    // Storage.update(BlobInfo) is a field-level patch: only the retention field we set is written.
    boolean bypass = Boolean.TRUE.equals(config.getBypassGovernanceRetention());
    if (bypass) {
      // overrideUnlockedRetention is an HTTP/JSON-only option with no gRPC equivalent, so this
      // update runs on the HTTP client.
      httpStorage.update(
          updatedBlobInfo, Storage.BlobTargetOption.overrideUnlockedRetention(true));
    } else {
      storage.update(updatedBlobInfo);
    }
  }

  /**
   * Converts a MultiCloudJ {@link RetentionMode} to a GCS {@link Retention.Mode}. Mapping:
   * GOVERNANCE↔UNLOCKED, COMPLIANCE↔LOCKED.
   */
  private static Retention.Mode toGcsRetentionMode(RetentionMode mode) {
    return mode == RetentionMode.COMPLIANCE ? Retention.Mode.LOCKED : Retention.Mode.UNLOCKED;
  }

  /** Inverse of {@link #toGcsRetentionMode(RetentionMode)}. */
  private static RetentionMode toMulticloudMode(Retention.Mode mode) {
    if (mode == null) {
      return null;
    }
    return mode == Retention.Mode.LOCKED ? RetentionMode.COMPLIANCE : RetentionMode.GOVERNANCE;
  }

  /**
   * Converts an {@link java.time.Instant} to a UTC-anchored {@link java.time.OffsetDateTime} for
   * GCS API calls. Sub-millisecond precision is truncated by GCS server-side; document on
   * {@link ObjectRetentionConfig#getRetainUntilDate()}.
   */
  private static java.time.OffsetDateTime toUtcOffsetDateTime(java.time.Instant instant) {
    return java.time.OffsetDateTime.ofInstant(instant, java.time.ZoneOffset.UTC);
  }

  /** Updates legal hold status on an object. */
  @Override
  public void updateLegalHold(String key, String versionId, boolean legalHold) {
    Blob blob = getRequiredBlob(transformer.toBlobId(bucket, key, versionId));

    // Determine which hold type to use based on existing configuration
    // If object has eventBasedHold, use that; otherwise use temporaryHold
    Boolean existingEventHold = blob.getEventBasedHold();
    boolean useEventBased = existingEventHold != null && existingEventHold;

    BlobInfo.Builder builder = blob.toBuilder();
    if (useEventBased) {
      builder.setEventBasedHold(legalHold);
    } else {
      builder.setTemporaryHold(legalHold);
    }

    storage.update(builder.build());
  }

  private static OffsetDateTime toOffsetDateTimeUtc(Instant instant) {
    return OffsetDateTime.ofInstant(instant, ZoneOffset.UTC);
  }

  private static ObjectLockMode toGcpObjectLockMode(RetentionMode mode) {
    switch (mode) {
      case COMPLIANCE:
        return ObjectLockMode.COMPLIANCE;
      case GOVERNANCE:
        return ObjectLockMode.GOVERNANCE;
      default:
        throw new InvalidArgumentException("Unsupported retention mode: " + mode);
    }
  }

  @Override
  public SubstrateSdkException mapException(Throwable t) {
    HttpResponseException httpResponseException =
        ExceptionUtils.throwableOfType(t, HttpResponseException.class);
    if (httpResponseException != null && hidesResponseStatus(t)) {
      return ExceptionHandler.build(
          CommonErrorCodeMapping.getException(httpResponseException.getStatusCode()),
          httpResponseException,
          GcpRetryClassifier.classify(httpResponseException));
    }
    Class<? extends SubstrateSdkException> exceptionClass;
    if (t instanceof ApiException) {
      exceptionClass = CommonErrorCodeMapping.getException((ApiException) t);
    } else if (t instanceof StorageException) {
      exceptionClass = CommonErrorCodeMapping.getException(((StorageException) t).getCode());
    } else if (t instanceof IllegalArgumentException) {
      exceptionClass = InvalidArgumentException.class;
    } else {
      exceptionClass = UnknownException.class;
    }
    return ExceptionHandler.build(exceptionClass, t, GcpRetryClassifier.classify(t));
  }

  // google-http-client surfaces non-2xx responses as HttpResponseException, wrapped either in a
  // generic SubstrateSdkException or, by the XML multipart upload API, in a StorageException with
  // code 0 that drops the status, so the wrapped response is the only reliable signal.
  private static boolean hidesResponseStatus(Throwable t) {
    return t.getClass() == SubstrateSdkException.class
        || (t instanceof StorageException && ((StorageException) t).getCode() == 0);
  }

  /** Closes the underlying GCP Storage clients and releases any resources. */
  @Override
  public void close() {
    List<Throwable> failures = new ArrayList<>();
    try {
      if (transferManager != null) {
        transferManager.close();
      }
    } catch (Throwable t) {
      failures.add(t);
    }
    try {
      if (storage != null) {
        storage.close();
      }
    } catch (Throwable t) {
      failures.add(t);
    }
    // When the gRPC transport is selected, httpStorage is a distinct client backing the
    // operations gRPC does not implement; close it too. Otherwise it is the same instance as
    // storage (already closed above).
    try {
      if (httpStorage != null && httpStorage != storage) {
        httpStorage.close();
      }
    } catch (Throwable t) {
      failures.add(t);
    }
    try {
      if (ownedHttpClient != null) {
        ownedHttpClient.close();
      }
    } catch (Throwable t) {
      failures.add(t);
    }
    if (failures.isEmpty()) {
      return;
    }
    Throwable failure = failures.get(0);
    boolean interrupted = false;
    for (Throwable t : failures) {
      interrupted |= t instanceof InterruptedException;
      if (failure != t) {
        failure.addSuppressed(t);
      }
    }
    if (interrupted) {
      Thread.currentThread().interrupt();
    }
    if (failure instanceof Error) {
      throw (Error) failure;
    }
    throw new SubstrateSdkException("Failed to close GCP storage clients", failure);
  }

  @Getter
  public static class Builder extends AbstractBlobStore.Builder<GcpBlobStore, Builder> {

    private Storage storage;
    private MultipartUploadClient mpuClient;
    private TransferManager transferManager;
    private GcpTransformerSupplier transformerSupplier = new GcpTransformerSupplier();
    private CloseableHttpClient ownedHttpClient;

    public Builder() {
      providerId(GcpConstants.PROVIDER_ID);
    }

    @Override
    public Builder self() {
      return this;
    }

    public Builder withStorage(Storage storage) {
      this.storage = storage;
      return this;
    }

    public Builder withMultipartUploadClient(MultipartUploadClient mpuClient) {
      this.mpuClient = mpuClient;
      return this;
    }

    public Builder withTransferManager(TransferManager transferManager) {
      this.transferManager = transferManager;
      return this;
    }

    public Builder withTransformerSupplier(GcpTransformerSupplier transformerSupplier) {
      this.transformerSupplier = transformerSupplier;
      return this;
    }

    /**
     * Copies all configuration from another BlobStoreBuilder using reflection. This automatically
     * handles all fields without needing manual updates when new configs are added.
     *
     * @param source The source builder to copy from
     * @return An instance of self
     */
    public Builder copyFrom(BlobStoreBuilder<?> source) {
      try {
        // Find all "with*" methods in this builder
        Method[] methods = BlobStoreBuilder.class.getDeclaredMethods();

        for (Method method : methods) {
          String methodName = method.getName();

          // Look for "with*" setter methods
          if (methodName.startsWith("with") && method.getParameterCount() == 1) {
            // Extract property name (e.g., "withBucket" -> "Bucket")
            String propertyName = methodName.substring(4);

            // Try to find corresponding getter (e.g., "getBucket")
            String getterName = "get" + propertyName;

            try {
              Method getter = BlobStoreBuilder.class.getMethod(getterName);
              Object value = getter.invoke(source);

              // Only copy non-null values
              if (value != null) {
                method.invoke(this, value);
              }
            } catch (NoSuchMethodException e) {
              // Getter doesn't exist, skip this property
            }
          }
        }
      } catch (Exception e) {
        throw new RuntimeException("Failed to copy builder configuration", e);
      }
      return this;
    }

    /** Normalizes endpoint to ensure it ends with "/" */
    private static String normalizeEndpoint(URI endpoint) {
      if (endpoint == null) {
        return null;
      }
      String endpointStr = endpoint.toString();
      if (!endpointStr.endsWith("/")) {
        endpointStr = endpointStr + "/";
      }
      return endpointStr;
    }

    /**
     * Determines whether the caller has configured any HTTP-transport option that requires us to
     * override the GCS SDK's default transport. When this returns {@code false}, the SDK's own
     * default transport (and its default connection pool) is used.
     */
    private static boolean shouldConfigureHttpClient(Builder builder) {
      return builder.getProxyEndpoint() != null
          || builder.getMaxConnections() != null
          || builder.getConnectionAcquisitionTimeout() != null
          || builder.getSocketTimeout() != null
          || builder.getIdleConnectionTimeout() != null;
    }

    /** Creates HttpTransportOptions with ApacheHttpTransport */
    private static HttpTransportOptions buildTransportOptions(Builder builder) {
      if (builder.ownedHttpClient == null) {
        builder.ownedHttpClient = buildHttpClient(builder);
      }
      ApacheHttpTransport transport = new ApacheHttpTransport(builder.ownedHttpClient);
      return HttpTransportOptions.newBuilder().setHttpTransportFactory(() -> transport).build();
    }

    /** Helper function for generating the Storage client */
    private static Storage buildStorage(Builder builder) {
      return buildStorageOptions(builder).getService();
    }

    /**
     * Builds the {@link StorageOptions} for the main storage client, selecting the gRPC or
     * HTTP/JSON transport based on {@link BlobStoreBuilder#getGrpcEnabled()}. Package-private so
     * unit tests can assert transport selection without resolving credentials or opening a client.
     */
    static StorageOptions buildStorageOptions(Builder builder) {
      if (Boolean.TRUE.equals(builder.getGrpcEnabled())) {
        return buildGrpcStorageOptions(builder);
      }
      return buildHttpStorageOptions(builder);
    }

    /**
     * Builds a dedicated HTTP/JSON {@link Storage} client. Used to back operations the gRPC
     * transport does not implement (signed URLs and batch/collection delete) when the gRPC
     * transport is selected for the main client.
     */
    private static Storage buildHttpStorage(Builder builder) {
      return buildHttpStorageOptions(builder).getService();
    }

    /**
     * Returns the HTTP transport options for an HTTP/JSON or XML-API client, or {@code null} when
     * neither connection settings nor metrics require overriding the SDK's default transport.
     * With metrics enabled, every transport the client creates records each request it sends.
     */
    private static HttpTransportOptions httpTransportOptions(Builder builder) {
      ClientMetrics metrics = builder.getOrCreateClientMetrics();
      if (!shouldConfigureHttpClient(builder) && !metrics.isEnabled()) {
        return null;
      }
      HttpTransportOptions base =
          shouldConfigureHttpClient(builder)
              ? buildTransportOptions(builder)
              : HttpTransportOptions.newBuilder().build();
      if (!metrics.isEnabled()) {
        return base;
      }
      return base.toBuilder()
          .setHttpTransportFactory(
              GcpRequestMetricsHttpTransport.wrap(
                  base.getHttpTransportFactory(), metrics, GcsRequestNames::describe))
          .build();
    }

    /** Builds HTTP/JSON transport StorageOptions for the main storage client. */
    private static StorageOptions buildHttpStorageOptions(Builder builder) {
      StorageOptions.Builder storageOptionsBuilder = StorageOptions.newBuilder();
      HttpTransportOptions transportOptions = httpTransportOptions(builder);
      if (transportOptions != null) {
        storageOptionsBuilder.setTransportOptions(transportOptions);
      }
      applyCommonStorageOptions(builder, storageOptionsBuilder);
      return storageOptionsBuilder.build();
    }

    /**
     * Builds gRPC transport StorageOptions for the main storage client. The Apache-HTTP connection
     * knobs (proxy endpoint, max connections, socket timeout, idle-connection timeout) configure
     * the HTTP/JSON transport only and do not apply to the gRPC channel, so they are intentionally
     * not wired here; see {@link BlobStoreBuilder#withGrpcEnabled(Boolean)}.
     */
    private static StorageOptions buildGrpcStorageOptions(Builder builder) {
      GrpcStorageOptions.Builder storageOptionsBuilder = StorageOptions.grpc();
      applyCommonStorageOptions(builder, storageOptionsBuilder);
      return storageOptionsBuilder.build();
    }

    /** Applies endpoint, credentials, and retry settings shared by both transports. */
    private static void applyCommonStorageOptions(
        Builder builder, StorageOptions.Builder storageOptionsBuilder) {
      String endpoint = normalizeEndpoint(builder.getEndpoint());
      if (endpoint != null) {
        storageOptionsBuilder.setHost(endpoint);
      }

      if (builder.getCredentialsOverrider() != null) {
        Credentials credentials =
            GcpCredentialsProvider.getCredentials(builder.getCredentialsOverrider());
        storageOptionsBuilder.setCredentials(credentials);
      }

      if (builder.getRetryConfig() != null) {
        GcpTransformer transformer = builder.transformerSupplier.get(builder.getBucket());
        storageOptionsBuilder.setRetrySettings(
            transformer.toGcpRetrySettings(builder.getRetryConfig()));
      }
    }

    /**
     * Helper function for generating the MultipartUpload client. This client always uses the
     * HTTP/JSON transport because {@link MultipartUploadSettings} is constructed from {@link
     * HttpStorageOptions} in this SDK version; the multipart XML API has no gRPC transport, so the
     * {@link BlobStoreBuilder#withGrpcEnabled(Boolean)} toggle does not affect it.
     */
    private static MultipartUploadClient buildMultipartUploadClient(Builder builder) {
      HttpStorageOptions.Builder storageOptionsBuilder = HttpStorageOptions.http();
      HttpTransportOptions transportOptions = httpTransportOptions(builder);
      if (transportOptions != null) {
        storageOptionsBuilder.setTransportOptions(transportOptions);
      }

      String endpoint = normalizeEndpoint(builder.getEndpoint());
      if (endpoint != null) {
        storageOptionsBuilder.setHost(endpoint);
      }

      if (builder.getCredentialsOverrider() != null) {
        Credentials credentials =
            GcpCredentialsProvider.getCredentials(builder.getCredentialsOverrider());
        storageOptionsBuilder.setCredentials(credentials);
      }

      if (builder.getRetryConfig() != null) {
        GcpTransformer transformer = builder.transformerSupplier.get(builder.getBucket());
        storageOptionsBuilder.setRetrySettings(
            transformer.toGcpRetrySettings(builder.getRetryConfig()));
      }

      if (builder.getQuotaProjectId() != null) {
        storageOptionsBuilder.setQuotaProjectId(builder.getQuotaProjectId());
      }

      return MultipartUploadClient.create(
          MultipartUploadSettings.of(storageOptionsBuilder.build()));
    }

    /**
     * Helper function for generating the TransferManager, which is used for parallelized
     * directory upload and download operations. It reuses the {@link StorageOptions} of the
     * provided {@link Storage} client so that transport, credentials, endpoint, and retry
     * settings are consistent between single-object and directory operations. Returns {@code
     * null} if the provided {@link Storage} does not expose {@link StorageOptions} (for
     * example, a test mock without stubbing); in that case directory operations will not be
     * supported unless a {@link TransferManager} is supplied explicitly via {@link
     * #withTransferManager(TransferManager)}.
     */
    private static TransferManager buildTransferManager(Builder builder, Storage storage) {
      StorageOptions options = storage.getOptions();
      if (options == null) {
        return null;
      }
      return buildTransferManagerConfig(builder, options).getService();
    }

    static TransferManagerConfig buildTransferManagerConfig(
        Builder builder, StorageOptions options) {
      TransferManagerConfig.Builder configBuilder =
          TransferManagerConfig.newBuilder().setStorageOptions(options);

      // Map transferManagerThreadPoolSize -> setMaxWorkers.
      // Unset, GCS defaults maxWorkers to 2 x availableProcessors. When raising this for
      // directory-heavy workloads, also raise withMaxConnections (see buildHttpClient): extra
      // workers only help if the single-route Apache connection pool can serve them concurrently.
      if (builder.getTransferManagerThreadPoolSize() != null) {
        configBuilder.setMaxWorkers(builder.getTransferManagerThreadPoolSize());
      }

      // Map partBufferSize -> setPerWorkerBufferSize. GCP API takes int, so guard against overflow.
      if (builder.getPartBufferSize() != null) {
        long partBufferSize = builder.getPartBufferSize();
        if (partBufferSize <= 0 || partBufferSize > Integer.MAX_VALUE) {
          throw new IllegalArgumentException(
              "partBufferSize must be a positive value not exceeding Integer.MAX_VALUE bytes,"
                  + " got: "
                  + partBufferSize);
        }
        configBuilder.setPerWorkerBufferSize((int) partBufferSize);
      }

      // Map parallelDownloadsEnabled -> setAllowDivideAndConquerDownload.
      // multicloudj defaults this to TRUE; the underlying GCS SDK defaults to FALSE.
      configBuilder.setAllowDivideAndConquerDownload(
          Objects.requireNonNullElse(builder.getParallelDownloadsEnabled(), Boolean.TRUE));

      // Map parallelUploadsEnabled -> setAllowParallelCompositeUpload.
      // Known limitation: parallel composite upload builds each part from the destination
      // BlobInfo, so parts inherit the retention and holds set by a directory upload with object
      // lock. GCS then rejects deleting those parts during cleanup, leaving them behind and
      // reporting the file as failed even though the composed object was created. The
      // TransferManager API offers no way to strip these fields from parts
      // (https://github.com/googleapis/google-cloud-java/issues/14892).
      if (builder.getParallelUploadsEnabled() != null) {
        configBuilder.setAllowParallelCompositeUpload(builder.getParallelUploadsEnabled());
      }

      // The GCS default names parallel composite upload parts at the bucket root, outside the
      // destination key. Naming them after the destination object keeps part creation, compose
      // and cleanup within any credential scope that covers the destination key's prefix.
      configBuilder.setParallelCompositeUploadPartNamingStrategy(
          PartNamingStrategy.useObjectNameAsPrefix());

      return configBuilder.build();
    }

    private static CloseableHttpClient buildHttpClient(Builder builder) {
      HttpClientBuilder httpClientBuilder = ApacheHttpTransport.newDefaultHttpClientBuilder();
      httpClientBuilder.setDefaultRequestConfig(buildRequestConfig(builder));
      if (builder.getConnectionAcquisitionTimeout() != null) {
        int timeoutMillis = Math.toIntExact(builder.getConnectionAcquisitionTimeout().toMillis());
        // Google supplies request-specific configs, so set the active request context.
        httpClientBuilder.addInterceptorLast(
            (HttpRequestInterceptor) (request, context) -> {
              HttpClientContext clientContext = HttpClientContext.adapt(context);
              clientContext.setRequestConfig(
                  RequestConfig.copy(clientContext.getRequestConfig())
                      .setConnectionRequestTimeout(timeoutMillis)
                      .build());
            });
      }
      // Performance note (directory / many-small-object workloads): GCS traffic all targets a
      // single host, so it maps to one Apache HTTP route whose default per-route connection cap
      // is 20. The TransferManager used for directory operations spawns 2 x availableProcessors
      // workers, which on multi-core hosts exceeds that cap and leaves workers blocked waiting for
      // a connection. For such workloads, raise this via withMaxConnections (which sets both
      // maxConnTotal and maxConnPerRoute below) together with withTransferManagerThreadPoolSize;
      // in a controlled benchmark this roughly tripled small-file directory throughput. The knob is
      // left unset by default so single-object callers keep the lean default connection footprint.
      if (builder.getMaxConnections() != null) {
        int maxConns = builder.getMaxConnections();
        httpClientBuilder.setMaxConnTotal(maxConns);
        httpClientBuilder.setMaxConnPerRoute(maxConns);
      }
      if (builder.getIdleConnectionTimeout() != null) {
        httpClientBuilder.evictIdleConnections(
            builder.getIdleConnectionTimeout().toMillis(), TimeUnit.MILLISECONDS);
      }
      return httpClientBuilder.build();
    }

    private static RequestConfig buildRequestConfig(Builder builder) {
      RequestConfig.Builder requestConfigBuilder = RequestConfig.custom();
      if (builder.getSocketTimeout() != null) {
        requestConfigBuilder.setSocketTimeout((int) builder.getSocketTimeout().toMillis());
      }
      if (builder.getProxyEndpoint() != null) {
        HttpHost proxyHost =
            new HttpHost(
                builder.getProxyEndpoint().getHost(),
                builder.getProxyEndpoint().getPort(),
                builder.getProxyEndpoint().getScheme());
        requestConfigBuilder.setProxy(proxyHost);
      }
      return requestConfigBuilder.build();
    }

    @Override
    public GcpBlobStore build() {
      ownedHttpClient = null;
      Storage storage = this.storage;
      MultipartUploadClient mpuClient = this.mpuClient;
      TransferManager transferManager = this.transferManager;
      if (storage == null) {
        storage = buildStorage(this);
      }
      // Operations the gRPC transport does not implement (signed URLs, batch/collection delete)
      // run on an HTTP/JSON client. When gRPC is not enabled the main client already uses
      // HTTP/JSON, so reuse it instead of opening a second client.
      Storage httpStorage =
          Boolean.TRUE.equals(getGrpcEnabled()) ? buildHttpStorage(this) : storage;
      if (mpuClient == null) {
        mpuClient = buildMultipartUploadClient(this);
      }
      if (transferManager == null) {
        transferManager = buildTransferManager(this, storage);
      }
      return new GcpBlobStore(this, storage, httpStorage, mpuClient, transferManager);
    }
  }
}
