package com.salesforce.multicloudj.blob;

import com.salesforce.multicloudj.blob.async.client.AsyncBucketClient;
import com.salesforce.multicloudj.blob.client.BucketClient;
import com.salesforce.multicloudj.blob.driver.BlobIdentifier;
import com.salesforce.multicloudj.blob.driver.BlobInfo;
import com.salesforce.multicloudj.blob.driver.BlobMetadata;
import com.salesforce.multicloudj.blob.driver.CopyRequest;
import com.salesforce.multicloudj.blob.driver.CopyResponse;
import com.salesforce.multicloudj.blob.driver.DirectoryDownloadRequest;
import com.salesforce.multicloudj.blob.driver.DirectoryDownloadResponse;
import com.salesforce.multicloudj.blob.driver.DirectoryUploadRequest;
import com.salesforce.multicloudj.blob.driver.DirectoryUploadResponse;
import com.salesforce.multicloudj.blob.driver.DownloadRequest;
import com.salesforce.multicloudj.blob.driver.DownloadResponse;
import com.salesforce.multicloudj.blob.driver.ListBlobsRequest;
import com.salesforce.multicloudj.blob.driver.MultipartPart;
import com.salesforce.multicloudj.blob.driver.MultipartUpload;
import com.salesforce.multicloudj.blob.driver.MultipartUploadRequest;
import com.salesforce.multicloudj.blob.driver.MultipartUploadResponse;
import com.salesforce.multicloudj.blob.driver.ObjectLockConfiguration;
import com.salesforce.multicloudj.blob.driver.PresignedOperation;
import com.salesforce.multicloudj.blob.driver.PresignedUrlRequest;
import com.salesforce.multicloudj.blob.driver.PresignedUrlResponse;
import com.salesforce.multicloudj.blob.driver.RetentionMode;
import com.salesforce.multicloudj.blob.driver.UploadPartResponse;
import com.salesforce.multicloudj.blob.driver.UploadRequest;
import com.salesforce.multicloudj.blob.driver.UploadResponse;
import com.salesforce.multicloudj.common.exceptions.ArchiveInfo;
import com.salesforce.multicloudj.common.exceptions.ResourceNotFoundException;
import com.salesforce.multicloudj.common.observability.OperationContext;
import com.salesforce.multicloudj.examples.AppConfig;
import com.salesforce.multicloudj.sts.model.CredentialsOverrider;
import com.salesforce.multicloudj.sts.model.CredentialsType;
import com.salesforce.multicloudj.sts.model.StsCredentials;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.FileNotFoundException;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URI;
import java.net.URL;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class Main {
  /**
   * Uploads content to a specified provider using the given bucket client.
   */
  public static void upload() {
    // Get the provider for the storage service
    String provider = getProvider();

    // Create a BucketClient instance based on the provider
    BucketClient client = getBucketClient(provider);

    // Get the input stream for the file to be uploaded
    InputStream content = getInputStream();

    // Build the UploadRequest with the necessary details
    UploadRequest uploadRequest =
        new UploadRequest.Builder()
            .withKey("bucket-path/chameleon.jpg")
            .withMetadata(Map.of("key1", "val1"))
            .withTags(Map.of("tagKey1", "tagVal1"))
            .build();

    // Upload the file to the storage service and store the response
    UploadResponse response = client.upload(uploadRequest, content);

    // Log the upload response
    getLogger().info("received upload response {}", response);
  }

  /**
   * Uploads an object while attaching an {@link OperationContext} that carries a service ID and
   * tenant ID. The SDK stamps these identifiers onto the stored object's metadata (under the
   * {@code sdk-logging-service-id} and {@code sdk-logging-tenant-id} keys) so that cloud audit
   * logs (e.g. object access logs) can be traced back to the calling
   * service and tenant.
   *
   * <p>The {@code correlationId} is optional; when supplied it is echoed back on the {@link
   * UploadResponse} so the caller can correlate this request across its own logs and traces. The
   * {@code serviceId} and {@code tenantId} are supplied by the caller and are never auto-generated.
   */
  public static void uploadWithServiceAndTenantId() {
    BucketClient client = getBucketClient(getProvider());
    InputStream content = getInputStream();

    // Build the per-call observability context. All three ids are optional and never
    // auto-generated; set whichever ones you have. serviceId / tenantId identify who is making the
    // call; correlationId ties this request together across the caller's own logs and traces and
    // is the only id echoed back on the response.
    //
    // correlationIdKey is optional too. Supplying it renames the correlation id on all three
    // surfaces at once - object metadata, the SLF4J MDC entry, and the OpenTelemetry span
    // attribute - so the SDK lines up with an existing convention. Left unset, the SDK uses
    // "sdk-logging-correlation-id" for metadata and "correlation_id" for MDC and the span.
    OperationContext operationContext =
        OperationContext.builder()
            .serviceId("my-service")
            .tenantId("tenant-1234")
            .correlationId("request-abc-987")
            // .correlationIdKey("x-request-id")
            .build();

    // Attach the context to the upload request via withOperationContext(...).
    UploadRequest uploadRequest =
        new UploadRequest.Builder()
            .withKey("bucket-path/audited-object.jpg")
            .withOperationContext(operationContext)
            .build();

    UploadResponse response = client.upload(uploadRequest, content);

    // The stored object now carries sdk-logging-service-id=my-service,
    // sdk-logging-tenant-id=tenant-1234 and sdk-logging-correlation-id=request-abc-987
    // in its object metadata.
    getLogger().info("received upload response {}", response);
    getLogger().info("correlation id echoed back: {}", response.getCorrelationId());

    // Read the object back to demonstrate that the service id, tenant id and correlation id were
    // stamped onto its metadata. serviceId / tenantId are not echoed on the response (the caller
    // supplied them), so the object metadata is where their effect is observable.
    BlobMetadata metadata = client.getMetadata("bucket-path/audited-object.jpg", null);
    getLogger().info("stamped object metadata: {}", metadata.getMetadata());
    // -> {sdk-logging-service-id=my-service, sdk-logging-tenant-id=tenant-1234,
    //     sdk-logging-correlation-id=request-abc-987}
  }

  /**
   * ASYNC counterpart of {@link #uploadWithServiceAndTenantId()}. Threads a single {@link
   * OperationContext} (serviceId / tenantId / correlationId) through the context-aware {@link
   * AsyncBucketClient} APIs and blocks on each {@link CompletableFuture} so the demo runs
   * sequentially and every SDK observability log line carries the same correlation_id / tenant_id /
   * service_id MDC fields.
   *
   * <p>Exercised APIs: {@code upload(UploadRequest, byte[])}, {@code getMetadata(key, null, ctx)},
   * {@code getTags(key, ctx)}, the multipart lifecycle ({@code initiateMultipartUpload} →
   * {@code uploadMultipartPart} → {@code listMultipartUpload} → {@code completeMultipartUpload}),
   * and both {@code delete(...)} overloads.
   */
  public static void asyncUploadWithServiceAndTenantId() {
    AsyncBucketClient client = getAsyncBucketClient(getProvider());

    OperationContext operationContext =
        OperationContext.builder()
            .serviceId("my-service")
            .tenantId("tenant-1234")
            .correlationId("request-abc-987") // optional; echoed back on the response
            .build();

    long stamp = System.currentTimeMillis();
    String simpleKey = "async-audited-object-" + stamp;
    String multipartKey = "async-multipart-audited-object-" + stamp;

    try {
      // 1. Single-shot upload with the context attached to the UploadRequest.
      UploadRequest uploadRequest =
          new UploadRequest.Builder()
              .withKey(simpleKey)
              .withTags(Map.of("tagKey1", "tagVal1"))
              .withOperationContext(operationContext)
              .build();
      UploadResponse uploadResponse =
          client.upload(uploadRequest, "async upload content".getBytes()).join();
      getLogger().info("async upload response: {}", uploadResponse);
      getLogger().info("correlation id echoed back: {}", uploadResponse.getCorrelationId());

      // 2. getMetadata(key, versionId, ctx) — read back the stamped identifiers.
      BlobMetadata metadata = client.getMetadata(simpleKey, null, operationContext).join();
      getLogger().info("stamped object metadata: {}", metadata.getMetadata());
      // -> {sdk-logging-service-id=my-service, sdk-logging-tenant-id=tenant-1234,
      //     sdk-logging-correlation-id=request-abc-987}

      // 3. getTags(key, ctx).
      Map<String, String> tags = client.getTags(simpleKey, operationContext).join();
      getLogger().info("blob tags: {}", tags);

      // 4. Multipart lifecycle, context on initiate + each explicit-context call.
      MultipartUploadRequest mpuRequest =
          new MultipartUploadRequest.Builder()
              .withKey(multipartKey)
              .withOperationContext(operationContext)
              .build();
      MultipartUpload mpu = client.initiateMultipartUpload(mpuRequest).join();
      getLogger().info("initiated multipart upload: {}", mpu.getId());

      byte[] partContent = "multipart async content".getBytes();
      MultipartPart part = new MultipartPart(1, partContent);
      UploadPartResponse partResponse =
          client.uploadMultipartPart(mpu, part, operationContext).join();
      getLogger().info("uploaded part: {}", partResponse.getPartNumber());

      List<UploadPartResponse> listedParts =
          client.listMultipartUpload(mpu, operationContext).join();
      getLogger().info("listed {} multipart part(s)", listedParts.size());

      MultipartUploadResponse mpuResponse =
          client.completeMultipartUpload(mpu, List.of(partResponse), operationContext).join();
      getLogger().info("completed multipart upload, etag: {}", mpuResponse.getEtag());

      // 5. getMetadata on the completed multipart object to confirm stamped identifiers.
      BlobMetadata mpuMetadata = client.getMetadata(multipartKey, null, operationContext).join();
      getLogger().info("stamped multipart object metadata: {}", mpuMetadata.getMetadata());

      // 6. delete(key, versionId, ctx) and delete(Collection<BlobIdentifier>, ctx).
      client.delete(simpleKey, null, operationContext).join();
      client
          .delete(List.of(new BlobIdentifier(multipartKey, null)), operationContext)
          .join();
      getLogger().info("deleted async validation objects");
    } catch (Exception e) {
      getLogger().error("async validation failed", e);
      throw new RuntimeException(e);
    }
  }

  /**
   * Downloads a blob from a specified bucket using the provided key.
   */
  public static void downloadBlob() throws FileNotFoundException {
    // Create a DownloadRequest object with the specified object key
    DownloadRequest downloadRequest =
        new DownloadRequest.Builder()
            .withKey("objectKey-to-download")
            .withVersionId("version-1")
            .build();

    // Get a BucketClient object using the provided provider method
    BucketClient client = getBucketClient(getProvider());

    // Create an OutputStream to write the downloaded content to a file
    OutputStream content = new FileOutputStream("exampleFile.txt");

    // Download the blob using the client, download request, and output stream
    DownloadResponse response = client.download(downloadRequest, content);

    // Log a message indicating that the download is complete
    getLogger().info("download complete");
    getLogger().info("The downloaded file has a name of {}", response.getKey());
    getLogger().info("The file has an etag of {}", response.getMetadata().getETag());
    getLogger().info("The file has a versionId of {}", response.getMetadata().getVersionId());
    getLogger().info("The file has metadata of {}", response.getMetadata().getMetadata());
    getLogger().info("The file was last modified at {}", response.getMetadata().getLastModified());
    getLogger().info("The file is {} bytes", response.getMetadata().getObjectSize());
  }

  /**
   * Demonstrates the full checkArchived workflow: upload a blob, delete it (creating a
   * delete marker), then download with checkArchived=true to detect the archive and
   * recover the content using the returned versionId.
   */
  public static void downloadArchivedBlob() {
    BucketClient client = getBucketClient(getProvider());
    String key = "check-archived-example/test-blob";

    // 1. Upload a blob
    byte[] originalContent = "Hello, archived world!".getBytes();
    UploadRequest uploadRequest =
        new UploadRequest.Builder().withKey(key).withContentLength(originalContent.length).build();
    UploadResponse uploadResponse =
        client.upload(uploadRequest, new ByteArrayInputStream(originalContent));
    getLogger().info("Uploaded blob: key={}, versionId={}", key, uploadResponse.getVersionId());

    // 2. Delete the blob (creates a delete marker on versioned buckets)
    client.delete(key, null);
    getLogger().info("Deleted blob: {}", key);

    // 3. Attempt download with checkArchived=true
    ByteArrayOutputStream content = new ByteArrayOutputStream();
    try {
      DownloadRequest request =
          new DownloadRequest.Builder()
              .withKey(key)
              .withCheckArchived(true)
              .build();
      client.download(request, content);
    } catch (ResourceNotFoundException e) {
      ArchiveInfo archiveInfo = e.getArchiveInfo();
      if (archiveInfo == null || !archiveInfo.isArchived()) {
        getLogger().info("Object truly does not exist: {}", key);
        return;
      }

      getLogger().info("Object is archived. versionId={}", archiveInfo.getVersionId());

      // 4. Recover the archived version by downloading with the versionId
      ByteArrayOutputStream recovered = new ByteArrayOutputStream();
      DownloadRequest recoverRequest =
          new DownloadRequest.Builder()
              .withKey(key)
              .withVersionId(archiveInfo.getVersionId())
              .build();
      DownloadResponse response = client.download(recoverRequest, recovered);
      getLogger().info("Recovered archived blob: {} ({} bytes)",
          response.getKey(), recovered.size());
    }
  }

  /**
   * Deletes a single Blob from substrate-specific Blob storage by key Object name of the Blob
   */
  public static void deleteBlob() {
    // Get the BucketClient instance using the provided getBucketClient() method
    BucketClient client = getBucketClient(getProvider());

    // Delete the blob with the key "key-to-be-deleted"
    client.delete("key-to-be-deleted", "version-1");
  }

  /**
   * Deletes a collection of Blobs from a substrate-specific Blob storage specified by a list of
   * keys/versions
   */
  public static void deleteManyBlobs() {
    BucketClient bucketClient = getBucketClient(getProvider());
    // Assume we have a list of keys/versionIds to delete
    // Note: You only need to specify a versionId if you're wanting to delete a specific version
    Collection<BlobIdentifier> blobsToDelete =
        Arrays.asList(
            new BlobIdentifier("key1", null),
            new BlobIdentifier("key2", "version2"),
            new BlobIdentifier("key3", "version3"));
    // Delete the blobs from the bucket
    bucketClient.delete(blobsToDelete);
    getLogger().info("Blobs deleted successfully.");
  }

  /**
   * Copies a Blob from one bucket to other bucket
   */
  public static void copyFromBucketToBucket() {
    BucketClient bucketClient = getBucketClient(getProvider());

    CopyRequest copyRequest =
        CopyRequest.builder()
            .srcKey("src-key")
            .srcVersionId("version-1")
            .destBucket(AppConfig.get("blob.copy.dest.bucket"))
            .destKey("dest-key")
            .build();

    // Receive a CopyResponse of the copied Blob
    CopyResponse copyResponse = bucketClient.copy(copyRequest);

    getLogger().info("copied blob has a key of {}", copyResponse.getKey());
    getLogger().info("copied blob has a versionId of {}", copyResponse.getVersionId());
    getLogger().info("copied blob has an etag of {}", copyResponse.getETag());
    getLogger()
        .info("copied blob has a lastModified timestamp of {}", copyResponse.getLastModified());
  }

  public static void generatePresignedUrl() {
    // Get the BucketClient instance using the getBucketClient() method
    BucketClient client = getBucketClient(getProvider());

    // Create a PresignedUrlRequest builder
    PresignedUrlRequest requestBuilder =
        PresignedUrlRequest.builder()

            // Set the key/name of the blob to access
            .key("blob-key")

            // Set the type of operation to be performed on the presigned URL
            .type(PresignedOperation.UPLOAD)

            // Set the metadata for the presigned URL
            .metadata(Map.of("key1", "val1"))

            // Set the duration for which the presigned URL will be valid
            .duration(Duration.ofMinutes(1))

            // Set the tags for the presigned URL
            .tags(Map.of("tagKey1", "tagVal1"))

            // Build the PresignedUrlRequest instance
            .build();

    // Generate the presigned URL using the BucketClient instance
    URL presignedUrl = client.generatePresignedUrl(requestBuilder);

    getLogger().info("Presigned URL: {}", presignedUrl.toString());
  }

  /**
   * Presigns an upload URL that binds tags, including the reserved {@code expiration-days} tag, into
   * the signature. The uploader must send every returned signed header verbatim, otherwise the
   * upload is rejected. The expiration is measured from the time the URL is generated.
   */
  public static void presignUploadWithTags() {
    BucketClient client = getBucketClient(getProvider());

    PresignedUrlResponse response =
        client.presign(
            PresignedUrlRequest.builder()
                .type(PresignedOperation.UPLOAD)
                .key("blob-key")
                .duration(Duration.ofMinutes(15))
                .tags(Map.of("env", "prod", "expiration-days", "30"))
                .build());

    // Hand both the URL and the signed headers to the uploader.
    getLogger().info("Presigned URL: {}", response.getUrl());
    response.getSignedHeaders()
        .forEach((name, value) -> getLogger().info("Signed header: {}: {}", name, value));
  }

  /**
   * Presigns upload and download URLs from a client that holds only short-lived session
   * credentials, then uses them with a plain HTTP client, the way a caller without cloud
   * credentials would.
   *
   * <p>The session identity needs three things: permission to sign as itself (through the cloud's
   * remote signing API when the credentials carry no private key), the signing API enabled for its
   * project, and write/read access to the bucket. Signing does not check bucket access; the cloud
   * checks it when the URL is used.
   *
   * <p>Throws on any failure so {@code main} can report a clear pass or fail.
   */
  public static void presignWithSessionCredentials() throws Exception {
    String provider = getProvider();

    CredentialsOverrider overrider =
        new CredentialsOverrider.Builder(CredentialsType.SESSION)
            .withSessionCredentials(getSessionCredentials())
            .build();
    String key = "bucket-path/presigned-session.txt";
    byte[] content = "Uploaded through a presigned URL".getBytes(StandardCharsets.UTF_8);

    try (BucketClient client = getBucketClient(provider, overrider)) {
      PresignedUrlResponse upload =
          client.presign(
              PresignedUrlRequest.builder()
                  .type(PresignedOperation.UPLOAD)
                  .key(key)
                  .contentType("text/plain")
                  .duration(Duration.ofMinutes(5))
                  .build());

      // The URL is only valid if the uploader sends exactly the headers that were signed.
      // java.net.http rejects headers it manages itself (such as Host and Content-Length); it
      // sends those with the same values the signer saw.
      HttpRequest.Builder put =
          HttpRequest.newBuilder(URI.create(upload.getUrl().toString()))
              .PUT(HttpRequest.BodyPublishers.ofByteArray(content));
      upload.getSignedHeaders().forEach((name, value) -> {
        if (!RESTRICTED_HTTP_HEADERS.contains(name.toLowerCase(Locale.ROOT))) {
          put.header(name, value);
        }
      });

      try {
        HttpClient http = HttpClient.newHttpClient();
        HttpResponse<String> putResponse =
            http.send(put.build(), HttpResponse.BodyHandlers.ofString());
        if (putResponse.statusCode() / 100 != 2) {
          throw new IllegalStateException(
              "Presigned upload failed: " + putResponse.statusCode() + " " + putResponse.body());
        }

        URL download =
            client.generatePresignedUrl(
                PresignedUrlRequest.builder()
                    .type(PresignedOperation.DOWNLOAD)
                    .key(key)
                    .duration(Duration.ofMinutes(5))
                    .build());
        HttpResponse<byte[]> getResponse =
            http.send(
                HttpRequest.newBuilder(URI.create(download.toString())).GET().build(),
                HttpResponse.BodyHandlers.ofByteArray());
        if (getResponse.statusCode() != 200 || !Arrays.equals(content, getResponse.body())) {
          throw new IllegalStateException(
              "Presigned download failed or returned different content: "
                  + getResponse.statusCode());
        }
        getLogger().info("Uploaded and downloaded {} through presigned URLs", key);
      } finally {
        try {
          client.delete(key, null);
        } catch (RuntimeException e) {
          getLogger().warn("Failed to delete {}: {}", key, e.getMessage());
        }
      }
    }
  }

  private static final Set<String> RESTRICTED_HTTP_HEADERS =
      Set.of("host", "content-length", "connection", "expect", "upgrade");

  /**
   * Retrieves the metadata for the specified object for which to retrieve the metadata t
   */
  public static void getMetadataForBlob() {
    // Get the BucketClient instance using the getBucketClient method
    BucketClient bucketClient = getBucketClient(getProvider());

    // reference to the blob key
    var blobKey = "blob-key";
    var blobVersion = "version-1";

    // Use the BucketClient instance to get the metadata for the specified blob key
    BlobMetadata metadata = bucketClient.getMetadata(blobKey, blobVersion);

    getLogger().info("blob metadata is {}", metadata);
  }

  /**
   * Retrieves the list of Blob in the bucket and returns an iterator of @{BlobInfo}
   */
  public static void getBlobListInBucket() {
    // Get the BucketClient instance using the getBucketClient method
    BucketClient bucketClient = getBucketClient(getProvider());

    // Create a ListBlobsRequest to list blobs with a prefix
    ListBlobsRequest request = new ListBlobsRequest.Builder().withPrefix("folder/").build();

    // Iterate through the blob list using the bucket client and request
    Iterator<BlobInfo> blobIterator = bucketClient.list(request);

    // Process each blob in the list
    while (blobIterator.hasNext()) {
      BlobInfo blobInfo = blobIterator.next();
      getLogger().info("Blob key: {}", blobInfo.getKey());
      getLogger().info("Blob size: {}", blobInfo.getObjectSize());
    }
  }

  /**
   * Initiates a multipartUpload for a Blob
   */
  public static void multipartUpload() throws IOException {
    // Get the BucketClient instance
    BucketClient bucketClient = getBucketClient(getProvider());

    // Create a request with the required parameters
    MultipartUploadRequest request = createMultipartUploadRequest();

    // Upload the file in multiple parts
    MultipartUpload response = uploadFileInParts(bucketClient, request);

    // Print the uploaded file's information
    getLogger().info("Uploaded file info:");
    getLogger().info("Object ID: {}", response.getKey());
    getLogger().info("Object Location: {}", response.getBucket());
  }

  /**
   * Demonstrates a full multipart upload lifecycle: initiate, upload parts, complete.
   */
  public static void fullMultipartUploadExample() {
    BucketClient bucketClient = getBucketClient(getProvider());
    String key = "multipart-example-" + System.currentTimeMillis();

    getLogger().info("Starting full multipart upload example for key: {}", key);

    // 1. Initiate
    MultipartUploadRequest request =
        new MultipartUploadRequest.Builder()
            .withKey(key)
            .withMetadata(Map.of("type", "multipart-example"))
            .build();

    MultipartUpload upload = bucketClient.initiateMultipartUpload(request);
    getLogger().info("Initiated multipart upload: id={}", upload.getId());

    try {
      List<UploadPartResponse> partResponses = new ArrayList<>();

      // 2. Upload Parts (Example: 2 parts, 5MB each to meet minimum part size requirements for some
      // providers)
      int partSize = 5 * 1024 * 1024; // 5MB
      byte[] partData = new byte[partSize];

      for (int i = 0; i < 2; i++) {
        int partNumber = i + 1;
        // Fill with some data
        Arrays.fill(partData, (byte) ('0' + i));

        MultipartPart part = new MultipartPart(partNumber, partData);

        getLogger().info("Uploading part {} ({} bytes)...", partNumber, partSize);
        UploadPartResponse response = bucketClient.uploadMultipartPart(upload, part);
        partResponses.add(response);
        getLogger().info("Uploaded part {}: etag={}", partNumber, response.getEtag());
      }

      // 3. Complete
      getLogger().info("Completing multipart upload...");
      MultipartUploadResponse response =
          bucketClient.completeMultipartUpload(upload, partResponses);
      getLogger().info("Completed multipart upload. Etag={}", response.getEtag());

    } catch (Exception e) {
      getLogger().error("Multipart upload failed, aborting...", e);
      try {
        bucketClient.abortMultipartUpload(upload);
        getLogger().info("Aborted multipart upload");
      } catch (Exception abortEx) {
        getLogger().error("Failed to abort multipart upload", abortEx);
      }
    }
  }

  /**
   * Initiates a multipart upload while attaching an {@link OperationContext} that carries a service
   * ID and tenant ID. The SDK stamps these identifiers onto the created object's metadata (under the
   * {@code sdk-logging-service-id} and {@code sdk-logging-tenant-id} keys), mirroring the single-shot
   * {@link #uploadWithServiceAndTenantId()} path, so that cloud audit logs can be traced back to the
   * calling service and tenant even for objects assembled from multiple parts.
   *
   * <p>The {@code correlationId} is optional; when supplied it is also stamped onto the object
   * metadata (under {@code sdk-logging-correlation-id}). The {@code serviceId} and {@code tenantId}
   * are supplied by the caller and are never auto-generated.
   */
  public static void multipartUploadWithServiceAndTenantId() {
    BucketClient bucketClient = getBucketClient(getProvider());
    String key = "multipart-audited-object-" + System.currentTimeMillis();

    // Build the per-call observability context. All three ids are optional and never
    // auto-generated; set whichever ones you have. serviceId / tenantId identify who is making the
    // call; correlationId ties this request together across the caller's own logs and traces and
    // is the only id echoed back on the response.
    OperationContext operationContext =
        OperationContext.builder()
            .serviceId("my-service")
            .tenantId("tenant-1234")
            .correlationId("request-abc-987")
            .build();

    // Attach the context to the multipart-upload request via withOperationContext(...). The SDK
    // stamps the ids onto the object at initiate time, so the created object carries them once the
    // upload is completed.
    MultipartUploadRequest request =
        new MultipartUploadRequest.Builder()
            .withKey(key)
            .withOperationContext(operationContext)
            .build();

    MultipartUpload upload = bucketClient.initiateMultipartUpload(request);
    getLogger().info("Initiated multipart upload: id={}", upload.getId());

    try {
      List<UploadPartResponse> partResponses = new ArrayList<>();

      // Upload a single 5MB part to meet the minimum part-size requirement of some providers.
      int partSize = 5 * 1024 * 1024;
      byte[] partData = new byte[partSize];
      Arrays.fill(partData, (byte) '0');

      UploadPartResponse partResponse =
          bucketClient.uploadMultipartPart(upload, new MultipartPart(1, partData));
      partResponses.add(partResponse);

      bucketClient.completeMultipartUpload(upload, partResponses);
      getLogger().info("Completed multipart upload for key: {}", key);

      // Read the object back to demonstrate that the service id, tenant id and correlation id were
      // stamped onto its metadata. serviceId / tenantId identify the caller, so the object metadata
      // is where their effect is observable.
      BlobMetadata metadata = bucketClient.getMetadata(key, null);
      getLogger().info("stamped object metadata: {}", metadata.getMetadata());
      // -> {sdk-logging-service-id=my-service, sdk-logging-tenant-id=tenant-1234,
      //     sdk-logging-correlation-id=request-abc-987}
    } catch (Exception e) {
      getLogger().error("Multipart upload failed, aborting...", e);
      try {
        bucketClient.abortMultipartUpload(upload);
      } catch (Exception abortEx) {
        getLogger().error("Failed to abort multipart upload", abortEx);
      }
    }
  }

  /**
   * This method retrieves all tags associated with a specific blob.
   */
  public static void getTags() {
    // Get the BucketClient instance using the getBucketClient method
    BucketClient client = getBucketClient(getProvider());

    // Retrieve the tags for the blob with the key "blob-key"
    Map<String, String> tags = client.getTags("blob-key");

    // Check if the blob has any tags
    if (tags != null) {
      // If it has tags, log the tags information
      getLogger().info("blob tags are {}", tags);
    } else {
      // If it doesn't have any tags, log a message indicating the same
      getLogger().info("blob does not have any tags");
    }
  }

  /**
   * This method sets tags on a blob. This replaces all existing tags.
   */
  public static void setTags() {
    // Get the BucketClient instance using the getBucketClient method
    BucketClient client = getBucketClient(getProvider());

    // Create a map to store tags
    Map<String, String> tags = new HashMap<>();

    // Add tag1 and its value to the map
    tags.put("tag1", "value1");

    // Add tag2 and its value to the map
    tags.put("tag2", "value2");

    // Set the tags for the specified blob using the client instance
    client.setTags("blob-key", tags);
  }

  /** Runs a live tag-removal check and cleans up its generated object. */
  public static void deleteTags() throws Exception {
    deleteTags(false);
  }

  private static void deleteTags(boolean keepObject) throws Exception {
    String key = "examples/delete-tags/" + UUID.randomUUID() + ".txt";
    byte[] content = "deleteTags live example content".getBytes(StandardCharsets.UTF_8);
    Map<String, String> metadata = Map.of("owner", "sdk-example", "purpose", "keep-metadata");
    Map<String, String> tags = Map.of("team", "sdk", "environment", "example");

    try (BucketClient client = getBucketClient(getProvider())) {
      boolean uploaded = false;
      try {
        getLogger().info("deleteTags live check: provider={}, bucket={}, key={}",
            getProvider(), AppConfig.get("blob.bucket"), key);
        UploadRequest request = new UploadRequest.Builder()
            .withKey(key)
            .withContentLength(content.length)
            .withMetadata(metadata)
            .withTags(tags)
            .withCreateIfAbsent(true)
            .build();
        client.upload(request, content);
        uploaded = true;

        Map<String, String> tagsBefore = client.getTags(key);
        getLogger().info("Before deleteTags: tags={}, metadata={}",
            tagsBefore, client.getMetadata(key, null).getMetadata());
        if (!tags.equals(tagsBefore)) {
          throw new IllegalStateException("Uploaded tags did not match: " + tagsBefore);
        }

        for (int attempt = 1; attempt <= 2; attempt++) {
          client.deleteTags(key);
          Map<String, String> tagsAfter = client.getTags(key);
          BlobMetadata metadataAfter = client.getMetadata(key, null);
          if (!tagsAfter.isEmpty()) {
            throw new IllegalStateException("Tags remained after deleteTags: " + tagsAfter);
          }
          if (metadataAfter.getMetadata() == null
              || !metadataAfter.getMetadata().entrySet().containsAll(metadata.entrySet())) {
            throw new IllegalStateException(
                "User metadata changed after deleteTags: " + metadataAfter.getMetadata());
          }
          ByteArrayOutputStream downloaded = new ByteArrayOutputStream();
          client.download(new DownloadRequest.Builder().withKey(key).build(), downloaded);
          if (!Arrays.equals(content, downloaded.toByteArray())) {
            throw new IllegalStateException("Object content changed after deleteTags");
          }
          getLogger().info("deleteTags attempt {}: PASS; tags={}, metadata={}",
              attempt, tagsAfter, metadataAfter.getMetadata());
        }

        try {
          client.deleteTags(key + "-missing");
          throw new IllegalStateException("deleteTags accepted a missing object");
        } catch (ResourceNotFoundException expected) {
          getLogger().info("deleteTags missing-object check: PASS");
        }
      } finally {
        if (uploaded) {
          if (keepObject) {
            getLogger().info("Retained object for console inspection: bucket={}, key={}",
                AppConfig.get("blob.bucket"), key);
          } else {
            client.delete(key, null);
            getLogger().info("Deleted example object: {}", key);
          }
        }
      }
    }
    getLogger().info("deleteTags live check: PASS");
  }

  /**
   * Marks an object for lifecycle-based expiration using the reserved {@code expiration-days} tag.
   *
   * <p>{@code expiration-days} is a reserved tag key. Setting it with a positive integer value
   * marks the object as eligible for expiration, where the value is the number of days from the
   * object's creation time after which it should expire. The SDK only <em>classifies</em> the
   * object; it does not delete it. The actual deletion is performed by a bucket lifecycle rule that
   * must be configured separately on the bucket. Once an object has been marked, the expiration can
   * only be moved to a later time - lowering the value or removing the tag does not retract an
   * expiration that was already scheduled.
   */
  public static void setLifecycleExpirationTag() {
    // Get the BucketClient instance using the getBucketClient method
    BucketClient client = getBucketClient(getProvider());

    // Mark the object to expire 30 days after its creation time. The bucket lifecycle rule
    // (configured separately on the bucket) performs the actual deletion.
    client.setTags("blob-key", Map.of("expiration-days", "30"));

    getLogger().info("Marked blob-key with expiration-days=30");
  }

  // Shared constants used by the directory-operation example flow so that the upload,
  // download, delete and verification steps all agree on the same paths/keys.
  private static final String LOCAL_SOURCE_DIRECTORY = "/tmp/test-directory";
  private static final String LOCAL_DOWNLOAD_DIRECTORY = "/tmp/downloaded-directory";
  private static final String REMOTE_PREFIX = "uploads/";
  private static final String REMOTE_PREFIX_OBJECT_LOCK = REMOTE_PREFIX + "object-lock/";
  private static final Map<String, String> EXPECTED_FILE_CONTENT =
      Map.of(
          "file1.txt", "Hello from file1",
          "file2.txt", "Hello from file2",
          "subdir/file3.txt", "Hello from subdir/file3");
  private static final Map<String, String> DIRECTORY_TAGS =
      Map.of("env", "example", "owner", "multicloudj");

  // Single shared async client used by every directory-operation step in this example.
  // Reusing one client avoids building separate sync + async clients, whose independent
  // credential chains may not all be able to refresh on their own (for example with
  // impersonated credentials).
  private static AsyncBucketClient SHARED_ASYNC_CLIENT;

  private static synchronized AsyncBucketClient sharedAsyncClient() {
    if (SHARED_ASYNC_CLIENT == null) {
      SHARED_ASYNC_CLIENT = getAsyncBucketClient(getProvider());
    }
    return SHARED_ASYNC_CLIENT;
  }

  /**
   * Uploads the local test directory ({@value #LOCAL_SOURCE_DIRECTORY}) to the bucket
   * under prefix {@value #REMOTE_PREFIX}. This exercises the provider's directory-upload
   * code path and includes the same set of tags on every file.
   */
  public static void uploadDirectory() {
    getLogger().info("Using AsyncBucketClient for provider: {}", getProvider());
    AsyncBucketClient asyncClient = sharedAsyncClient();

    java.nio.file.Path testDir = java.nio.file.Paths.get(LOCAL_SOURCE_DIRECTORY);
    if (!java.nio.file.Files.exists(testDir)) {
      throw new IllegalStateException("Missing local source directory: " + testDir);
    }

    DirectoryUploadRequest request =
        DirectoryUploadRequest.builder()
            .localSourceDirectory(LOCAL_SOURCE_DIRECTORY)
            .prefix(REMOTE_PREFIX)
            .includeSubFolders(true)
            .followSymbolicLinks(false)
            .tags(DIRECTORY_TAGS)
            .build();

    try {
      getLogger().info("Calling asyncClient.uploadDirectory() with prefix={}", REMOTE_PREFIX);
      CompletableFuture<DirectoryUploadResponse> future = asyncClient.uploadDirectory(request);
      DirectoryUploadResponse response = future.get();

      getLogger()
          .info(
              "Directory upload completed; failedTransfers={}",
              response.getFailedTransfers().size());

      if (!response.getFailedTransfers().isEmpty()) {
        response
            .getFailedTransfers()
            .forEach(
                failure ->
                    getLogger()
                        .error(
                            "Upload failed for {}: {}",
                            failure.getSource(),
                            failure.getException().getMessage()));
        throw new IllegalStateException(
            "Directory upload produced "
                + response.getFailedTransfers().size()
                + " failures");
      }

      verifyUploadedBlobsAndTags();
    } catch (Exception e) {
      throw new RuntimeException("Directory upload failed: " + e.getMessage(), e);
    }
  }

  /**
   * Uploads a local directory with object-lock settings applied to every uploaded file.
   *
   * <p>Note: Your bucket must have object lock enabled, and your credentials must have permission
   * to set retention / legal hold.
   */
  public static void uploadDirectoryWithObjectLockAsync() {
    String provider = getProvider();
    getLogger().info("Using AsyncBucketClient for provider: {}", provider);
    AsyncBucketClient asyncClient = getAsyncBucketClient(provider);
    try {
      asyncClient.deleteDirectory(REMOTE_PREFIX_OBJECT_LOCK).get();
      getLogger().info("Cleaned existing prefix before upload: {}", REMOTE_PREFIX_OBJECT_LOCK);
    } catch (Exception e) {
      getLogger()
          .info(
              "Prefix cleanup skipped/failed (continuing): {} - {}",
              REMOTE_PREFIX_OBJECT_LOCK,
              e.getMessage());
    }

    ObjectLockConfiguration objectLock =
        ObjectLockConfiguration.builder()
            .mode(RetentionMode.GOVERNANCE)
            .retainUntilDate(Instant.now().plus(Duration.ofDays(7)))
            .legalHold(true)
            .useEventBasedHold(false)
            .build();

    DirectoryUploadRequest request =
        DirectoryUploadRequest.builder()
            .localSourceDirectory(LOCAL_SOURCE_DIRECTORY)
            .prefix(REMOTE_PREFIX_OBJECT_LOCK)
            .includeSubFolders(true)
            .followSymbolicLinks(false)
            .objectLock(objectLock)
            .build();

    try {
      CompletableFuture<DirectoryUploadResponse> future = asyncClient.uploadDirectory(request);
      DirectoryUploadResponse response = future.get();
      getLogger()
          .info(
              "Directory upload (object lock) completed; failedTransfers={}",
              response.getFailedTransfers().size());
      if (!response.getFailedTransfers().isEmpty()) {
        response
            .getFailedTransfers()
            .forEach(
                failure ->
                    getLogger()
                        .error(
                            "Upload failed for {}: {}",
                            failure.getSource(),
                            failure.getException().getMessage()));
        throw new IllegalStateException(
            "Directory upload with object lock produced "
                + response.getFailedTransfers().size()
                + " failures");
      }
    } catch (Exception e) {
      throw new RuntimeException("Directory upload with object lock failed: " + e.getMessage(), e);
    }
  }

  /**
   * Verifies that every file we expected to upload now exists in the bucket, and that the
   * tags specified in the upload request were applied to every uploaded blob. Uses the
   * synchronous {@link BucketClient} because it exposes {@code doesObjectExist} and
   * {@code getTags} directly.
   */
  private static void verifyUploadedBlobsAndTags() throws Exception {
    AsyncBucketClient client = sharedAsyncClient();
    for (String relative : EXPECTED_FILE_CONTENT.keySet()) {
      String key = REMOTE_PREFIX + relative;
      if (!client.doesObjectExist(key, null).get()) {
        throw new IllegalStateException("Uploaded blob missing: " + key);
      }
      Map<String, String> actual = client.getTags(key).get();
      if (actual == null || !actual.equals(DIRECTORY_TAGS)) {
        throw new IllegalStateException(
            "Tags on " + key + " do not match. expected=" + DIRECTORY_TAGS + " actual=" + actual);
      }
      getLogger().info("Verified uploaded blob {} with tags {}", key, actual);
    }
  }

  /**
   * Uploads a directory to blob storage with symbolic links enabled. When followSymbolicLinks is
   * true, any symlinks in the directory will be followed and the target files/directories will be
   * uploaded.
   */
  public static void uploadDirectoryWithSymbolicLinks() {
    AsyncBucketClient asyncClient = getAsyncBucketClient(getProvider());

    DirectoryUploadRequest request =
        DirectoryUploadRequest.builder()
            .localSourceDirectory("/tmp/test-directory")
            .prefix("uploads-with-symlinks/")
            .includeSubFolders(true)
            .followSymbolicLinks(true)
            .build();

    try {
      CompletableFuture<DirectoryUploadResponse> future = asyncClient.uploadDirectory(request);
      DirectoryUploadResponse response = future.get();

      getLogger().info("Directory upload with symbolic links completed");
      getLogger().info("Failed transfers: {}", response.getFailedTransfers().size());

      if (!response.getFailedTransfers().isEmpty()) {
        response
            .getFailedTransfers()
            .forEach(
                failure -> {
                  getLogger()
                      .error(
                          "Failed: {} - {}",
                          failure.getSource(),
                          failure.getException().getMessage());
                });
      } else {
        getLogger().info("All files (including symlinked) uploaded successfully!");
      }
    } catch (Exception e) {
      getLogger()
          .error("Directory upload with symbolic links failed: {}", e.getMessage(), e);
    }
  }

  /**
   * Downloads the prefix {@value #REMOTE_PREFIX} from the bucket into a clean local
   * directory and verifies each file landed with the expected content. This exercises
   * the provider's directory-download code path.
   */
  public static void downloadDirectory() {
    AsyncBucketClient asyncClient = sharedAsyncClient();

    try {
      // Start from a clean destination so stale files can't mask a broken download.
      java.nio.file.Path destRoot = java.nio.file.Paths.get(LOCAL_DOWNLOAD_DIRECTORY);
      safeDeleteLocalDirectory(destRoot);
      java.nio.file.Files.createDirectories(destRoot);

      DirectoryDownloadRequest request =
          DirectoryDownloadRequest.builder()
              .prefixToDownload(REMOTE_PREFIX)
              .localDestinationDirectory(LOCAL_DOWNLOAD_DIRECTORY)
              .build();

      CompletableFuture<DirectoryDownloadResponse> future = asyncClient.downloadDirectory(request);
      DirectoryDownloadResponse response = future.get();

      getLogger()
          .info(
              "Directory download completed; failedTransfers={}",
              response.getFailedTransfers().size());

      if (!response.getFailedTransfers().isEmpty()) {
        response
            .getFailedTransfers()
            .forEach(
                failure ->
                    getLogger()
                        .error(
                            "Download failed for {}: {}",
                            failure.getDestination(),
                            failure.getException().getMessage()));
        throw new IllegalStateException(
            "Directory download produced "
                + response.getFailedTransfers().size()
                + " failures");
      }

      verifyDownloadedContent(destRoot);
    } catch (Exception e) {
      throw new RuntimeException("Directory download failed: " + e.getMessage(), e);
    }
  }

  /**
   * Reads every file we expected to download and asserts its content matches the value
   * that was originally written locally before the upload. Catches TransferManager
   * stripPrefix bugs and silent-empty-file bugs.
   */
  private static void verifyDownloadedContent(java.nio.file.Path destRoot) throws IOException {
    for (Map.Entry<String, String> entry : EXPECTED_FILE_CONTENT.entrySet()) {
      java.nio.file.Path localFile = destRoot.resolve(entry.getKey());
      if (!java.nio.file.Files.exists(localFile)) {
        throw new IllegalStateException(
            "Downloaded file missing: " + localFile + " (for remote key " + entry.getKey() + ")");
      }
      String actual =
          new String(
              java.nio.file.Files.readAllBytes(localFile), java.nio.charset.StandardCharsets.UTF_8);
      if (!actual.equals(entry.getValue())) {
        throw new IllegalStateException(
            "Downloaded content mismatch for "
                + localFile
                + ". expected=\""
                + entry.getValue()
                + "\" actual=\""
                + actual
                + "\"");
      }
      getLogger().info("Verified downloaded file {} ({} bytes)", localFile, actual.length());
    }
  }

  /**
   * Deletes everything under {@value #REMOTE_PREFIX} from the bucket and verifies that
   * none of the expected keys exist afterwards.
   */
  public static void deleteDirectory() {
    AsyncBucketClient asyncClient = sharedAsyncClient();

    try {
      CompletableFuture<Void> future = asyncClient.deleteDirectory(REMOTE_PREFIX);
      future.get();
      getLogger().info("Directory deleted; verifying every uploaded key is gone");

      for (String relative : EXPECTED_FILE_CONTENT.keySet()) {
        String key = REMOTE_PREFIX + relative;
        if (asyncClient.doesObjectExist(key, null).get()) {
          throw new IllegalStateException("Blob still exists after deleteDirectory: " + key);
        }
      }
    } catch (Exception e) {
      throw new RuntimeException("Directory delete failed: " + e.getMessage(), e);
    }
  }

  /**
   * Recursively deletes a local directory tree. Ignores errors.
   */
  private static void safeDeleteLocalDirectory(java.nio.file.Path root) {
    if (root == null || !java.nio.file.Files.exists(root)) {
      return;
    }
    try (java.util.stream.Stream<java.nio.file.Path> paths = java.nio.file.Files.walk(root)) {
      paths
          .sorted(java.util.Comparator.reverseOrder())
          .forEach(
              p -> {
                try {
                  java.nio.file.Files.deleteIfExists(p);
                } catch (IOException ignored) {
                  // best-effort cleanup
                }
              });
    } catch (IOException ignored) {
      // best-effort cleanup
    }
  }

  /**
   * This method uploads a part of the multipartUpload operation
   */
  public static void uploadMultiPart() {
    // Get an instance of BucketClient
    BucketClient bucketClient = getBucketClient(getProvider());

    // Create a MultipartUpload object
    MultipartUploadRequest multipartUploadRequest = createMultipartUploadRequest();
    MultipartUpload multipartUpload = bucketClient.initiateMultipartUpload(multipartUploadRequest);

    // Create a MultipartPart object
    MultipartPart multipartPart = new MultipartPart(1, "data-part-1".getBytes());

    // Call the uploadMultipartPart method using bucketClient
    UploadPartResponse response = bucketClient.uploadMultipartPart(multipartUpload, multipartPart);

    // Process the response
    getLogger().info("Response: {}", response);
  }

  /**
   * This method Completes a multipartUpload
   */
  public static void completeMultiPartUpload() {
    BucketClient bucketClient = getBucketClient(getProvider());

    // List of UploadPartResponse objects (simulated here, in real use you'd get these from actual
    // uploads)
    List<UploadPartResponse> uploadPartResponses = new ArrayList<>();

    // Create a MultipartUpload object
    MultipartUploadRequest multipartUploadRequest = createMultipartUploadRequest();
    MultipartUpload multipartUpload = bucketClient.initiateMultipartUpload(multipartUploadRequest);
    // Upload some parts here
    MultipartUploadResponse response =
        bucketClient.completeMultipartUpload(multipartUpload, uploadPartResponses);
    getLogger().info("response received is {}", response);
    getLogger().info("Etag of the response {}", response.getEtag());
  }

  private static MultipartUploadRequest createMultipartUploadRequest() {
    // Create a request with the required parameters
    return new MultipartUploadRequest.Builder()
        .withKey("object-key")
        .withMetadata(Map.of("metadata-key", "metadata-value"))
        .build();
  }

  private static MultipartUpload uploadFileInParts(
      BucketClient bucketClient, MultipartUploadRequest request) {
    // Upload the file in multiple parts using the BucketClient
    return bucketClient.initiateMultipartUpload(request);
  }

  /**
   * Returns the session credentials from the {@code SESSION_TOKEN}, {@code
   * SESSION_ACCESS_KEY_ID} and {@code SESSION_SECRET_ACCESS_KEY} environment variables.
   * They are read only from the environment, never from examples.properties or system properties,
   * so secrets are not committed or exposed in process listings. The token is required; the access
   * key id and secret are optional because some substrates' session credentials consist of the
   * token alone.
   */
  private static StsCredentials getSessionCredentials() {
    String token = System.getenv("SESSION_TOKEN");
    if (token == null || token.isBlank()) {
      throw new IllegalStateException(
          "Set the SESSION_TOKEN environment variable (and SESSION_ACCESS_KEY_ID /"
              + " SESSION_SECRET_ACCESS_KEY if the substrate needs them).");
    }
    return new StsCredentials(
        Objects.toString(System.getenv("SESSION_ACCESS_KEY_ID"), ""),
        Objects.toString(System.getenv("SESSION_SECRET_ACCESS_KEY"), ""),
        token);
  }

  private static BucketClient getBucketClient(String provider) {
    return getBucketClient(provider, null);
  }

  private static BucketClient getBucketClient(String provider, CredentialsOverrider overrider) {
    // Environment-specific values come from configuration (see examples.properties)
    String region = AppConfig.getOptional("region");
    String endpoint = AppConfig.getOptional("endpoint");
    String proxyEndpoint = AppConfig.getOptional("proxy.endpoint");

    BucketClient.BlobBuilder builder =
        BucketClient.builder(provider)
            .withBucket(AppConfig.get("blob.bucket"));

    if (overrider != null) {
      builder.withCredentialsOverrider(overrider);
    }

    if (region != null) {
      builder.withRegion(region);
    }

    if (endpoint != null) {
      builder.withEndpoint(URI.create(endpoint));
    }

    if (proxyEndpoint != null) {
      builder.withProxyEndpoint(URI.create(proxyEndpoint));
    }

    return builder.build();
  }

  private static AsyncBucketClient getAsyncBucketClient(String provider) {
    // Environment-specific values come from configuration (see examples.properties)
    String region = AppConfig.getOptional("region");
    String endpoint = AppConfig.getOptional("endpoint");
    String proxyEndpoint = AppConfig.getOptional("proxy.endpoint");

    ExecutorService executorService = Executors.newFixedThreadPool(4);
    AsyncBucketClient.Builder builder =
        AsyncBucketClient.builder(provider)
            .withBucket(AppConfig.get("blob.bucket"))
            .withExecutorService(executorService);

    if (region != null) {
      builder.withRegion(region);
    }

    if (endpoint != null) {
      builder.withEndpoint(URI.create(endpoint));
    }

    if (proxyEndpoint != null) {
      builder.withProxyEndpoint(URI.create(proxyEndpoint));
    }

    return builder.build();
  }

  private static String getProvider() {
    // Never hardcode the provider id; resolve it from configuration (see examples.properties)
    return AppConfig.provider();
  }

  private static InputStream getInputStream() {
    return new ByteArrayInputStream("Upload Content".getBytes());
  }

  private static Logger getLogger() {
    return LoggerFactory.getLogger("Main");
  }

  /**
   * Creates a fresh local test directory populated with the fixed file layout described
   * by {@link #EXPECTED_FILE_CONTENT}. Any existing directory at the same path is wiped
   * first so repeated runs don't accumulate stale state.
   */
  public static void createTestDirectory() {
    try {
      java.nio.file.Path testDir = java.nio.file.Paths.get(LOCAL_SOURCE_DIRECTORY);
      safeDeleteLocalDirectory(testDir);
      java.nio.file.Files.createDirectories(testDir);

      for (Map.Entry<String, String> entry : EXPECTED_FILE_CONTENT.entrySet()) {
        java.nio.file.Path file = testDir.resolve(entry.getKey());
        java.nio.file.Files.createDirectories(file.getParent());
        java.nio.file.Files.write(
            file, entry.getValue().getBytes(java.nio.charset.StandardCharsets.UTF_8));
      }

      getLogger().info("Test directory created at: {}", testDir);
    } catch (Exception e) {
      throw new RuntimeException("Failed to create test directory: " + e.getMessage(), e);
    }
  }

  private static void runPresignWithSessionCredentials() {
    getLogger().info("=== TESTING PRESIGN WITH SESSION CREDENTIALS ===");
    getLogger().info("Provider: {}", getProvider());
    boolean success = false;
    try {
      presignWithSessionCredentials();
      success = true;
      getLogger().info("presignWithSessionCredentials: PASS");
    } catch (Exception e) {
      getLogger().error("presignWithSessionCredentials: FAIL: {}", e.getMessage(), e);
    }
    System.exit(success ? 0 : 1);
  }

  /**
   * Walks through an upload/verify + download/verify + delete/verify cycle against the
   * configured provider. Each step throws on failure so that the overall script exits
   * non-zero if any assertion is violated, giving a clear pass/fail signal for the
   * directory-operation code paths.
   *
   * <p>Pass {@code presign-session} as the first argument to run only the session-credentials
   * presign check ({@link #presignWithSessionCredentials()}) instead.
   * Pass {@code delete-tags} to verify tag removal while preserving metadata and content;
   * add {@code --keep-object} to retain the generated object for console inspection.
   */
  public static void main(String[] args) {
    if (args.length > 0 && "delete-tags".equals(args[0])) {
      if (args.length > 2 || (args.length == 2 && !"--keep-object".equals(args[1]))) {
        throw new IllegalArgumentException("Usage: delete-tags [--keep-object]");
      }
      try {
        deleteTags(args.length == 2);
      } catch (Exception e) {
        getLogger().error("deleteTags live check: FAIL", e);
        System.exit(1);
      }
      return;
    }
    if (args.length > 0 && "presign-session".equals(args[0])) {
      runPresignWithSessionCredentials();
      return;
    }

    getLogger().info("=== STARTING DIRECTORY OPERATIONS TEST ===");
    getLogger().info("Provider: {}", getProvider());

    boolean success = false;
    try {
      getLogger().info("=== Test Archived ===");
      downloadArchivedBlob();

      getLogger().info("=== Creating Test Directory ===");
      createTestDirectory();

      getLogger().info("=== Testing Directory Upload (with tags) ===");
      uploadDirectory();
      getLogger().info("uploadDirectory: PASS");

      getLogger().info("=== Testing Directory Upload (with object lock) ===");
      uploadDirectoryWithObjectLockAsync();
      getLogger().info("uploadDirectoryWithObjectLockAsync: PASS");

      getLogger().info("=== Testing Directory Download (with content verification) ===");
      downloadDirectory();
      getLogger().info("downloadDirectory: PASS");

      getLogger().info("=== Testing Directory Delete (with existence verification) ===");
      deleteDirectory();
      getLogger().info("deleteDirectory: PASS");

      success = true;
      getLogger().info("=== ALL DIRECTORY OPERATIONS TESTS PASSED ===");
    } catch (Exception e) {
      getLogger().error("Directory operations test FAILED: {}", e.getMessage(), e);
    } finally {
      // Always clean up local temp directories so repeated runs start clean.
      safeDeleteLocalDirectory(java.nio.file.Paths.get(LOCAL_SOURCE_DIRECTORY));
      safeDeleteLocalDirectory(java.nio.file.Paths.get(LOCAL_DOWNLOAD_DIRECTORY));
    }

    // getAsyncBucketClient() creates a non-daemon FixedThreadPool executor that we
    // don't have a handle on; explicitly exit so {@code mvn exec:java} doesn't hang
    // waiting for those threads to terminate.
    System.exit(success ? 0 : 1);
  }
}
