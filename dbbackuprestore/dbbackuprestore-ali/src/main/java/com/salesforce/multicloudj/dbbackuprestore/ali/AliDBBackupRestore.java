package com.salesforce.multicloudj.dbbackuprestore.ali;

import com.aliyun.hbr20170908.Client;
import com.aliyun.hbr20170908.models.CreateRestoreJobRequest;
import com.aliyun.hbr20170908.models.CreateRestoreJobResponse;
import com.aliyun.hbr20170908.models.DescribeOtsTableSnapshotsRequest;
import com.aliyun.hbr20170908.models.DescribeOtsTableSnapshotsResponse;
import com.aliyun.hbr20170908.models.DescribeOtsTableSnapshotsResponseBody;
import com.aliyun.hbr20170908.models.DescribeRestoreJobs2Request;
import com.aliyun.hbr20170908.models.DescribeRestoreJobs2Response;
import com.aliyun.hbr20170908.models.DescribeRestoreJobs2ResponseBody;
import com.aliyun.hbr20170908.models.OtsTableRestoreDetail;
import com.aliyun.tea.TeaException;
import com.aliyun.tea.TeaRetryableException;
import com.aliyun.teaopenapi.models.Config;
import com.google.auto.service.AutoService;
import com.salesforce.multicloudj.common.ali.AliRetryClassifier;
import com.salesforce.multicloudj.common.exceptions.ExceptionHandler;
import com.salesforce.multicloudj.common.exceptions.ResourceNotFoundException;
import com.salesforce.multicloudj.common.exceptions.SubstrateSdkException;
import com.salesforce.multicloudj.common.exceptions.UnknownException;
import com.salesforce.multicloudj.common.retries.RetryConfig;
import com.salesforce.multicloudj.common.retries.RetryExecutor;
import com.salesforce.multicloudj.dbbackuprestore.driver.AbstractDBBackupRestore;
import com.salesforce.multicloudj.dbbackuprestore.driver.Backup;
import com.salesforce.multicloudj.dbbackuprestore.driver.BackupStatus;
import com.salesforce.multicloudj.dbbackuprestore.driver.Restore;
import com.salesforce.multicloudj.dbbackuprestore.driver.RestoreRequest;
import com.salesforce.multicloudj.dbbackuprestore.driver.RestoreStatus;
import java.time.DateTimeException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;

/**
 * Alibaba Cloud implementation of database backup and restore operations. This implementation uses
 * the HBR (Hybrid Backup Recovery) service for TableStore backups.
 *
 * <p>The HBR service manages TableStore backups through OTS (Open Table Service) snapshots. Backups
 * are created by HBR backup plans and can be restored using the CreateRestoreJob API.
 *
 * <p>Configured retries apply to snapshot and restore job lookups. Status-based retries require
 * the SDK to expose the HTTP status. The driver calls CreateRestoreJob once because it has no
 * idempotency token. Connection and read timeouts apply separately. The total retry budget does
 * not cancel an in-flight request.
 *
 * @since 0.2.25
 */
@AutoService(AbstractDBBackupRestore.class)
public class AliDBBackupRestore extends AbstractDBBackupRestore {

  private static final int MAX_CAUSE_DEPTH = 8;

  private final Client hbrClient;
  private final RetryExecutor retryExecutor;

  /** Default constructor for ServiceLoader. */
  public AliDBBackupRestore() {
    super(new Builder());
    this.hbrClient = null;
    this.retryExecutor = new RetryExecutor(null);
  }

  /**
   * Constructs an AliDBBackupRestore with the given builder.
   *
   * @param builder the builder containing configuration
   */
  public AliDBBackupRestore(Builder builder) {
    super(builder);
    boolean injected = builder.hbrClient != null;
    this.hbrClient = injected ? builder.hbrClient : builder.createClient();
    this.retryExecutor =
        new RetryExecutor(injected ? null : builder.getRetryConfig(), RetryExecutor::equalJitter);
  }

  @Override
  public Builder builder() {
    return new Builder();
  }

  @Override
  public SubstrateSdkException mapException(Throwable t) {
    return ExceptionHandler.build(ErrorCodeMapping.getException(t), t, retryableHint(t));
  }

  private <T> T read(Callable<T> lookup) {
    try {
      return retryExecutor.executeCall(
          lookup, failure -> Boolean.TRUE.equals(retryableHint(failure)));
    } catch (Exception e) {
      throw mapException(e);
    }
  }

  private static Boolean retryableHint(Throwable failure) {
    // Tea wraps transport failures in TeaUnretryableException when SDK retries are disabled.
    for (int depth = 0; failure != null && depth < MAX_CAUSE_DEPTH; depth++) {
      if (failure instanceof TeaRetryableException) {
        return true;
      }
      if (failure instanceof TeaException tea) {
        return AliRetryClassifier.classifyByStatusCode(tea.getStatusCode());
      }
      failure = failure.getCause();
    }
    return null;
  }

  @Override
  public List<Backup> listBackups() {

    DescribeOtsTableSnapshotsRequest request = new DescribeOtsTableSnapshotsRequest();
    DescribeOtsTableSnapshotsResponse response =
        read(() -> hbrClient.describeOtsTableSnapshots(request));

    if (response == null
        || response.getBody() == null
        || response.getBody().getSnapshots() == null) {
      return new ArrayList<>();
    }

    List<Backup> backups = new ArrayList<>();
    for (DescribeOtsTableSnapshotsResponseBody.DescribeOtsTableSnapshotsResponseBodySnapshots
        snapshot : response.getBody().getSnapshots()) {
      backups.add(convertToBackup(snapshot));
    }

    return backups;
  }

  @Override
  public Backup getBackup(String backupId) {

    // List all snapshots and find the matching one
    List<Backup> backups = listBackups();

    for (Backup backup : backups) {
      if (backup.getBackupId().equals(backupId)) {
        return backup;
      }
    }

    throw new ResourceNotFoundException("Backup not found: " + backupId);
  }

  @Override
  public String restoreBackup(RestoreRequest request) {
    CreateRestoreJobRequest restoreJobRequest = new CreateRestoreJobRequest();
    restoreJobRequest.setRestoreType("OTS_TABLE");
    restoreJobRequest.setSnapshotId(request.getBackupId());

    // Configure OTS restore details
    OtsTableRestoreDetail otsDetail = new OtsTableRestoreDetail();
    otsDetail.setOverwriteExisting(false);
    restoreJobRequest.setOtsDetail(otsDetail);

    // Set vault ID if provided (required for restore)
    if (request.getVaultId() != null && !request.getVaultId().isEmpty()) {
      restoreJobRequest.setVaultId(request.getVaultId());
    }

    try {
      CreateRestoreJobResponse response = hbrClient.createRestoreJob(restoreJobRequest);
      // Return the restore job ID
      return response.getBody().getRestoreId();
    } catch (Exception e) {
      throw new UnknownException("failed to create restore job", e);
    }
  }

  @Override
  public Restore getRestoreJob(String restoreId) {
    DescribeRestoreJobs2Request request = new DescribeRestoreJobs2Request();

    // Use filters to query for the specific restore job
    DescribeRestoreJobs2Request.DescribeRestoreJobs2RequestFilters filter =
        new DescribeRestoreJobs2Request.DescribeRestoreJobs2RequestFilters();
    filter.setKey("JobId");
    filter.setOperator("EQUAL");
    List<String> values = new ArrayList<>();
    values.add(restoreId);
    filter.setValues(values);

    List<DescribeRestoreJobs2Request.DescribeRestoreJobs2RequestFilters> filters =
        new java.util.ArrayList<>();
    filters.add(filter);
    request.setFilters(filters);

    DescribeRestoreJobs2Response response = read(() -> hbrClient.describeRestoreJobs2(request));
    var body = response == null ? null : response.getBody();
    var restoreJobs = body == null ? null : body.getRestoreJobs();
    var jobs = restoreJobs == null ? null : restoreJobs.getRestoreJob();
    if (jobs == null || jobs.isEmpty() || jobs.get(0) == null) {
      throw new ResourceNotFoundException("Restore job not found: " + restoreId);
    }

    try {
      return convertToRestore(jobs.get(0));
    } catch (DateTimeException e) {
      // If an HBR timestamp falls outside Instant's range, preserve the SDK exception contract.
      // Retrying the lookup cannot make the same timestamp valid.
      throw new UnknownException("Invalid timestamp for restore job " + restoreId, e, false);
    }
  }

  @Override
  public void close() {
    // HBR client doesn't need explicit closing in this SDK version
  }

  /**
   * Converts an Alibaba OTS snapshot to a Backup object.
   *
   * @param snapshot the OTS snapshot
   * @return the Backup object
   */
  private Backup convertToBackup(
      DescribeOtsTableSnapshotsResponseBody.DescribeOtsTableSnapshotsResponseBodySnapshots
          snapshot) {

    BackupStatus status = convertSnapshotStatus(snapshot.getStatus());

    // Parse timestamp - CreatedTime is epoch timestamp in seconds (Long type)
    Instant creationTime = null;
    if (snapshot.getCreatedTime() != null) {
      creationTime = Instant.ofEpochSecond(snapshot.getCreatedTime());
    }

    // Calculate expiry time from retention period (Long type - seconds)
    Instant expiryTime = null;
    if (snapshot.getRetention() != null && creationTime != null) {
      expiryTime = creationTime.plusSeconds(snapshot.getRetention());
    }

    // Get actual bytes - ActualBytes is likely a String
    long sizeInBytes = -1L;
    if (snapshot.getActualBytes() != null) {
      sizeInBytes = Long.parseLong(snapshot.getActualBytes());
    }

    return Backup.builder()
        .backupId(snapshot.getSnapshotId())
        .resourceName(snapshot.getTableName() != null ? snapshot.getTableName() : getResourceName())
        .status(status)
        .creationTime(creationTime)
        .expiryTime(expiryTime)
        .sizeInBytes(sizeInBytes)
        .description(snapshot.getSnapshotId())
        .vaultId(snapshot.getVaultId())
        .build();
  }

  /**
   * Converts Alibaba snapshot status to BackupStatus.
   *
   * @param status the Alibaba snapshot status, valid statuses are here <a
   *     href="https://www.alibabacloud.com/help/en/cloud-backup/developer-reference/api-hbr-2017-09-08-describebackupjobs2">...</a>
   * @return the BackupStatus
   */
  private BackupStatus convertSnapshotStatus(String status) {
    if (status == null) {
      return BackupStatus.UNKNOWN;
    }

    switch (status.toUpperCase()) {
      case "COMPLETE":
        return BackupStatus.AVAILABLE;
      case "PARTIAL_COMPLETE":
        return BackupStatus.CREATING;
      case "FAILED":
        return BackupStatus.FAILED;
      default:
        return BackupStatus.UNKNOWN;
    }
  }

  /**
   * Converts Alibaba restore job to Restore model.
   *
   * @param restoreJob the Alibaba restore job
   * @return the Restore object
   */
  private Restore convertToRestore(
      DescribeRestoreJobs2ResponseBody.DescribeRestoreJobs2ResponseBodyRestoreJobsRestoreJob
          restoreJob) {

    RestoreStatus status = convertRestoreJobStatus(restoreJob.getStatus());

    // Parse timestamps - CreatedTime and CompleteTime are epoch timestamps in seconds (Long type)
    Instant startTime = null;
    if (restoreJob.getCreatedTime() != null) {
      startTime = Instant.ofEpochSecond(restoreJob.getCreatedTime());
    }

    Instant endTime = null;
    if (restoreJob.getCompleteTime() != null) {
      endTime = Instant.ofEpochSecond(restoreJob.getCompleteTime());
    }

    return Restore.builder()
        .restoreId(restoreJob.getRestoreId())
        .backupId(restoreJob.getSnapshotId())
        .targetResource(restoreJob.getTargetTableName())
        .status(status)
        .startTime(startTime)
        .endTime(endTime)
        .statusMessage(restoreJob.getErrorMessage())
        .build();
  }

  /**
   * Converts Alibaba restore job status to RestoreStatus.
   *
   * @param status the Alibaba restore job status
   * @return the RestoreStatus
   */
  private RestoreStatus convertRestoreJobStatus(String status) {
    if (status == null) {
      return RestoreStatus.UNKNOWN;
    }

    switch (status.toUpperCase()) {
      case "COMPLETE":
        return RestoreStatus.COMPLETED;
      case "RUNNING":
      case "PARTIAL_COMPLETE":
        return RestoreStatus.RESTORING;
      case "FAILED":
      case "EXPIRED":
      case "CANCELED":
        return RestoreStatus.FAILED;
      default:
        return RestoreStatus.UNKNOWN;
    }
  }

  /** Builder for AliDBBackupRestore. */
  public static class Builder extends AbstractDBBackupRestore.Builder<AliDBBackupRestore, Builder> {
    private Client hbrClient;

    /** Default constructor. */
    public Builder() {
      this.providerId = "ali";
    }

    /**
     * Sets a caller-managed HBR client, which retains its own retries and timeouts.
     *
     * @param hbrClient the HBR client
     * @return this builder
     */
    public Builder withHbrClient(Client hbrClient) {
      this.hbrClient = hbrClient;
      return this;
    }

    @Override
    protected Builder self() {
      return this;
    }

    @Override
    public AliDBBackupRestore build() {
      if (region == null || region.isEmpty()) {
        throw new IllegalArgumentException("Region is required");
      }
      if (resourceName == null || resourceName.isEmpty()) {
        throw new IllegalArgumentException("table name is required");
      }

      return new AliDBBackupRestore(this);
    }

    private Client createClient() {
      try {
        return new Client(clientConfig());
      } catch (Exception e) {
        throw new UnknownException("Failed to create HBR client", e);
      }
    }

    Config clientConfig() {
      Config config =
          new Config().setRegionId(region).setCredential(new com.aliyun.credentials.Client());
      RetryConfig retry = getRetryConfig();
      if (retry == null) {
        return config;
      }
      Long timeout = retry.getAttemptTimeout();
      Long total = retry.getTotalTimeout();
      if (total != null && (timeout == null || total < timeout)) {
        timeout = total;
      }
      if (timeout != null) {
        int millis = (int) Math.min(timeout, Integer.MAX_VALUE);
        config.setConnectTimeout(millis).setReadTimeout(millis);
      }
      return config;
    }
  }
}
