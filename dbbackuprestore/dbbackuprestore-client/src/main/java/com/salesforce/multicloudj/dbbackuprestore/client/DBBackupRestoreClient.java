package com.salesforce.multicloudj.dbbackuprestore.client;

import com.google.common.collect.ImmutableSet;
import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.retries.RetryConfig;
import com.salesforce.multicloudj.dbbackuprestore.driver.AbstractDBBackupRestore;
import com.salesforce.multicloudj.dbbackuprestore.driver.Backup;
import com.salesforce.multicloudj.dbbackuprestore.driver.Restore;
import com.salesforce.multicloudj.dbbackuprestore.driver.RestoreRequest;
import java.util.List;
import java.util.ServiceLoader;

/**
 * Client for performing database backup and restore operations across multiple cloud providers.
 * This class provides a cloud-agnostic interface for backup and restore operations.
 *
 * @since 0.2.25
 */
public class DBBackupRestoreClient implements AutoCloseable {

  private final AbstractDBBackupRestore dbBackupRestore;

  /**
   * Creates a new DBBackupRestoreClient wrapping the given driver.
   *
   * @param dbBackupRestore the database backup restore driver implementation
   */
  public DBBackupRestoreClient(AbstractDBBackupRestore dbBackupRestore) {
    this.dbBackupRestore = dbBackupRestore;
  }

  /**
   * Creates a new builder for constructing a DBBackupRestoreClient.
   *
   * @param providerId the cloud provider identifier
   * @return a new ClientBuilder instance
   */
  public static DBBackupRestoreClientBuilder builder(String providerId) {
    return new DBBackupRestoreClientBuilder(providerId);
  }

  /**
   * Returns an Iterable of all available AbstractDBBackupRestore implementations.
   *
   * @return an Iterable of AbstractDBBackupRestore instances
   */
  private static Iterable<AbstractDBBackupRestore> all() {
    ServiceLoader<AbstractDBBackupRestore> services =
        ServiceLoader.load(AbstractDBBackupRestore.class);
    ImmutableSet.Builder<AbstractDBBackupRestore> builder = ImmutableSet.builder();
    for (AbstractDBBackupRestore service : services) {
      builder.add(service);
    }
    return builder.build();
  }

  /**
   * Finds the builder for the specified provider.
   *
   * @param providerId the ID of the provider
   * @return the AbstractDBBackupRestore.Builder for the specified provider
   * @throws IllegalArgumentException if no provider is found for the given ID
   */
  private static AbstractDBBackupRestore.Builder<?, ?> findProviderBuilder(String providerId) {
    for (AbstractDBBackupRestore provider : all()) {
      if (provider.getProviderId().equals(providerId)) {
        return createBuilderInstance(provider);
      }
    }
    throw new IllegalArgumentException(
        "No DBBackupRestore provider found for providerId: " + providerId);
  }

  /**
   * Creates a builder instance for the given provider.
   *
   * @param provider the AbstractDBBackupRestore provider
   * @return the AbstractDBBackupRestore.Builder for the provider
   * @throws RuntimeException if the builder creation fails
   */
  private static AbstractDBBackupRestore.Builder<?, ?> createBuilderInstance(
      AbstractDBBackupRestore provider) {
    try {
      Class<? extends AbstractDBBackupRestore> providerClass = provider.getClass();
      Class<?>[] innerClasses = providerClass.getDeclaredClasses();
      for (Class<?> innerClass : innerClasses) {
        if (AbstractDBBackupRestore.Builder.class.isAssignableFrom(innerClass)) {
          return (AbstractDBBackupRestore.Builder<?, ?>)
              innerClass.getDeclaredConstructor().newInstance();
        }
      }
      throw new RuntimeException("No Builder class found in provider: " + providerClass.getName());
    } catch (Exception e) {
      throw new RuntimeException("Failed to create builder instance", e);
    }
  }

  /**
   * Lists all available backups for the current table.
   *
   * @return a list of Backup objects representing available backups
   */
  public List<Backup> listBackups() {
    return dbBackupRestore.listBackups();
  }

  /**
   * Gets details of a specific backup by its ID.
   *
   * @param backupId the unique identifier of the backup
   * @return the Backup object with full metadata
   */
  public Backup getBackup(String backupId) {
    return dbBackupRestore.getBackup(backupId);
  }

  /**
   * Submits an asynchronous restore job. Use the returned ID with {@link #getRestoreJob(String)}
   * to check its status.
   *
   * <p><strong>Retry behavior varies by provider.</strong> If the provider cannot deduplicate
   * submissions, MultiCloudJ calls the SDK once even when {@code maxAttempts} is greater than
   * one. The transport may still resend the request. A timeout can occur after the provider
   * accepts the job. If you receive no ID, check the destination and the provider's job history
   * before submitting another request.
   *
   * @param request the restore request containing restore configuration
   * @return the unique identifier of the restore operation for status tracking
   */
  public String restoreBackup(RestoreRequest request) {
    return dbBackupRestore.restoreBackup(request);
  }

  /**
   * Gets details of a specific restore operation by its ID.
   *
   * @param restoreId the unique identifier of the restore operation
   * @return the Restore object with full metadata
   */
  public Restore getRestoreJob(String restoreId) {
    return dbBackupRestore.getRestoreJob(restoreId);
  }

  @Override
  public void close() throws Exception {
    if (dbBackupRestore != null) {
      dbBackupRestore.close();
    }
  }

  /** Builder class for constructing DBBackupRestoreClient instances. */
  public static class DBBackupRestoreClientBuilder {
    private final AbstractDBBackupRestore.Builder<?, ?> dbBackupRestoreBuilder;

    /**
     * Creates a new ClientBuilder.
     *
     * @param providerId the cloud provider identifier
     */
    public DBBackupRestoreClientBuilder(String providerId) {
      this.dbBackupRestoreBuilder = findProviderBuilder(providerId);
    }

    /**
     * Sets the region for the client.
     *
     * @param region the region where the database is located
     * @return this builder
     */
    public DBBackupRestoreClientBuilder withRegion(String region) {
      this.dbBackupRestoreBuilder.withRegion(region);
      return this;
    }

    /**
     * Sets the table name for backup/restore operations.
     *
     * @param resourceName the name of the table
     * @return this builder
     */
    public DBBackupRestoreClientBuilder withResourceName(String resourceName) {
      this.dbBackupRestoreBuilder.withResourceName(resourceName);
      return this;
    }

    /**
     * Configures retries and timeouts for individual backup and restore requests.
     *
     * <p>Retryable errors vary by provider and operation. {@code maxAttempts} limits the number
     * of attempts, including the initial attempt. One attempt may involve multiple HTTP requests.
     * If an operation has no retryable errors, only the configured timeouts apply.
     *
     * <p>A provider may retry a status lookup but submit the restore only once. The submission
     * timeout covers only the request to start the job. A caller-supplied SDK client keeps its
     * own settings.
     *
     * @param retryConfig the retry configuration, or {@code null} to use the provider's defaults
     * @return this builder
     * @throws InvalidArgumentException if the retry configuration is invalid
     */
    public DBBackupRestoreClientBuilder withRetryConfig(RetryConfig retryConfig) {
      this.dbBackupRestoreBuilder.withRetryConfig(retryConfig);
      return this;
    }

    /**
     * Builds and returns a new DBBackupRestoreClient instance.
     *
     * @return a new DBBackupRestoreClient
     */
    public DBBackupRestoreClient build() {
      AbstractDBBackupRestore dbBackupRestore = this.dbBackupRestoreBuilder.build();
      return new DBBackupRestoreClient(dbBackupRestore);
    }
  }
}
