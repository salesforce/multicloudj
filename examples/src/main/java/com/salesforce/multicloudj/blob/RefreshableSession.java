package com.salesforce.multicloudj.blob;

import com.salesforce.multicloudj.blob.client.BucketClient;
import com.salesforce.multicloudj.blob.driver.ListBlobsPageRequest;
import com.salesforce.multicloudj.blob.driver.ListBlobsPageResponse;
import com.salesforce.multicloudj.common.exceptions.SubstrateSdkException;
import com.salesforce.multicloudj.common.exceptions.UnknownException;
import com.salesforce.multicloudj.examples.AppConfig;
import com.salesforce.multicloudj.sts.model.CredentialsOverrider;
import com.salesforce.multicloudj.sts.model.CredentialsType;
import com.salesforce.multicloudj.sts.model.StsCredentials;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Properties;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Example: one long-lived {@code BucketClient} whose credentials come from an external source and
 * are refreshed by the SDK.
 *
 * <p>Session credentials are short lived. A client built from a fixed set of them stops working
 * when they expire, so the application would have to rebuild the client before every expiry. A
 * {@link CredentialsType#SESSION} override with a supplier removes that burden: the application
 * supplies a function that obtains fresh credentials from wherever they are issued, and the SDK
 * calls it when the credentials need refreshing. The client is built once and lives for the whole
 * application lifetime.
 *
 * <p>The provider, region and bucket come from configuration like the other blob examples (see
 * {@code examples.properties}). This example adds these keys, each also settable as a system
 * property or environment variable:
 *
 * <ul>
 *   <li>{@code refreshable.credentials.file} (required): path to a properties file holding the
 *       credentials: {@code sessionToken}, plus {@code accessKeyId} and {@code
 *       secretAccessKey} for providers that sign with them, and {@code expiration} (required) as
 *       an ISO-8601 instant such as {@code 2030-01-01T00:00:00Z}.
 * </ul>
 *
 * <p>Run it, then rewrite the credentials file while it runs: the next refresh picks up the new
 * contents without rebuilding the client.
 */
public class RefreshableSession {
  private static final Logger logger = LoggerFactory.getLogger(RefreshableSession.class);

  private static final int LISTINGS = 12;
  private static final Duration PAUSE_BETWEEN_LISTINGS = Duration.ofSeconds(10);

  public static void main(String[] args) throws InterruptedException {
    // Never hardcode provider ids or environment-specific values; resolve them from configuration
    // (see examples.properties).
    String provider = AppConfig.provider();
    String bucket = AppConfig.get("blob.bucket");
    String region = AppConfig.getOptional("region");
    Path credentialsFile = Path.of(AppConfig.get("refreshable.credentials.file"));

    // The SDK may call the supplier from any thread, and a call may block while it does I/O, so
    // keep it quick and make it safe to call repeatedly.
    Supplier<StsCredentials> credentialsSupplier = () -> fetchCredentials(credentialsFile);

    // The SDK refreshes the credentials shortly before the expiration the supplier returns: a fifth
    // of their remaining lifetime before it, but at most five minutes.
    CredentialsOverrider overrider =
        new CredentialsOverrider.Builder(CredentialsType.SESSION)
            .withSessionCredentialsSupplier(credentialsSupplier)
            .build();

    BucketClient.BlobBuilder builder =
        BucketClient.builder(provider).withBucket(bucket).withCredentialsOverrider(overrider);
    if (region != null) {
      builder.withRegion(region);
    }
    // Built once. The same client keeps working across every refresh below.
    BucketClient bucketClient = builder.build();

    for (int i = 1; i <= LISTINGS; i++) {
      listOnePage(bucketClient, i);
      Thread.sleep(PAUSE_BETWEEN_LISTINGS.toMillis());
    }
  }

  private static void listOnePage(BucketClient bucketClient, int attempt) {
    try {
      ListBlobsPageResponse page =
          bucketClient.listPage(ListBlobsPageRequest.builder().withMaxResults(1).build());
      logger.info(
          "listing {} succeeded, {} object(s) on the first page", attempt, page.getBlobs().size());
    } catch (SubstrateSdkException e) {
      // While the external source is unavailable the SDK keeps serving the last credentials it
      // obtained until their expiration. After that calls fail, and after a failed attempt
      // the SDK waits a short back-off before calling your supplier again.
      // The supplier chooses how its failure is reported: a SubstrateSdkException it throws reaches
      // the caller as is, and any other exception arrives as an UnknownException. Provider SDKs
      // may wrap it, so the type seen here can differ from what the supplier threw.
      logger.warn(
          "listing {} failed ({}, retryable={}): {}",
          attempt,
          e.getClass().getSimpleName(),
          e.isRetryable(),
          e.getMessage());
    }
  }

  // Stands in for obtaining credentials from an external source. A real application would run its
  // own authentication here, for example a call to an internal credential service, and return
  // what it issues. This one re-reads a file on every call, so rewriting the file changes the
  // credentials at the next refresh.
  private static StsCredentials fetchCredentials(Path file) {
    logger.info("obtaining credentials from the external source");
    Properties properties = new Properties();
    try (InputStream in = Files.newInputStream(file)) {
      properties.load(in);
    } catch (IOException e) {
      // A failure to reach the source is transient, so report it with a retryable type.
      throw new UnknownException("Failed to read credentials from " + file, e);
    }

    // Only the session token is required by every provider. Some providers also sign with the
    // access key id and secret and reject credentials that lack them, so a file for those must
    // carry them; providers that authenticate with the token alone ignore them.
    String accessKeyId = properties.getProperty("accessKeyId", "").trim();
    String secretAccessKey = properties.getProperty("secretAccessKey", "").trim();
    String sessionToken = required(properties, "sessionToken");

    // The expiration is mandatory: the SDK refreshes before it arrives and never serves the
    // credentials at or after it. A source whose credentials do not expire reports the instant at
    // which it wants to be asked again.
    Instant expiration = Instant.parse(required(properties, "expiration"));
    return new StsCredentials(accessKeyId, secretAccessKey, sessionToken, expiration);
  }

  private static String required(Properties properties, String name) {
    String value = properties.getProperty(name);
    if (value == null || value.isBlank()) {
      throw new IllegalStateException("The credentials file is missing '" + name + "'");
    }
    return value.trim();
  }
}
