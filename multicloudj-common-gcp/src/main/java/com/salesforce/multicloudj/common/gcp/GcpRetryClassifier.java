package com.salesforce.multicloudj.common.gcp;

import com.google.api.client.http.HttpResponseException;
import com.google.api.gax.rpc.ApiException;
import com.google.cloud.BaseServiceException;
import java.util.Set;

/**
 * Classifies GCP SDK exceptions as retryable using the SDK's own native signals.
 *
 * <p>Returns {@code null} when the exception cannot be classified, in which case the multicloudj
 * exception type's default retryability applies.
 *
 * <p>Signals consulted:
 *
 * <ul>
 *   <li>{@link ApiException#isRetryable()} — gax encodes Google's retry guidance per status code.
 *       Used by gRPC- and HTTP-JSON-based service clients (Firestore, PubSub, IAM, KMS, Spanner,
 *       Artifact Registry, etc.).
 *   <li>{@link BaseServiceException#isRetryable()} — common parent of every {@code
 *       google-cloud-*} service exception (Storage, BigQuery, Bigtable, etc.). Encodes the same
 *       retry guidance for clients built on the older {@code BaseService} stack.
 *   <li>{@link HttpResponseException} status — for raw HTTP failures that no service exception
 *       classified, using the status codes {@code google-cloud-storage} treats as retryable.
 * </ul>
 */
public final class GcpRetryClassifier {

  private static final Set<Integer> RETRYABLE_HTTP_STATUS_CODES =
      Set.of(408, 429, 500, 502, 503, 504);

  private GcpRetryClassifier() {}

  /**
   * Walks the cause chain (bounded depth) for the first throwable we can classify.
   *
   * @param t the original throwable from the GCP SDK
   * @return {@code true}/{@code false} when classifiable, otherwise {@code null}
   */
  public static Boolean classify(Throwable t) {
    Throwable current = t;
    int depth = 0;
    while (current != null && depth < 5) {
      if (current instanceof ApiException) {
        return ((ApiException) current).isRetryable();
      }
      if (current instanceof BaseServiceException) {
        return ((BaseServiceException) current).isRetryable();
      }
      if (current instanceof HttpResponseException) {
        return classifyByStatusCode(((HttpResponseException) current).getStatusCode());
      }
      current = current.getCause();
      depth++;
    }
    return null;
  }

  /**
   * Classifies a raw HTTP status code.
   *
   * @param statusCode the HTTP response status
   * @return {@code true} for 408, 429, 500, 502, 503 and 504, otherwise {@code false}
   */
  public static boolean classifyByStatusCode(int statusCode) {
    return RETRYABLE_HTTP_STATUS_CODES.contains(statusCode);
  }
}
