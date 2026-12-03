package com.salesforce.multicloudj.dbcredentials.gcp;

/** Preserves checked provider failures for classification at the public client boundary. */
final class GcpCredentialException extends RuntimeException {
  GcpCredentialException(Throwable cause) {
    super(cause);
  }
}
