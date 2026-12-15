package com.salesforce.multicloudj.iam.ali;

/**
 * Carries a checked exception thrown by the RAM client. The client's own failures are unchecked
 * and are never wrapped.
 */
final class RamCallException extends RuntimeException {
  RamCallException(Exception cause) {
    super(cause);
  }
}
