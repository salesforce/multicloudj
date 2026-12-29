---
layout: default
title: How to override credentials
nav_order: 10
parent: Usage Guides
---
# Overriding Credentials

By default, every MultiCloudJ client resolves credentials from the ambient environment of the cloud it talks to. A `CredentialsOverrider` replaces that with the credentials you choose: fixed or refreshing session credentials, an assumed role, or a role assumed with a web identity token.

The session credentials case is the most common reason to override. Use it when the credentials are short-lived and issued by something outside the SDK, for example an internal credential service, and you want one long-lived client. A client built from a fixed set of session credentials stops working when they expire, so you would have to rebuild it before every expiry. With a credentials supplier you build the client once. The SDK calls your supplier when the credentials need refreshing and keeps the client working across every refresh.

---

## Pick a Credentials Type

An overrider has exactly one type, set in the `CredentialsOverrider.Builder` constructor. The type alone decides what the client uses. Role, session name and duration fields are unused on a `SESSION` overrider, and session credentials are unused on the assume-role types.

| Type | Use it for | Builder inputs | Who obtains and refreshes the credentials |
|------|-----------|----------------|-------------------------------------------|
| `SESSION` | Credentials that only your application can obtain, such as an internal credential service | `withSessionCredentials` or `withSessionCredentialsSupplier`, and optionally `withRefreshWaitTimeout` | Your application. With a supplier, the SDK calls it and refreshes ahead of the expiration it returns. |
| `ASSUME_ROLE` | A client that assumes a role itself, using the application's ambient credentials as the source | `withRole`, optionally `withSessionName` and `withDurationSeconds` | The cloud SDK, which renews the credentials. |
| `ASSUME_ROLE_WEB_IDENTITY` | A client that exchanges an OIDC or federated identity token for credentials | `withRole`, `withWebIdentityTokenSupplier`, optionally `withSessionName` and `withDurationSeconds` | The cloud SDK, using the token your supplier returns. |

Use an assume-role type when the cloud can mint the credentials from a role or from an OIDC or federated token. Use `SESSION` with a supplier when the credentials come from something only your application can reach.

> `StsClient` has explicit `assumeRole` and `assumeRoleWithWebIdentity` calls, described in the [STS guide](sts-guide.html). They return one-shot `StsCredentials` that you must refresh yourself and that no client uses. The assume-role override types make a client assume the role itself.

---

## Session Credentials: Fixed or a Supplier

Build a `CredentialsOverrider` with `CredentialsType.SESSION` and give it exactly one source of credentials:

| Builder method | Use when |
|----------------|----------|
| `withSessionCredentials(StsCredentials)` | The credentials are fixed for the life of the client. The client stops working when they expire. |
| `withSessionCredentialsSupplier(Supplier<StsCredentials>)` | The credentials are issued externally and must be refreshed. The SDK calls the supplier. |
| `withRefreshWaitTimeout(Duration)` | Optional, and only valid together with a supplier. How long a caller waits for another caller's in-flight refresh when no servable credentials exist. Must be positive. Defaults to 30 seconds. |

Then pass the overrider to a client builder with `withCredentialsOverrider`.

```java
CredentialsOverrider overrider =
    new CredentialsOverrider.Builder(CredentialsType.SESSION)
        .withSessionCredentialsSupplier(credentialsSupplier)
        .withRefreshWaitTimeout(Duration.ofSeconds(10))
        .build();

BucketClient bucketClient = BucketClient.builder(providerId)
    .withBucket(bucket)
    .withRegion(region)
    .withCredentialsOverrider(overrider)
    .build();
```

Rules enforced by `build()`:

- Setting both fixed credentials and a supplier throws `InvalidArgumentException`.
- A supplier is only valid with `CredentialsType.SESSION`. Other credential types reject it with `InvalidArgumentException`.
- `withRefreshWaitTimeout` without a supplier, or with a zero or negative duration, throws `InvalidArgumentException`.
- `build()` does not reject a `SESSION` overrider that has neither fixed credentials nor a supplier. The client then fails later, so always set one of the two.

One overrider holds one refresh state, shared by every client built from it. Pass the same overrider to several clients to share refreshed credentials, and build a separate overrider for credentials that must not be shared.

---

## Example: A Long-Lived BucketClient

The supplier below stands in for your own credential source. `CredentialService` is a placeholder for whatever your application calls to obtain credentials. The environment variables stand in for your own configuration lookup.

```java
import com.salesforce.multicloudj.blob.client.BucketClient;
import com.salesforce.multicloudj.blob.driver.ListBlobsPageRequest;
import com.salesforce.multicloudj.blob.driver.ListBlobsPageResponse;
import com.salesforce.multicloudj.common.exceptions.SubstrateSdkException;
import com.salesforce.multicloudj.common.exceptions.UnknownException;
import com.salesforce.multicloudj.sts.model.CredentialsOverrider;
import com.salesforce.multicloudj.sts.model.CredentialsType;
import com.salesforce.multicloudj.sts.model.StsCredentials;
import java.io.IOException;
import java.time.Instant;
import java.util.function.Supplier;

public class RefreshableSessionExample {

  public static void main(String[] args) throws InterruptedException {
    String providerId = System.getenv("BLOB_PROVIDER");   // for example aws, gcp or ali
    String bucket = System.getenv("BLOB_BUCKET");
    String region = System.getenv("BLOB_REGION");

    // The SDK calls this method whenever the credentials need refreshing, not once per request.
    // It may run on any thread that needs credentials.
    Supplier<StsCredentials> credentialsSupplier = RefreshableSessionExample::fetchCredentials;

    CredentialsOverrider overrider =
        new CredentialsOverrider.Builder(CredentialsType.SESSION)
            .withSessionCredentialsSupplier(credentialsSupplier)
            .build();

    BucketClient bucketClient = BucketClient.builder(providerId)
        .withBucket(bucket)
        .withRegion(region)
        .withCredentialsOverrider(overrider)
        .build();

    // The client is built once. The same client keeps working across every refresh.
    for (int i = 1; i <= 12; i++) {
      try {
        ListBlobsPageResponse page =
            bucketClient.listPage(ListBlobsPageRequest.builder().withMaxResults(1).build());
        System.out.println("listing " + i + ": " + page.getBlobs().size() + " object(s)");
      } catch (SubstrateSdkException e) {
        System.out.println(
            "listing " + i + " failed: " + e.getClass().getSimpleName()
                + ", retryable=" + e.isRetryable());
      }
      Thread.sleep(10_000);
    }
  }

  /** Supplier body: called by the SDK to obtain fresh credentials. */
  private static StsCredentials fetchCredentials() {
    try {
      CredentialService.Issued issued = CredentialService.issue();
      // The expiration is mandatory. A source whose credentials do not expire reports the
      // instant at which it wants to be asked again.
      return new StsCredentials(
          issued.accessKeyId(),
          issued.secretAccessKey(),
          issued.sessionToken(),
          Instant.parse(issued.expiration()));
    } catch (IOException e) {
      // Failing to reach the source is transient, so report it with a retryable type.
      throw new UnknownException("Failed to obtain credentials", e);
    }
  }
}
```

The overrider is not specific to blob storage. The same object works on any client that honors it; see the support matrix below.

```java
KmsClient kmsClient = KmsClient.builder(providerId)
    .withRegion(region)
    .withKeyContainer(keyContainer)
    .withCredentialsOverrider(overrider)
    .build();
```

---

## How SESSION Refresh Works

| Aspect | Behavior |
|--------|----------|
| First call | The supplier is lazy. It is first called when the client first needs credentials. Some GCP clients fetch while the client is being built. |
| Expiration | The SDK uses the expiration the supplier returns. |
| Refresh start | At the expiration minus the smaller of 5 minutes and one fifth of the remaining lifetime, measured from the moment the supplier returns. Credentials valid for one hour start refreshing 5 minutes before they expire. Credentials valid for 10 minutes start refreshing 2 minutes before. |
| Minimum spacing | At least 1 second between successful refreshes. |
| Hard cutoff | Credentials are never served at or after the exact expiration. There is no clock-skew margin. |
| Per request | Every request asks the refreshing supplier for credentials. This is cheap while the credentials are fresh. |
| Concurrency | Only one supplier call is in flight at a time. When a refresh is due and valid credentials exist, one caller refreshes and the others keep using the current credentials. |

---

## Writing a Session Credentials Supplier

A supplier must:

- **Return an expiration.** Credentials without an expiration are rejected. If your source issues credentials that never expire, return the instant at which you want to be asked again.
- **Return complete credentials for the target cloud.** See Provider-Specific Notes for which fields each cloud reads.
- **Be thread-safe.** The SDK may call it from any thread.
- **Be allowed to block.** A supplier may do network I/O. Keep it as quick as you can.
- **Enforce its own I/O timeouts.** The refresh wait timeout does not bound the supplier call, and the SDK never interrupts a supplier. The caller that runs the supplier waits for as long as it runs. Other callers that have no servable credentials wait at most the refresh wait timeout and then fail with a retryable `DeadlineExceededException`.

Exception contract:

| The supplier throws | The caller sees |
|---------------------|-----------------|
| A `SubstrateSdkException` | The same exception, with its own `isRetryable()` value. Use this to choose between a retryable and a non-retryable failure. |
| Any other `Exception` | A retryable `UnknownException` with the original exception as the cause. |
| An `Error` | The `Error` propagates. |

Provider SDKs may wrap the supplier's exception, so the type a caller sees can differ from what the supplier threw. Inspect the cause chain if you need to recognize your own exceptions.

---

## SESSION Failure Behavior

| Situation | What happens |
|-----------|--------------|
| A refresh fails while the current credentials are still valid | The current credentials keep being served. The supplier is not called again for 10 seconds, or until the credentials expire. |
| The first fetch fails, or a fetch fails after the credentials expired | The failure is thrown to the caller. It is remembered for 10 seconds: during that window the same exception instance is rethrown without calling the supplier. A successful fetch clears it. |
| Other callers while no servable credentials exist and a fetch is in flight | They wait up to the refresh wait timeout, then fail with a retryable `DeadlineExceededException`. |
| The calling thread is interrupted while waiting | A non-retryable `DeadlineExceededException`, with the thread's interrupt flag restored. |
| The supplier returns a null result, a blank security token, a null expiration, or an expiration that is not in the future | The result is rejected and never cached. It counts as a failed fetch, like the first two rows, with a non-retryable `UnAuthorizedException`. The previous credentials keep being served only while they are valid. After they expire, or if there were none, the exception is thrown and remembered for 10 seconds. |
| The supplier returns credentials that a provider rejects for missing fields (see Provider-Specific Notes) | A non-retryable `UnAuthorizedException`. Unlike the checks above, these credentials replace the previous ones until the next refresh. |

---

## Assume a Role

With `ASSUME_ROLE`, the client assumes `role` using the application's ambient credentials as the source, and the cloud SDK renews the credentials.

```java
CredentialsOverrider overrider =
    new CredentialsOverrider.Builder(CredentialsType.ASSUME_ROLE)
        .withRole(roleId)
        .withSessionName("app-session")
        .withDurationSeconds(3600)
        .build();

BucketClient bucketClient = BucketClient.builder(providerId)
    .withBucket(bucket)
    .withRegion(region)
    .withCredentialsOverrider(overrider)
    .build();
```

- `withRole` takes the provider's role identifier. See Provider-Specific Notes.
- `withSessionName` and `withDurationSeconds` are optional. AWS uses both: it generates a session name when unset, and the service default duration applies when the duration is unset. GCP ignores the session name and takes an optional duration. Alibaba blob storage uses both: the duration defaults to 3600 seconds and a session name is generated when unset.
- `withSessionCredentialsSupplier` and `withRefreshWaitTimeout` are rejected with `InvalidArgumentException` on this type.
- Refresh is lazy: an idle client does not refresh. The cloud SDK renews the credentials when a request needs them.

---

## Assume a Role with Web Identity

With `ASSUME_ROLE_WEB_IDENTITY`, the client exchanges an identity token for credentials for `role`. You supply the token. The example is AWS-style.

```java
Supplier<String> tokenSupplier = () -> oidcTokenProvider.currentToken();

CredentialsOverrider overrider =
    new CredentialsOverrider.Builder(CredentialsType.ASSUME_ROLE_WEB_IDENTITY)
        .withRole("arn:aws:iam::123456789012:role/app-role")
        .withWebIdentityTokenSupplier(tokenSupplier)
        .build();

BucketClient bucketClient = BucketClient.builder(providerId)
    .withBucket(bucket)
    .withRegion(region)
    .withCredentialsOverrider(overrider)
    .build();
```

The `role` value in this example is an AWS role ARN. On GCP, `role` is instead the full resource name of the Workload Identity Pool provider, which is the audience, so do not copy an ARN there. See Provider-Specific Notes.

> `withWebIdentityTokenSupplier` returns an OIDC or identity token (`Supplier<String>`) that is exchanged for credentials. It is not the credentials supplier of the `SESSION` type. The builder rejects `withSessionCredentialsSupplier` and `withRefreshWaitTimeout` on the assume-role types, and the `SESSION` refresh contract described in this guide does not apply to them.

- A web identity overrider without a token supplier fails when the client is built, with an `IllegalArgumentException` on AWS and GCP. The overrider builder itself does not check this.
- `withSessionName` and `withDurationSeconds` are optional. AWS uses both, as for `ASSUME_ROLE`. GCP ignores both.
- `withSessionCredentialsSupplier` and `withRefreshWaitTimeout` are rejected with `InvalidArgumentException` on this type.
- The token supplier is called on the thread that needs credentials and may block, so keep it quick. It must not call back into the same client.
- If the token supplier throws or returns an invalid token, the error comes from the cloud SDK's credential resolution. The exception type is not guaranteed.
- Refresh is lazy: an idle client does not refresh.

---

## Support Matrix

Legend: **Fixed + supplier** means a fixed `SESSION` override and a supplier are both honored. **Ignored** means the builder accepts the overrider but the client uses its default credentials, whatever the type. **Not supported** means the type is not honored. **No overrider** means the client has no overrider API.

### SESSION

| Service | Client | GCP | AWS | ALI |
|---------|--------|-----|-----|-----|
| Blob | `BucketClient`, `AsyncBucketClient`, `BlobClient` | ✅ Fixed + supplier | ✅ Fixed + supplier | ✅ Fixed + supplier |
| Docstore | `DocStoreClient` | ❌ Ignored (Firestore) | ✅ Fixed + supplier | ✅ Fixed + supplier |
| Pub/Sub | `TopicClient`, `SubscriptionClient` | ✅ Fixed + supplier | ✅ Fixed + supplier | ✅ Fixed + supplier |
| KMS | `KmsClient` | ✅ Fixed + supplier | ✅ Fixed + supplier | ✅ Fixed + supplier |
| IAM | `IamClient` | ❌ Ignored | ✅ Fixed + supplier | ✅ Fixed + supplier |
| Container Registry | `ContainerRegistryClient` | ✅ Fixed + supplier | ✅ Fixed + supplier | N/A (no module) |
| STS | `StsClient`, `StsVerifier` | No overrider | No overrider | No overrider |
| STS | `StsUtilities` | ❌ Supplier rejected, fixed ignored | ✅ Fixed + supplier | ✅ Fixed + supplier |
| DB Backup Restore | `DBBackupRestoreClient` | No overrider | No overrider | No overrider |

### ASSUME_ROLE and ASSUME_ROLE_WEB_IDENTITY

Columns are `ASSUME_ROLE` (AR) and `ASSUME_ROLE_WEB_IDENTITY` (WI) for each provider.

| Service | Client | GCP AR | GCP WI | AWS AR | AWS WI | ALI AR | ALI WI |
|---|---|---|---|---|---|---|---|
| Blob | `BucketClient`, `AsyncBucketClient`, `BlobClient` | ✅ Supported | ✅ Supported | ✅ Supported | ✅ Supported | ✅ Supported | ❌ Not supported |
| Docstore | `DocStoreClient` | ❌ Ignored (Firestore) | ❌ Ignored (Firestore) | ✅ Supported | ✅ Supported | ❌ Not supported | ❌ Not supported |
| Pub/Sub | `TopicClient`, `SubscriptionClient` | ✅ Supported | ✅ Supported | ✅ Supported | ✅ Supported | ❌ Rejected with `UnSupportedOperationException` | ❌ Rejected with `UnSupportedOperationException` |
| KMS | `KmsClient` | ✅ Supported | ✅ Supported | ✅ Supported | ✅ Supported | ❌ Rejected with `UnSupportedOperationException` | ❌ Rejected with `UnSupportedOperationException` |
| IAM | `IamClient` | ❌ Ignored | ❌ Ignored | ✅ Supported | ✅ Supported | ❌ Rejected with `UnSupportedOperationException` | ❌ Rejected with `UnSupportedOperationException` |
| Container Registry | `ContainerRegistryClient` | ✅ Supported | ✅ Supported | ✅ Supported | ✅ Supported | N/A (no module) | N/A (no module) |
| STS | `StsClient`, `StsVerifier` | No overrider | No overrider | No overrider | No overrider | No overrider | No overrider |
| STS | `StsUtilities` | Only `role` is used (impersonation); other fields unused | Only `role` is used (impersonation); other fields unused | ❌ Not supported | ❌ Not supported | ❌ Not supported | ❌ Not supported |
| DB Backup Restore | `DBBackupRestoreClient` | No overrider | No overrider | No overrider | No overrider | No overrider | No overrider |

The following clients do not honor the overrider you pass them:

- The GCP Firestore docstore client and the GCP IAM client accept the overrider and ignore it, for every type. They use the default credential chain.
- `StsClient` and `StsVerifier` have no overrider and always use the default credential chain.
- `StsUtilities` on GCP rejects a `SESSION` supplier with `UnSupportedOperationException` at construction, and ignores fixed `SESSION` credentials. Signing uses the default credentials. For the assume-role types it uses only `role`, as the service account to impersonate; the token supplier, duration and session name are unused.
- The database backup and restore clients have no overrider API in any provider.

---

## Provider-Specific Notes

**AWS**
- `role` is an IAM role ARN. `sessionName` defaults to a generated name starting with `multicloudj-`. `durationSeconds` is optional and the service default applies when unset.
- For web identity, the token supplier is called each time credentials are fetched, not once when the client is built. The cloud SDK renews the credentials.
- For `SESSION`, requires a non-blank access key id, secret access key and session token. A missing field fails with `UnAuthorizedException`.

**GCP**
- For `ASSUME_ROLE`, `role` is the email of the service account to impersonate, and the source credentials are the application default credentials. It fails if there are none. `sessionName` is ignored and `durationSeconds` is optional. The cloud auth library renews the credentials.
- For `ASSUME_ROLE_WEB_IDENTITY`, `role` is the full resource name of the Workload Identity Pool provider, which is the audience. No service account is involved, and `durationSeconds` and `sessionName` are ignored. The token supplier is called once while the client is built and again on every token refresh. The token type (a JWT or a URL-encoded signed identity request) is inferred from the first token, so every later token must have the same format.
- For `SESSION`, only the security token is read. It is used as a bearer access token, and the access key id and secret are ignored.
- Fixed `SESSION` credentials become a bearer token with no expiration and are never refreshed. A supplier is the only way to get refreshing credentials.

**Alibaba Cloud**
- `ASSUME_ROLE` is supported for blob storage only. `role` is a RAM role ARN. `durationSeconds` defaults to 3600 and `sessionName` defaults to a generated name. Credentials are refreshed lazily once 80% of the requested duration has passed since they were fetched.
- `ASSUME_ROLE_WEB_IDENTITY` is not supported.
- For `SESSION`, requires a non-blank access key id, secret access key and security token. A missing field fails with `UnAuthorizedException`.
- KMS accepts `SESSION` credentials only.

---

## Known Limits

- **Alibaba Cloud object storage.** The underlying SDK wraps a supplier failure raised while signing a request in its own credentials-fetch exception. Callers see a retryable `UnknownException` with the cause chain. Failures while generating presigned URLs propagate unchanged.
- **Alibaba Cloud Pub/Sub.** The underlying SDK swallows credential provider failures and would send an unsigned request, so the client checks the supplier before each service call to surface the real failure. Credentials that expire between that check and the SDK's own resolution fail at the service as unauthenticated. A bad token maps to a retryable `UnknownException`. A non-retryable receive failure puts the subscription into a permanent error state. Acknowledgment failures are asynchronous: retryable ones are silent, and non-retryable ones become a permanent error.
- **Fixed credentials are not checked for blank fields.** The blank-field checks apply to supplier results. Fixed `SESSION` credentials with a blank field fail later, at the service.
- **Alibaba Cloud assume-role types.** Blob storage supports `ASSUME_ROLE` but not `ASSUME_ROLE_WEB_IDENTITY`. Docstore supports neither. Pub/Sub and KMS reject both with `UnSupportedOperationException`. Use `SESSION` where an assume-role type is not available.
- **No clock-skew margin.** The SDK serves credentials until their exact expiration. If a service rejects credentials slightly before that instant, calls can fail near the end of the lifetime.
- **Unset source.** A `SESSION` overrider with neither fixed credentials nor a supplier builds successfully and fails later.
