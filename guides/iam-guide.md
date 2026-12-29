---
layout: default
title: How to IAM
nav_order: 5
parent: Usage Guides
---
# IAM

The `IamClient` class in the `multicloudj` library provides a comprehensive, cloud-agnostic interface to interact with Identity and Access Management services like AWS IAM, GCP IAM and Alibaba Cloud RAM.

This client enables creating and managing identities (roles, service accounts), attaching and managing inline policies, and configuring trust relationships across multiple cloud providers with a consistent API.

---

## Feature Support Across Providers

### Core API Features

| Feature Name | GCP              | AWS | ALI | Comments |
|--------------|------------------|-----|-----|----------|
| **Create Identity** | ✅ Supported      | ✅ Supported | ✅ Supported | Create roles/service accounts with optional trust and options |
| **Get Identity** | ✅ Supported      | ✅ Supported | ✅ Supported | Retrieve identity metadata (ARN, email, or roleId) |
| **Delete Identity** | ✅ Supported      | ✅ Supported | ✅ Supported | Remove an identity from the cloud provider |
| **Attach Inline Policy** | ✅ Supported | ✅ Supported | ✅ Supported | Attach a policy document to an identity |
| **Get Attached Policies** | ✅ Supported      | ✅ Supported | ✅ Supported | List inline policies attached to an identity |
| **Get Inline Policy Details** | ✅ Supported      | ✅ Supported | ✅ Supported | Retrieve policy document details |
| **Remove Policy** | ✅ Supported      | ✅ Supported | ✅ Supported | Remove an inline policy from an identity |

### Configuration Options

| Configuration | GCP | AWS | ALI | Comments |
|---------------|-----|-----|-----|----------|
| **Trust Configuration** | ✅ Supported | ✅ Supported | ✅ Supported | Principals and conditions for assume/impersonate |
| **Endpoint Override** | ✅ Supported | ✅ Supported | ✅ Supported | Custom endpoint configuration |
| **Credentials Override** | ✅ Supported | ✅ Supported | ✅ Supported | Custom credential providers via STS |

### Provider IDs

| Provider | Provider ID |
|----------|-------------|
| AWS | `aws` |
| GCP (Google Cloud Platform) | `gcp` |
| Alibaba Cloud (RAM) | `ali` |

---

### Provider-Specific Notes

**AWS (IAM)**
- Tenant ID is the AWS account ID (12-digit). IAM is global per partition; region is used by the IAM client to resolve the partition and its endpoint.
- Get inline policy details: `policyName` is required.

**GCP (IAM)**
- Tenant ID: for identity operations use project ID (or `projects/...`); for policy operations use the resource that owns the IAM policy (e.g. `projects/my-project`, `folders/123`).
- Create Identity creates a Service Account on GCP. You provide the service account ID; it returns email `{id}@{project}.iam.gserviceaccount.com`. Create options are unused.
- Attach policy: the policy principal is the IAM member (e.g. `serviceAccount:...`); policy actions are GCP role names (e.g. `roles/storage.objectViewer`). Get inline policy details: `roleName` is required; `policyName` is not used.
- Remove policy: `policyName` is the role name to remove.

**Alibaba Cloud (RAM)**
- Tenant ID is the Alibaba Cloud account ID. It is required by the client but only `createIdentity` uses it, as the account in the default trust principal.
- Region is optional: RAM is a global service and has no regional endpoints, so `withRegion` does not change the endpoint (the default endpoint is `ram.aliyuncs.com`).
- `createIdentity` ignores `path` and `permissionBoundary` without error or warning, so no permission boundary is in effect. Do not rely on one.
- RAM has no inline role policies. Each inline policy is emulated by one RAM custom policy attached to the role, named `mcj-<hash>-<policy name>` and proved to be ours by ownership tags. Because ownership rests on tags, do not grant the RAM tagging permissions to identities that must not forge or strip it.
- Limits surface as errors: RAM limits the number of custom policies per role (10 at the time of writing, shared with other custom policies), and exceeding it throws `ResourceExhaustedException`. RAM policy names are case-insensitive, so attaching `foo` when `Foo` exists throws `ResourceConflictException`; use consistent casing. Overwriting with a different document also conflicts while another role, user or group uses the policy.
- Portable actions, resources and conditions that RAM cannot represent are rejected with `InvalidArgumentException`. The OSS actions for versioned reads, tagging and multipart uploads are neither granted by an Allow nor blocked by a Deny, unless the Deny uses the storage wildcard (`StorageActions.ALL`). `IamActions.PUT_ROLE_POLICY` is an escalation-class permission, so grant it sparingly.
- Removing a policy that another entity still uses detaches it from the role, keeps it, and then throws `ResourceConflictException`. A permission failure part-way through leaves the policy detached but still present.
- `deleteIdentity` throws `ResourceConflictException`, before any change, if an attached policy is not managed by this provider. Otherwise it removes the owned policies one at a time, stops at the first failure without rolling back, and then deletes the role.

---

## Creating the Client

### Basic Client

```java
IamClient iamClient = IamClient.builder("aws")
    .withRegion("us-west-2")
    .build();
```

Use the appropriate provider ID: `"aws"`, `"gcp"` or `"ali"`. The client implements `AutoCloseable`; use try-with-resources or call `close()` when done.

You can also override the endpoint or supply custom credentials:

```java
IamClient iamClient = IamClient.builder("aws")
    .withRegion("us-west-2")
    .withEndpoint(URI.create("https://iam.custom-endpoint.com"))
    .withCredentialsOverrider(credentialsOverrider)
    .build();
```

---

## Identity Operations

### Creating an Identity

```java
try (IamClient iamClient = IamClient.builder("aws").withRegion("us-west-2").build()) {

    String identityId = iamClient.createIdentity(
        "MyRole",
        "Example role for storage access",
        "123456789012",
        "us-west-2",
        Optional.empty(),
        Optional.empty()
    );
}
```

With trust configuration:

```java
TrustConfiguration trustConfig = TrustConfiguration.builder()
    .addTrustedPrincipal("arn:aws:iam::123456789012:root")
    .build();

String identityId = iamClient.createIdentity(
    "CrossAccountRole",
    "Role assumable by account 123456789012",
    "123456789012",
    "us-west-2",
    Optional.of(trustConfig),
    Optional.empty()
);
```

With creation options (path, max session duration, permission boundary):

```java
CreateOptions options = CreateOptions.builder()
    .path("/service-roles/")
    .maxSessionDuration(3600)
    .build();

String identityId = iamClient.createIdentity(
    "ServiceRole",
    "Role for backend service",
    "123456789012",
    "us-west-2",
    Optional.empty(),
    Optional.of(options)
);
```

If an identity with the same name already exists, `createIdentity` does not fail and returns the existing identifier. On AWS and Alibaba Cloud it updates the existing role and replaces its trust policy, without checking who created it. On GCP the service account is left as is and the trusted principals are added as bindings, never removed.

### Getting Identity Metadata

```java
String identityInfo = iamClient.getIdentity("MyRole", "123456789012", "us-west-2");
```

### Deleting an Identity

```java
iamClient.deleteIdentity("MyRole", "123456789012", "us-west-2");
```

---

## Policy Operations

### Building a Policy Document

A policy document is composed of one or more `Statement` objects. Each statement is built with `Statement.builder()` and added to the document with `.statement(...)`. Actions are substrate-neutral `Action` values (use the pre-defined constants in `StorageActions`, `ComputeActions`, and `IamActions`, or `Action.of("service:operation")` for custom actions), and effects use the `Effect` enum.

```java
PolicyDocument policy = PolicyDocument.builder()
    .name("StorageAccess")
    .version("2012-10-17")
    .statement(Statement.builder()
        .sid("StorageAccess")
        .effect(Effect.ALLOW)
        .action(StorageActions.GET_OBJECT)
        .action(StorageActions.PUT_OBJECT)
        .resource("storage://my-bucket/*")
        .condition(ConditionOperator.STRING_EQUALS, "aws:RequestedRegion", "us-west-2")
        .build())
    .build();
```

You can also create custom actions:

```java
Statement statement = Statement.builder()
    .sid("CustomAccess")
    .effect(Effect.ALLOW)
    .action(Action.of("storage:GetObject"))
    .resource("storage://my-bucket/*")
    .build();
```

### Attaching an Inline Policy

```java
iamClient.attachInlinePolicy(AttachInlinePolicyRequest.builder()
    .policyDocument(policy)
    .tenantId("123456789012")
    .region("us-west-2")
    .identityName("MyRole")
    .build());
```

### Listing Attached Policies

```java
List<String> policyNames = iamClient.getAttachedPolicies(GetAttachedPoliciesRequest.builder()
    .identityName("MyRole")
    .tenantId("123456789012")
    .region("us-west-2")
    .build());
policyNames.forEach(name -> System.out.println("Policy: " + name));
```

### Getting Inline Policy Details

```java
String policyJson = iamClient.getInlinePolicyDetails(GetInlinePolicyDetailsRequest.builder()
    .identityName("MyRole")
    .policyName("StorageAccess")
    .tenantId("123456789012")
    .region("us-west-2")
    .build());
```

> On GCP, set `roleName` instead of `policyName` (the role to inspect). See Provider-Specific Notes above.

### Removing a Policy

```java
iamClient.removePolicy("MyRole", "StorageAccess", "123456789012", "us-west-2");
```

---

**Important:** Parameter semantics (identityName, policyName, roleName, tenantId) differ by provider. See Provider-Specific Notes above.

---

## Error Handling

### Exception Handling

All IAM operations may throw `SubstrateSdkException`:

```java
try {
    String identityId = iamClient.createIdentity("MyRole", "Description", "123456789012", "us-west-2",
        Optional.empty(), Optional.empty());
} catch (SubstrateSdkException e) {
    // Handle access denied, validation errors, etc.
    e.printStackTrace();
}
```
