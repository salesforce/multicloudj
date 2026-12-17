package com.salesforce.multicloudj.dbcredentials.ali;

import com.aliyun.kms20160120.Client;
import com.aliyun.kms20160120.models.GetSecretValueRequest;
import com.aliyun.tea.TeaException;
import com.aliyun.teaopenapi.models.Config;
import com.aliyun.teautil.models.RuntimeOptions;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.auto.service.AutoService;
import com.salesforce.multicloudj.common.exceptions.ExceptionHandler;
import com.salesforce.multicloudj.common.exceptions.ResourceExhaustedException;
import com.salesforce.multicloudj.common.exceptions.SubstrateSdkException;
import com.salesforce.multicloudj.dbcredentials.driver.AbstractDbCredentials;
import com.salesforce.multicloudj.dbcredentials.driver.ConnectionContext;
import com.salesforce.multicloudj.dbcredentials.driver.CredentialCache;
import com.salesforce.multicloudj.dbcredentials.driver.DbCredentials;
import com.salesforce.multicloudj.dbcredentials.driver.RefreshMode;
import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.function.Function;

/** Retrieves externally managed RDS account/password generations; never provisions secrets. */
@AutoService(AbstractDbCredentials.class)
public final class AliDbCredentials extends AbstractDbCredentials {
  private static final ObjectMapper JSON = new ObjectMapper();
  private final CredentialCache cache;
  private final AliConfiguration environment;
  private final Function<AliConfiguration, Client> clients;
  private final Function<AliConfiguration, com.aliyun.credentials.Client> credentialFactory;
  private final java.util.Map<AliConfiguration.Identity, IdentityResources> resources =
      new java.util.HashMap<>();

  private static final class IdentityResources {
    com.aliyun.credentials.Client credentials;
    java.net.http.HttpClient transport;
  }

  private record Identity(String region, String secret, AliConfiguration.Identity identity) {}

  public AliDbCredentials() {
    this(new Builder());
  }

  private AliDbCredentials(Builder builder) {
    this(
        new AliConfiguration(System::getenv),
        null,
        Clock.systemUTC(),
        AliDbCredentials::createCredentials,
        builder);
  }

  AliDbCredentials(
      AliConfiguration environment, Function<AliConfiguration, Client> clients, Clock clock) {
    this(environment, clients, clock, AliDbCredentials::createCredentials);
  }

  AliDbCredentials(
      AliConfiguration environment,
      Function<AliConfiguration, Client> clients,
      Clock clock,
      Function<AliConfiguration, com.aliyun.credentials.Client> credentialFactory) {
    this(environment, clients, clock, credentialFactory, new Builder());
  }

  private AliDbCredentials(
      AliConfiguration environment,
      Function<AliConfiguration, Client> clients,
      Clock clock,
      Function<AliConfiguration, com.aliyun.credentials.Client> credentialFactory,
      Builder builder) {
    super(builder);
    this.environment = environment;
    this.credentialFactory = credentialFactory;
    this.clients = clients == null ? this::createClient : clients;
    this.cache = new CredentialCache(clock);
  }

  @Override
  public String getProviderId() {
    return "ali";
  }

  @Override
  protected DbCredentials doResolve(ConnectionContext target, RefreshMode mode) {
    var config = environment.forConnection(target);
    if (target.option("region") != null) {
      config = config.withRegion(target.option("region"));
    }
    String name = target.option("secretName");
    if (name == null || name.isBlank()) {
      throw new IllegalArgumentException("A secret name is required");
    }
    var identity = new Identity(config.region(), name, config.identity());
    var effective = config;
    var resolved =
        cache.resolve(identity, target, mode, () -> fetch(clients.apply(effective), name, target));
    if (target.option("authUser") != null
        && !Objects.equals(target.option("authUser"), resolved.username())) {
      throw new IllegalArgumentException("Secret account does not match authentication account");
    }
    return resolved;
  }

  private DbCredentials fetch(Client client, String name, ConnectionContext target) {
    try {
      var runtime = new RuntimeOptions().setAutoretry(false).setMaxAttempts(1);
      var response = retrieve(client, name, target, runtime);
      var body = response.getBody();
      if (body == null || body.getSecretData() == null) {
        throw new IllegalArgumentException("Secret has no credential data");
      }
      var data = parseSecret(body.getSecretData());
      if (!data.path("AccountName").isTextual()
          || data.path("AccountName").asText().isBlank()
          || !data.path("AccountPassword").isTextual()
          || data.path("AccountPassword").asText().isEmpty()) {
        throw new IllegalArgumentException("Secret must contain an account and password");
      }
      Instant expiry =
          body.getNextRotationDate() == null || body.getNextRotationDate().isBlank()
              ? null
              : Instant.parse(body.getNextRotationDate());
      return new DbCredentials(
          data.get("AccountName").asText(),
          data.get("AccountPassword").asText(),
          expiry,
          body.getVersionId());
    } catch (RuntimeException nativeFailure) {
      throw nativeFailure;
    } catch (Exception checked) {
      throw new CredentialCallException(checked);
    }
  }

  // Parser messages quote the input, which here is the secret payload, so the cause is dropped.
  private static JsonNode parseSecret(String secretData) {
    try {
      return JSON.readTree(secretData);
    } catch (JsonProcessingException malformed) {
      throw new IllegalArgumentException("Secret data is not valid JSON");
    }
  }

  private com.aliyun.kms20160120.models.GetSecretValueResponse retrieve(
      Client client, String name, ConnectionContext target, RuntimeOptions runtime)
      throws Exception {
    for (int attempt = 1; ; attempt++) {
      runtime
          .setConnectTimeout(target.deadline().remainingMillis())
          .setReadTimeout(target.deadline().remainingMillis());
      try {
        return client.getSecretValueWithOptions(
            new GetSecretValueRequest().setSecretName(name).setVersionStage("ACSCurrent"), runtime);
      } catch (TeaException failure) {
        String code = failure.getCode();
        boolean retryable =
            code != null
                && (code.contains("Throttl")
                    || code.contains("ServiceUnavailable")
                    || code.equals("InternalFailure")
                    || code.equals("ServerBusy"));
        if (!retryable || attempt >= 3) {
          throw failure;
        }
      } catch (java.io.IOException transientFailure) {
        if (attempt >= 3) {
          throw transientFailure;
        }
      }
      long cap = Math.min(1000, (long) target.retryBackoffMillis() << (attempt - 1));
      long wait = cap == 0 ? 0 : java.util.concurrent.ThreadLocalRandom.current().nextLong(cap + 1);
      try {
        Thread.sleep(Math.min(wait, target.deadline().remainingMillis()));
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        throw interrupted;
      }
    }
  }

  Client createClient(AliConfiguration settings) {
    try {
      var config =
          new Config()
              .setRegionId(settings.region())
              .setEndpoint("kms." + settings.region() + ".aliyuncs.com")
              .setProtocol("https");
      String endpoint = settings.endpoint();
      if (endpoint != null) {
        java.net.URI uri = java.net.URI.create(endpoint);
        if (!"https".equals(uri.getScheme())
            || uri.getHost() == null
            || uri.getUserInfo() != null
            || uri.getQuery() != null) {
          throw new IllegalArgumentException("KMS endpoint must be HTTPS");
        }
        config.setEndpoint(uri.getAuthority());
      }
      String proxy = settings.proxyEndpoint();
      if (proxy != null) {
        config.setHttpProxy(proxy).setHttpsProxy(proxy);
      }
      IdentityResources owned;
      synchronized (resources) {
        var identity = settings.identity();
        owned = resources.get(identity);
        if (owned == null) {
          if (resources.size() >= 128) {
            throw new ResourceExhaustedException("Identity resource capacity exceeded");
          }
          owned = new IdentityResources();
          resources.put(identity, owned);
        }
      }
      synchronized (owned) {
        if (owned.credentials == null) {
          owned.credentials = credentialFactory.apply(settings);
        }
        config.setCredential(owned.credentials);
        var client = new IsolatedKmsClient(config, owned.transport);
        owned.transport = client.transport();
        return client;
      }
    } catch (RuntimeException nativeFailure) {
      throw nativeFailure;
    } catch (Exception checked) {
      throw new CredentialCallException(checked);
    }
  }

  static com.aliyun.credentials.Client createCredentials(AliConfiguration settings) {
    if (settings.optional("ALIBABA_CLOUD_OIDC_TOKEN_FILE") == null) {
      return new com.aliyun.credentials.Client();
    }
    var config =
        new com.aliyun.credentials.models.Config()
            .setType("oidc_role_arn")
            .setRoleArn(settings.required("ALIBABA_CLOUD_ROLE_ARN"))
            .setOidcProviderArn(settings.required("ALIBABA_CLOUD_OIDC_PROVIDER_ARN"))
            .setOidcTokenFilePath(settings.required("ALIBABA_CLOUD_OIDC_TOKEN_FILE"))
            .setRoleSessionName(settings.optional("ALIBABA_CLOUD_ROLE_SESSION_NAME"));
    return new com.aliyun.credentials.Client(config);
  }

  @Override
  public SubstrateSdkException mapException(Throwable failure) {
    return ExceptionHandler.build(
        ErrorCodeMapping.getException(failure), failure);
  }

  private static final class CredentialCallException extends RuntimeException {
    CredentialCallException(Throwable cause) {
      super(cause);
    }
  }

  @Override
  public Builder builder() {
    return new Builder();
  }

  public static final class Builder
      extends AbstractDbCredentials.Builder<AliDbCredentials, Builder> {
    public Builder() {
      providerId("ali");
    }

    @Override
    public Builder self() {
      return this;
    }

    @Override
    public AliDbCredentials build() {
      return new AliDbCredentials(this);
    }
  }
}
