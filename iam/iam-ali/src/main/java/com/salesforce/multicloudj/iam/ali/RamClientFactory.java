package com.salesforce.multicloudj.iam.ali;

import com.aliyun.ram20150501.Client;
import com.aliyun.teaopenapi.models.Config;
import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.exceptions.UnSupportedOperationException;
import com.salesforce.multicloudj.common.retries.RetryConfig;
import com.salesforce.multicloudj.sts.model.CredentialsOverrider;
import com.salesforce.multicloudj.sts.model.CredentialsType;
import com.salesforce.multicloudj.sts.model.StsCredentials;
import java.net.URI;
import java.util.Locale;
import org.apache.commons.lang3.StringUtils;

/** Builds the RAM client from the builder's endpoint, timeout and credential settings. */
final class RamClientFactory {

  /** RAM is a global service: it has no regional endpoints. */
  private static final String DEFAULT_ENDPOINT = "ram.aliyuncs.com";

  private static final int MAX_TIMEOUT_MILLIS = Integer.MAX_VALUE;

  private RamClientFactory() {}

  static Client create(AliIam.Builder builder) {
    Config config = config(builder);
    try {
      return new Client(config);
    } catch (RuntimeException e) {
      throw e;
    } catch (Exception e) {
      throw new RamCallException(e);
    }
  }

  static Config config(AliIam.Builder builder) {
    Config config = new Config();
    URI endpoint = builder.getEndpoint();
    if (endpoint != null) {
      if (endpoint.getAuthority() == null) {
        throw new InvalidArgumentException("endpoint must include a host");
      }
      if (endpoint.getUserInfo() != null) {
        throw new InvalidArgumentException("endpoint must not contain user information");
      }
      config.setEndpoint(endpoint.getAuthority());
      if (endpoint.getScheme() != null) {
        config.setProtocol(protocolOf(endpoint));
      }
    } else {
      config.setEndpoint(DEFAULT_ENDPOINT);
    }
    if (builder.getRegion() != null) {
      config.setRegionId(builder.getRegion());
    }
    RetryConfig retryConfig = builder.getRetryConfig();
    if (retryConfig != null && retryConfig.getAttemptTimeout() != null) {
      int timeout = (int) Math.min(retryConfig.getAttemptTimeout(), MAX_TIMEOUT_MILLIS);
      config.setConnectTimeout(timeout);
      config.setReadTimeout(timeout);
    }
    applyCredentials(config, builder.getCredentialsOverrider());
    return config;
  }

  private static String protocolOf(URI endpoint) {
    String scheme = endpoint.getScheme().toLowerCase(Locale.ROOT);
    if (!scheme.equals("http") && !scheme.equals("https")) {
      throw new InvalidArgumentException("endpoint scheme must be http or https");
    }
    return scheme;
  }

  private static void applyCredentials(Config config, CredentialsOverrider overrider) {
    if (overrider == null || overrider.getType() == null) {
      try {
        config.setCredential(new com.aliyun.credentials.Client());
      } catch (RuntimeException e) {
        throw e;
      } catch (Exception e) {
        throw new RamCallException(e);
      }
      return;
    }
    if (overrider.getType() != CredentialsType.SESSION) {
      throw new UnSupportedOperationException(
          "credentials type " + overrider.getType() + " is not supported");
    }
    if (overrider.getSessionCredentialsSupplier() != null) {
      config.setCredential(
          SupplierCredentialsProvider.credentialClient(overrider.getSessionCredentialsSupplier()));
      return;
    }
    StsCredentials credentials = overrider.getSessionCredentials();
    if (credentials == null
        || StringUtils.isBlank(credentials.getAccessKeyId())
        || StringUtils.isBlank(credentials.getAccessKeySecret())) {
      throw new InvalidArgumentException(
          "session credentials with an access key id and secret are required");
    }
    config.setAccessKeyId(credentials.getAccessKeyId());
    config.setAccessKeySecret(credentials.getAccessKeySecret());
    if (credentials.getSecurityToken() != null) {
      if (StringUtils.isBlank(credentials.getSecurityToken())) {
        throw new InvalidArgumentException("session security token must not be blank when set");
      }
      config.setSecurityToken(credentials.getSecurityToken());
      config.setType("sts");
    }
  }
}
