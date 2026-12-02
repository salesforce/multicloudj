package com.salesforce.multicloudj.dbcredentials.ali;

import com.aliyun.kms20160120.Client;
import com.aliyun.tea.TeaException;
import com.aliyun.teaopenapi.models.Config;
import com.aliyun.teaopenapi.models.OpenApiRequest;
import com.aliyun.teautil.models.RuntimeOptions;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.InetSocketAddress;
import java.net.ProxySelector;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

/**
 * Instance-owned HTTP transport for the generated secret API, with SDK RPC signing and encoding.
 * Tea caches HTTP clients process-wide by host, proxy, and timeouts. Using the remaining deadline
 * as the timeout on each attempt would keep adding cache entries. Owning one transport per identity
 * avoids that growth and allows redirect rejection without changing shared clients.
 */
final class IsolatedKmsClient extends Client {
  private static final ObjectMapper JSON = new ObjectMapper();
  private final HttpClient transport;
  private final URI endpoint;

  IsolatedKmsClient(Config config) throws Exception {
    this(config, null);
  }

  IsolatedKmsClient(Config config, HttpClient sharedTransport) throws Exception {
    super(config);
    _signatureAlgorithm = "v2";
    endpoint =
        URI.create(
            (config.getProtocol() == null ? "https" : config.getProtocol())
                + "://"
                + config.getEndpoint()
                + "/");
    if (sharedTransport != null) {
      transport = sharedTransport;
      return;
    }
    var builder =
        HttpClient.newBuilder()
            .followRedirects(HttpClient.Redirect.NEVER)
            .connectTimeout(
                Duration.ofMillis(
                    config.getConnectTimeout() == null ? 30000 : config.getConnectTimeout()));
    String configuredProxy =
        config.getHttpsProxy() != null ? config.getHttpsProxy() : config.getHttpProxy();
    if (configuredProxy != null) {
      URI proxy = URI.create(configuredProxy);
      if (proxy.getHost() == null || proxy.getUserInfo() != null) {
        throw new IllegalArgumentException("Invalid proxy configuration");
      }
      builder.proxy(
          ProxySelector.of(
              new InetSocketAddress(
                  proxy.getHost(), proxy.getPort() < 0 ? 8080 : proxy.getPort())));
    }
    transport = builder.build();
  }

  HttpClient transport() {
    return transport;
  }

  @Override
  public Map<String, ?> doRPCRequest(
      String action,
      String version,
      String protocol,
      String method,
      String authType,
      String bodyType,
      OpenApiRequest request,
      RuntimeOptions runtime)
      throws Exception {
    if (!"GetSecretValue".equals(action) || !"POST".equals(method)) {
      throw new UnsupportedOperationException("Only secret retrieval is supported");
    }
    Map<String, String> parameters = new HashMap<>();
    if (request.getQuery() != null) {
      parameters.putAll(request.getQuery());
    }
    parameters.put("Action", action);
    parameters.put("Version", version);
    parameters.put("Format", "JSON");
    parameters.put("RegionId", _regionId);
    var credentials = _credential.getCredential();
    parameters.put("AccessKeyId", credentials.getAccessKeyId());
    parameters.put("SignatureMethod", "HMAC-SHA1");
    parameters.put("SignatureVersion", "1.0");
    parameters.put("Timestamp", com.aliyun.openapiutil.Client.getTimestamp());
    parameters.put("SignatureNonce", UUID.randomUUID().toString());
    String session = credentials.getSecurityToken();
    if (session != null && !session.isEmpty()) {
      parameters.put("SecurityToken", session);
    }
    parameters.put(
        "Signature",
        com.aliyun.openapiutil.Client.getRPCSignature(
            parameters, method, credentials.getAccessKeySecret()));
    String form = com.aliyun.openapiutil.Client.toForm(parameters);
    int timeout = runtime.getReadTimeout() == null ? 30000 : runtime.getReadTimeout().intValue();
    var outgoing =
        HttpRequest.newBuilder(endpoint)
            .timeout(Duration.ofMillis(timeout))
            .header("Content-Type", "application/x-www-form-urlencoded; charset=utf-8")
            .POST(HttpRequest.BodyPublishers.ofString(form))
            .build();
    HttpResponse<byte[]> response;
    try {
      response = transport.send(outgoing, HttpResponse.BodyHandlers.ofByteArray());
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw interrupted;
    }
    if (response.statusCode() >= 300 && response.statusCode() < 400) {
      throw new TeaException(
          Map.of("code", "RedirectRejected", "message", "Credential service redirect rejected"));
    }
    Map<String, Object> body =
        JSON.readValue(response.body(), new TypeReference<Map<String, Object>>() {});
    if (response.statusCode() < 200 || response.statusCode() >= 300) {
      String code = body.get("Code") instanceof String value ? value : "CredentialServiceFailure";
      throw new TeaException(Map.of("code", code, "message", "Credential service request failed"));
    }
    return Map.of("body", body, "statusCode", response.statusCode(), "headers", Map.of());
  }
}
