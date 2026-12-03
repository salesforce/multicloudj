package com.salesforce.multicloudj.dbcredentials.gcp;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.any;
import static com.github.tomakehurst.wiremock.client.WireMock.anyUrl;
import static com.github.tomakehurst.wiremock.client.WireMock.recordSpec;

import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import com.google.api.client.http.HttpTransport;
import com.google.api.client.http.javanet.NetHttpTransport;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.auth.oauth2.UserCredentials;
import com.salesforce.multicloudj.dbcredentials.client.AbstractDbCredentialsIT;
import com.salesforce.multicloudj.dbcredentials.driver.AbstractDbCredentials;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.util.Properties;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;

/** A real OAuth exchange in record mode; credential-free and network-isolated replay by default. */
class GcpDbCredentialsIT extends AbstractDbCredentialsIT {
  private static WireMockServer wiremock;
  private static HttpTransport transport;
  private static final boolean RECORD = System.getProperty("record") != null;

  @BeforeAll
  static void startRecordingOrReplay() throws Exception {
    Files.createDirectories(Path.of("src/test/resources/mappings"));
    wiremock =
        new WireMockServer(
            WireMockConfiguration.options()
                .dynamicPort()
                .dynamicHttpsPort()
                .enableBrowserProxying(true)
                .gzipDisabled(true)
                .withRootDirectory("src/test/resources")
                .extensions(new GcpOAuthRecordingTransformer()));
    wiremock.start();
    transport =
        new NetHttpTransport.Builder()
            .setProxy(
                new Proxy(Proxy.Type.HTTP, new InetSocketAddress("localhost", wiremock.port())))
            .doNotValidateCertificate()
            .build();
    if (RECORD) {
      wiremock.startRecording(
          recordSpec()
              .forTarget("https://oauth2.googleapis.com")
              .extractTextBodiesOver(16384)
              .makeStubsPersistent(true)
              .ignoreRepeatRequests()
              .transformers("jdbc-oauth-redaction"));
    } else {
      // A missing fixture must fail locally rather than forward requests to a live endpoint.
      wiremock.stubFor(
          any(anyUrl())
              .atPriority(1000)
              .willReturn(
                  aResponse().withStatus(599).withBody("{\"error\":\"unrecorded_request\"}")));
    }
  }

  @AfterAll
  static void stopRecordingOrReplay() {
    if (wiremock != null) {
      try {
        if (RECORD) {
          wiremock.stopRecording();
        }
      } finally {
        wiremock.stop();
      }
    }
  }

  @Override
  protected AbstractDbCredentials provider() {
    return new GcpDbCredentials(
        new GcpIamTokenProvider(
            () -> {
              if (RECORD) {
                String configured = System.getenv("GOOGLE_APPLICATION_CREDENTIALS");
                var path =
                    configured == null
                        ? Path.of(
                            System.getProperty("user.home"),
                            ".config",
                            "gcloud",
                            "application_default_credentials.json")
                        : Path.of(configured);
                try (var input = Files.newInputStream(path)) {
                  return GoogleCredentials.fromStream(input, () -> transport);
                }
              }
              return UserCredentials.newBuilder()
                  .setClientId("fixture-client")
                  .setClientSecret("fixture-secret")
                  .setRefreshToken("fixture-refresh")
                  .setHttpTransportFactory(() -> transport)
                  .build();
            },
            Clock.systemUTC()));
  }

  @Override
  protected void configure(Properties options) {}
}
