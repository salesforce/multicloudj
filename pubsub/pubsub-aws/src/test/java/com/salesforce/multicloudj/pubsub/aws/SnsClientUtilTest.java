package com.salesforce.multicloudj.pubsub.aws;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.same;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.salesforce.multicloudj.common.aws.CredentialsProvider;
import com.salesforce.multicloudj.common.retries.RetryConfig;
import com.salesforce.multicloudj.sts.model.CredentialsOverrider;
import com.salesforce.multicloudj.sts.model.CredentialsType;
import com.salesforce.multicloudj.sts.model.StsCredentials;
import java.net.URI;
import java.time.Duration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.http.SdkHttpClient;
import software.amazon.awssdk.http.apache.ApacheHttpClient;
import software.amazon.awssdk.http.apache.ProxyConfiguration;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sns.SnsClient;
import software.amazon.awssdk.services.sns.SnsClientBuilder;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
public class SnsClientUtilTest {

  private MockedStatic<SnsClient> snsClientStatic;
  private MockedStatic<CredentialsProvider> credentialsProviderStatic;
  private SnsClientBuilder mockBuilder;
  private SnsClient mockSnsClient;
  private AwsCredentialsProvider mockCredentialsProvider;

  @BeforeEach
  void setUp() {
    // Mock SnsClient.builder()
    mockBuilder = mock(SnsClientBuilder.class);
    mockSnsClient = mock(SnsClient.class);
    mockCredentialsProvider = mock(AwsCredentialsProvider.class);

    snsClientStatic = mockStatic(SnsClient.class);
    snsClientStatic.when(SnsClient::builder).thenReturn(mockBuilder);

    // Mock builder chain methods
    when(mockBuilder.region(any(Region.class))).thenReturn(mockBuilder);
    when(mockBuilder.endpointOverride(any(URI.class))).thenReturn(mockBuilder);
    when(mockBuilder.credentialsProvider(any(AwsCredentialsProvider.class)))
        .thenReturn(mockBuilder);
    when(mockBuilder.build()).thenReturn(mockSnsClient);

    // Mock CredentialsProvider.getCredentialsProvider()
    credentialsProviderStatic = mockStatic(CredentialsProvider.class);
  }

  @AfterEach
  void tearDown() {
    if (snsClientStatic != null) {
      snsClientStatic.close();
    }
    if (credentialsProviderStatic != null) {
      credentialsProviderStatic.close();
    }
  }

  @Test
  void testBuildSnsClient_WithRegionOnly() {
    String region = "us-east-1";
    URI endpoint = null;
    CredentialsOverrider credentialsOverrider = null;

    SnsClient result = SnsClientUtil.buildSnsClient(region, endpoint, credentialsOverrider);

    assertNotNull(result);
    assertEquals(mockSnsClient, result);
    verify(mockBuilder).region(Region.of(region));
    verify(mockBuilder, never()).endpointOverride(any(URI.class));
    verify(mockBuilder, never()).credentialsProvider(any(AwsCredentialsProvider.class));
    verify(mockBuilder).build();
  }

  @Test
  void testBuildSnsClient_WithEndpointOnly() {
    String region = null;
    URI endpoint = URI.create("https://sns.us-east-1.amazonaws.com");
    CredentialsOverrider credentialsOverrider = null;

    SnsClient result = SnsClientUtil.buildSnsClient(region, endpoint, credentialsOverrider);

    assertNotNull(result);
    assertEquals(mockSnsClient, result);
    verify(mockBuilder, never()).region(any(Region.class));
    verify(mockBuilder).endpointOverride(endpoint);
    verify(mockBuilder, never()).credentialsProvider(any(AwsCredentialsProvider.class));
    verify(mockBuilder).build();
  }

  @Test
  void testBuildSnsClient_WithCredentialsOnly() {
    String region = null;
    URI endpoint = null;
    StsCredentials stsCredentials = new StsCredentials("key", "secret", "token");
    CredentialsOverrider credentialsOverrider =
        new CredentialsOverrider.Builder(CredentialsType.SESSION)
            .withSessionCredentials(stsCredentials)
            .build();

    credentialsProviderStatic
        .when(
            () ->
                CredentialsProvider.getCredentialsProvider(any(CredentialsOverrider.class), any()))
        .thenReturn(mockCredentialsProvider);

    SnsClient result = SnsClientUtil.buildSnsClient(region, endpoint, credentialsOverrider);

    assertNotNull(result);
    assertEquals(mockSnsClient, result);
    verify(mockBuilder, never()).region(any(Region.class));
    verify(mockBuilder, never()).endpointOverride(any(URI.class));
    credentialsProviderStatic.verify(
        () -> CredentialsProvider.getCredentialsProvider(credentialsOverrider, null));
    verify(mockBuilder).credentialsProvider(mockCredentialsProvider);
    verify(mockBuilder).build();
  }

  @Test
  void testBuildSnsClient_WithAllParameters() {
    String region = "us-west-2";
    URI endpoint = URI.create("https://sns.us-west-2.amazonaws.com");
    StsCredentials stsCredentials = new StsCredentials("key", "secret", "token");
    CredentialsOverrider credentialsOverrider =
        new CredentialsOverrider.Builder(CredentialsType.SESSION)
            .withSessionCredentials(stsCredentials)
            .build();

    credentialsProviderStatic
        .when(
            () ->
                CredentialsProvider.getCredentialsProvider(
                    any(CredentialsOverrider.class), any(Region.class)))
        .thenReturn(mockCredentialsProvider);

    SnsClient result = SnsClientUtil.buildSnsClient(region, endpoint, credentialsOverrider);

    assertNotNull(result);
    assertEquals(mockSnsClient, result);
    verify(mockBuilder).region(Region.of(region));
    verify(mockBuilder).endpointOverride(endpoint);
    credentialsProviderStatic.verify(
        () -> CredentialsProvider.getCredentialsProvider(credentialsOverrider, Region.of(region)));
    verify(mockBuilder).credentialsProvider(mockCredentialsProvider);
    verify(mockBuilder).build();
  }

  @Test
  void testBuildSnsClient_WithNullCredentialsProvider() {
    String region = "us-east-1";
    URI endpoint = null;
    StsCredentials stsCredentials = new StsCredentials("key", "secret", "token");
    CredentialsOverrider credentialsOverrider =
        new CredentialsOverrider.Builder(CredentialsType.SESSION)
            .withSessionCredentials(stsCredentials)
            .build();

    credentialsProviderStatic
        .when(
            () ->
                CredentialsProvider.getCredentialsProvider(
                    any(CredentialsOverrider.class), any(Region.class)))
        .thenReturn(null);

    SnsClient result = SnsClientUtil.buildSnsClient(region, endpoint, credentialsOverrider);

    assertNotNull(result);
    assertEquals(mockSnsClient, result);
    verify(mockBuilder).region(Region.of(region));
    verify(mockBuilder, never()).credentialsProvider(any(AwsCredentialsProvider.class));
    verify(mockBuilder).build();
  }

  @Test
  void testBuildSnsClient_WithAllNullParameters() {
    String region = null;
    URI endpoint = null;
    CredentialsOverrider credentialsOverrider = null;

    SnsClient result = SnsClientUtil.buildSnsClient(region, endpoint, credentialsOverrider);

    assertNotNull(result);
    assertEquals(mockSnsClient, result);
    verify(mockBuilder, never()).region(any(Region.class));
    verify(mockBuilder, never()).endpointOverride(any(URI.class));
    verify(mockBuilder, never()).credentialsProvider(any(AwsCredentialsProvider.class));
    verify(mockBuilder).build();
  }

  @Test
  void testBuildSnsClient_WithAssumeRoleCredentials() {
    String region = "us-east-1";
    URI endpoint = null;
    CredentialsOverrider credentialsOverrider =
        new CredentialsOverrider.Builder(CredentialsType.ASSUME_ROLE).withRole("test-role").build();

    credentialsProviderStatic
        .when(
            () ->
                CredentialsProvider.getCredentialsProvider(
                    any(CredentialsOverrider.class), any(Region.class)))
        .thenReturn(mockCredentialsProvider);

    SnsClient result = SnsClientUtil.buildSnsClient(region, endpoint, credentialsOverrider);

    assertNotNull(result);
    assertEquals(mockSnsClient, result);
    verify(mockBuilder).region(Region.of(region));
    credentialsProviderStatic.verify(
        () -> CredentialsProvider.getCredentialsProvider(credentialsOverrider, Region.of(region)));
    verify(mockBuilder).credentialsProvider(mockCredentialsProvider);
    verify(mockBuilder).build();
  }

  @Test
  void testBuildSnsClient_ThrowsException_WhenBuilderFails() {
    String region = "us-east-1";
    URI endpoint = null;
    CredentialsOverrider credentialsOverrider = null;

    when(mockBuilder.region(any(Region.class))).thenThrow(new RuntimeException("Builder failed"));

    RuntimeException exception =
        assertThrows(
            RuntimeException.class,
            () -> {
              SnsClientUtil.buildSnsClient(region, endpoint, credentialsOverrider);
            });

    assertEquals("Builder failed", exception.getMessage());
  }

  @Test
  void testBuildSnsClient_ThrowsException_WhenCredentialsProviderFails() {
    String region = "us-east-1";
    URI endpoint = null;
    StsCredentials stsCredentials = new StsCredentials("key", "secret", "token");
    CredentialsOverrider credentialsOverrider =
        new CredentialsOverrider.Builder(CredentialsType.SESSION)
            .withSessionCredentials(stsCredentials)
            .build();

    credentialsProviderStatic
        .when(
            () ->
                CredentialsProvider.getCredentialsProvider(
                    any(CredentialsOverrider.class), any(Region.class)))
        .thenThrow(new RuntimeException("Credentials provider failed"));

    RuntimeException exception =
        assertThrows(
            RuntimeException.class,
            () -> {
              SnsClientUtil.buildSnsClient(region, endpoint, credentialsOverrider);
            });

    assertEquals("Credentials provider failed", exception.getMessage());
  }

  @Test
  void testBuildSnsClient_ThrowsException_WhenBuildFails() {
    String region = "us-east-1";
    URI endpoint = null;
    CredentialsOverrider credentialsOverrider = null;

    when(mockBuilder.build()).thenThrow(new RuntimeException("Build failed"));

    RuntimeException exception =
        assertThrows(
            RuntimeException.class,
            () -> {
              SnsClientUtil.buildSnsClient(region, endpoint, credentialsOverrider);
            });

    assertEquals("Build failed", exception.getMessage());
  }

  @Test
  void testBuildSnsClient_WithRetryConfig_AppliesOverrideConfiguration() {
    when(mockBuilder.overrideConfiguration(any(ClientOverrideConfiguration.class)))
        .thenReturn(mockBuilder);
    RetryConfig retryConfig = RetryConfig.builder().maxAttempts(5).totalTimeout(3000L).build();

    SnsClientUtil.buildSnsClient("us-east-1", null, null, retryConfig);

    ArgumentCaptor<ClientOverrideConfiguration> captor =
        ArgumentCaptor.forClass(ClientOverrideConfiguration.class);
    verify(mockBuilder).overrideConfiguration(captor.capture());
    assertEquals(5, captor.getValue().retryStrategy().orElseThrow().maxAttempts());
    assertEquals(Duration.ofMillis(3000L), captor.getValue().apiCallTimeout().orElseThrow());
  }

  @Test
  void testBuildSnsClient_WithoutRetryConfig_KeepsSdkDefaults() {
    SnsClientUtil.buildSnsClient("us-east-1", null, null, null);

    verify(mockBuilder, never()).overrideConfiguration(any(ClientOverrideConfiguration.class));
  }

  @Test
  void testBuildSnsClient_WithProxyEndpoint_SetsSdkManagedProxiedHttpClient() {
    ApacheHttpClient.Builder httpClientBuilder = mock(ApacheHttpClient.Builder.class);
    when(httpClientBuilder.proxyConfiguration(any(ProxyConfiguration.class)))
        .thenReturn(httpClientBuilder);

    try (MockedStatic<ApacheHttpClient> apacheStatic = mockStatic(ApacheHttpClient.class)) {
      apacheStatic.when(ApacheHttpClient::builder).thenReturn(httpClientBuilder);

      SnsClientUtil.buildSnsClient(
          "us-east-1", null, URI.create("http://proxy.example.com:8080"), null, null);

      ArgumentCaptor<ProxyConfiguration> captor = ArgumentCaptor.forClass(ProxyConfiguration.class);
      verify(httpClientBuilder).proxyConfiguration(captor.capture());
      assertEquals("proxy.example.com", captor.getValue().host());
      assertEquals(8080, captor.getValue().port());
      verify(mockBuilder).httpClientBuilder(same(httpClientBuilder));
      verify(httpClientBuilder, never()).build();
    }
  }

  @Test
  void testBuildSnsClient_WithoutProxyEndpoint_KeepsDefaultHttpClient() {
    SnsClientUtil.buildSnsClient("us-east-1", null, null, null, null);

    verify(mockBuilder, never()).httpClientBuilder(any(SdkHttpClient.Builder.class));
    verify(mockBuilder, never()).httpClient(any(SdkHttpClient.class));
  }
}
