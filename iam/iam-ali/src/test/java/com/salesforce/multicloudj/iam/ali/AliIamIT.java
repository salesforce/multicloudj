package com.salesforce.multicloudj.iam.ali;

import com.aliyun.ram20150501.Client;
import com.aliyun.teaopenapi.models.Config;
import com.salesforce.multicloudj.common.util.common.TestsUtil;
import com.salesforce.multicloudj.iam.client.AbstractIamIT;
import com.salesforce.multicloudj.iam.driver.AbstractIam;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

public class AliIamIT extends AbstractIamIT {

  @Override
  protected Harness createHarness() {
    return new HarnessImpl();
  }

  public static class HarnessImpl implements Harness {
    private static final String REGION = "cn-shanghai";
    private static final String ENDPOINT = "ram.aliyuncs.com";
    private static final String ACCOUNT_ID = "1099202394511537";
    // Constants because they are part of recorded request bodies. When recording, this role must
    // already exist in ACCOUNT_ID and must carry no Custom policies that the SDK did not create.
    private static final String ROLE_NAME = "multicloudj-it-role";
    private static final String POLICY_NAME = "multicloudj-it-policy";
    private static final String POLICY_ACTION = "storage:GetObject";
    private static final String POLICY_RESOURCE = "storage://multicloudj-it-bucket/*";

    private final int port = ThreadLocalRandom.current().nextInt(2000, 20000);

    @Override
    public AbstractIam createIamDriver() {
      String accessKeyId =
          System.getenv().getOrDefault("ALIBABA_CLOUD_ACCESS_KEY_ID", "FAKE_ACCESS_KEY");
      String accessKeySecret =
          System.getenv().getOrDefault("ALIBABA_CLOUD_ACCESS_KEY_SECRET", "FAKE_SECRET_KEY");
      String securityToken =
          System.getenv().getOrDefault("ALIBABA_CLOUD_SECURITY_TOKEN", "FAKE_SESSION_TOKEN");

      Config config =
          new Config()
              .setAccessKeyId(accessKeyId)
              .setAccessKeySecret(accessKeySecret)
              .setSecurityToken(securityToken)
              .setType("sts")
              .setEndpoint(ENDPOINT)
              .setRegionId(REGION)
              .setProtocol("http")
              .setHttpProxy("http://" + TestsUtil.WIREMOCK_HOST + ":" + (port + 1));
      Client ramClient;
      try {
        ramClient = new Client(config);
      } catch (Exception e) {
        throw new RuntimeException("Failed to create RAM client", e);
      }
      return new AliIam.Builder().withRegion(REGION).withRamClient(ramClient).build();
    }

    @Override
    public String getIdentityName() {
      return ROLE_NAME;
    }

    @Override
    public String getTenantId() {
      return ACCOUNT_ID;
    }

    @Override
    public String getRegion() {
      return REGION;
    }

    @Override
    public String getProviderId() {
      return "ali";
    }

    @Override
    public int getPort() {
      return port;
    }

    @Override
    public List<String> getWiremockExtensions() {
      return List.of();
    }

    @Override
    public String getIamEndpoint() {
      return "http://" + ENDPOINT;
    }

    @Override
    public List<String> getRecordingCaptureHeaders() {
      // The SDK signs with ACS3-HMAC-SHA256, which sends the API name in this header rather than
      // as an Action query parameter; without it, calls with the same parameters are ambiguous.
      return List.of("x-acs-action");
    }

    @Override
    public String getTrustedPrincipal() {
      // RAM stores principal ARNs in lowercase.
      return "acs:ram::" + ACCOUNT_ID + ":root";
    }

    @Override
    public String getTestIdentityName() {
      return "multicloudj-it-identity";
    }

    @Override
    public String getTestPolicyEffect() {
      return "Allow";
    }

    @Override
    public List<String> getTestPolicyActions() {
      return List.of(POLICY_ACTION);
    }

    @Override
    public String getTestAction() {
      return POLICY_ACTION;
    }

    @Override
    public String getTestPolicyName() {
      return POLICY_NAME;
    }

    @Override
    public String getTestRoleName() {
      return ROLE_NAME;
    }

    @Override
    public String getTestPolicyResource() {
      return POLICY_RESOURCE;
    }

    @Override
    public void close() {}
  }
}
