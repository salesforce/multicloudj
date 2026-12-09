package com.salesforce.multicloudj.iam.ali;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

import com.aliyun.ram20150501.Client;
import com.salesforce.multicloudj.iam.client.IamClient;
import com.salesforce.multicloudj.iam.driver.AbstractIam;
import java.util.ServiceLoader;
import org.junit.jupiter.api.Test;

class AliIamTest {

  @Test
  void providerIdIsAli() {
    assertEquals("ali", new AliIam().getProviderId());
    assertEquals("ali", new AliIam.Builder().build().getProviderId());
  }

  @Test
  void builderReturnsAliBuilder() {
    assertEquals(AliIam.Builder.class, new AliIam().builder().getClass());
  }

  @Test
  void serviceLoaderDiscoversAliIam() {
    boolean found = false;
    for (AbstractIam provider : ServiceLoader.load(AbstractIam.class)) {
      found |= provider instanceof AliIam;
    }
    assertTrue(found);
    assertDoesNotThrow(() -> IamClient.builder("ali").build().close());
  }

  @Test
  void injectedClientIsRetained() {
    Client client = mock(Client.class);
    AliIam iam = new AliIam.Builder().withRamClient(client).build();
    assertSame(client, iam.getRamClient());
    verifyNoInteractions(client);
  }

  @Test
  void noClientIsRetainedWhenNoneIsInjected() {
    assertNull(new AliIam.Builder().build().getRamClient());
  }

  @Test
  void closeIsIdempotentWithAndWithoutInjectedClient() {
    Client client = mock(Client.class);
    AliIam withClient = new AliIam.Builder().withRamClient(client).build();
    AliIam withoutClient = new AliIam.Builder().build();
    assertDoesNotThrow(
        () -> {
          withClient.close();
          withClient.close();
          withoutClient.close();
          withoutClient.close();
        });
    verifyNoInteractions(client);
  }
}
