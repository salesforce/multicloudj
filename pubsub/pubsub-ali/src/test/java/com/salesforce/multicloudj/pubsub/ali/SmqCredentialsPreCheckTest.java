package com.salesforce.multicloudj.pubsub.ali;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.aliyun.mns.client.CloudQueue;
import com.aliyun.mns.client.CloudTopic;
import com.aliyun.mns.client.MNSClient;
import com.aliyun.mns.model.TopicMessage;
import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.exceptions.SubstrateSdkException;
import com.salesforce.multicloudj.common.exceptions.UnAuthorizedException;
import com.salesforce.multicloudj.common.exceptions.UnknownException;
import com.salesforce.multicloudj.pubsub.client.SubscriptionClient;
import com.salesforce.multicloudj.pubsub.client.TopicClient;
import com.salesforce.multicloudj.pubsub.driver.AckID;
import com.salesforce.multicloudj.pubsub.driver.AckInfo;
import com.salesforce.multicloudj.pubsub.driver.Message;
import com.salesforce.multicloudj.sts.model.CredentialsOverrider;
import com.salesforce.multicloudj.sts.model.CredentialsType;
import com.salesforce.multicloudj.sts.model.StsCredentials;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

public class SmqCredentialsPreCheckTest {

  private static final String NAME = "test-queue";

  private final List<AutoCloseable> closeables = new ArrayList<>();

  @AfterEach
  void tearDown() throws Exception {
    for (AutoCloseable c : closeables) {
      c.close();
    }
    closeables.clear();
  }

  private static StsCredentials expiring(String id, String secret, String token) {
    return new StsCredentials(id, secret, token, Instant.now().plusSeconds(3600));
  }

  private static CredentialsOverrider overrider(Supplier<StsCredentials> supplier) {
    return new CredentialsOverrider.Builder(CredentialsType.SESSION)
        .withSessionCredentialsSupplier(supplier)
        .build();
  }

  private static Supplier<StsCredentials> failing(SubstrateSdkException failure) {
    return () -> {
      throw failure;
    };
  }

  private AliSmqQueue queuePublisher(
      MNSClient client, CloudQueue queue, CredentialsOverrider overrider) {
    when(client.getQueueRef(NAME)).thenReturn(queue);
    AliSmqQueue publisher =
        new AliSmqQueue.Builder()
            .withSmqClient(client)
            .withTopicName(NAME)
            .withCredentialsOverrider(overrider)
            .build();
    closeables.add(publisher);
    return publisher;
  }

  private AliSmqTopic topicPublisher(
      MNSClient client, CloudTopic topic, CredentialsOverrider overrider) {
    when(client.getTopicRef(NAME)).thenReturn(topic);
    AliSmqTopic publisher =
        new AliSmqTopic.Builder()
            .withSmqClient(client)
            .withTopicName(NAME)
            .withCredentialsOverrider(overrider)
            .build();
    closeables.add(publisher);
    return publisher;
  }

  private AliSubscription subscription(
      MNSClient client, CloudQueue queue, CredentialsOverrider overrider) {
    when(client.getQueueRef(NAME)).thenReturn(queue);
    AliSubscription subscription =
        new AliSubscription.Builder()
            .withSmqClient(client)
            .withSubscriptionName(NAME)
            .withCredentialsOverrider(overrider)
            .build();
    closeables.add(subscription);
    return subscription;
  }

  private static List<Message> oneMessage() {
    return List.of(Message.builder().withBody("hello".getBytes()).build());
  }

  private static AliSubscription.AliAckID ack() {
    return new AliSubscription.AliAckID("rh-1");
  }

  @Test
  void queuePublishFailsWithTheSupplierFailureBeforeAnyRequest() {
    CloudQueue queue = mock(CloudQueue.class);
    UnAuthorizedException failure = new UnAuthorizedException("token service unavailable");
    AliSmqQueue publisher =
        queuePublisher(mock(MNSClient.class), queue, overrider(failing(failure)));

    assertSame(
        failure,
        assertThrows(UnAuthorizedException.class, () -> publisher.doSendBatch(oneMessage())));
    verifyNoInteractions(queue);
  }

  @Test
  void topicPublishFailsWithTheSupplierFailureBeforeAnyRequest() {
    CloudTopic topic = mock(CloudTopic.class);
    UnAuthorizedException failure = new UnAuthorizedException("token service unavailable");
    AliSmqTopic publisher =
        topicPublisher(mock(MNSClient.class), topic, overrider(failing(failure)));

    assertSame(
        failure,
        assertThrows(UnAuthorizedException.class, () -> publisher.doSendBatch(oneMessage())));
    verifyNoInteractions(topic);
  }

  @Test
  void receiveFailsWithTheSupplierFailureBeforeAnyRequest() {
    CloudQueue queue = mock(CloudQueue.class);
    UnAuthorizedException failure = new UnAuthorizedException("token service unavailable");
    AliSubscription subscription =
        subscription(mock(MNSClient.class), queue, overrider(failing(failure)));

    assertSame(
        failure,
        assertThrows(UnAuthorizedException.class, () -> subscription.doReceiveBatch(1)));
    verifyNoInteractions(queue);
  }

  @Test
  void ackFailsWithTheSupplierFailureBeforeAnyRequest() {
    CloudQueue queue = mock(CloudQueue.class);
    UnAuthorizedException failure = new UnAuthorizedException("token service unavailable");
    AliSubscription subscription =
        subscription(mock(MNSClient.class), queue, overrider(failing(failure)));

    assertSame(
        failure,
        assertThrows(UnAuthorizedException.class, () -> subscription.doSendAcks(List.of(ack()))));
    verifyNoInteractions(queue);
  }

  @Test
  void nackFailsWithTheSupplierFailureBeforeAnyRequest() {
    CloudQueue queue = mock(CloudQueue.class);
    UnAuthorizedException failure = new UnAuthorizedException("token service unavailable");
    AliSubscription subscription =
        subscription(mock(MNSClient.class), queue, overrider(failing(failure)));

    assertSame(
        failure,
        assertThrows(
            UnAuthorizedException.class,
            () -> subscription.doSendNacks(List.of(new AckInfo(ack(), false)))));
    verifyNoInteractions(queue);
  }

  @Test
  void blankSigningFieldsAreRejectedBeforeAnyRequest() {
    CloudQueue queue = mock(CloudQueue.class);
    CloudTopic topic = mock(CloudTopic.class);

    AliSmqQueue blankId =
        queuePublisher(mock(MNSClient.class), queue, overrider(() -> expiring(" ", "s", "t")));
    AliSmqTopic blankSecret =
        topicPublisher(mock(MNSClient.class), topic, overrider(() -> expiring("k", "", "t")));
    AliSubscription blankToken =
        subscription(mock(MNSClient.class), queue, overrider(() -> expiring("k", "s", " ")));

    assertThrows(UnAuthorizedException.class, () -> blankId.doSendBatch(oneMessage()));
    assertThrows(UnAuthorizedException.class, () -> blankSecret.doSendBatch(oneMessage()));
    assertThrows(UnAuthorizedException.class, () -> blankToken.doReceiveBatch(1));
    assertThrows(UnAuthorizedException.class, () -> blankToken.doSendAcks(List.of(ack())));
    assertThrows(
        UnAuthorizedException.class,
        () -> blankToken.doSendNacks(List.of(new AckInfo(ack(), false))));
    verifyNoInteractions(queue);
    verifyNoInteractions(topic);
  }

  @Test
  void healthySupplierProceedsToEachRequest() throws Exception {
    CredentialsOverrider healthy = overrider(() -> expiring("k", "s", "t"));
    CloudQueue queue = mock(CloudQueue.class);
    CloudTopic topic = mock(CloudTopic.class);

    queuePublisher(mock(MNSClient.class), queue, healthy).doSendBatch(oneMessage());
    topicPublisher(mock(MNSClient.class), topic, healthy).doSendBatch(oneMessage());
    AliSubscription subscription = subscription(mock(MNSClient.class), queue, healthy);
    subscription.doReceiveBatch(1);
    subscription.doSendAcks(List.of(ack()));
    subscription.doSendNacks(List.of(new AckInfo(ack(), false)));

    verify(queue).batchPutMessage(anyList());
    verify(topic).publishMessage(any(TopicMessage.class));
    verify(queue).batchPopMessage(anyInt());
    verify(queue).batchDeleteMessage(anyList());
    verify(queue).changeMessageVisibility(anyString(), anyInt());
  }

  /**
   * An overrider whose supplier serves the first resolution and fails every later one, as a
   * refreshing supplier does once its credentials can no longer be served.
   */
  private static CredentialsOverrider failingFromTheSecondResolution(
      UnAuthorizedException failure) {
    AtomicInteger resolutions = new AtomicInteger();
    Supplier<StsCredentials> supplier =
        () -> {
          if (resolutions.incrementAndGet() > 1) {
            throw failure;
          }
          return expiring("k", "s", "t");
        };
    return new CredentialsOverrider(new CredentialsOverrider.Builder(CredentialsType.SESSION)) {
      @Override
      public Supplier<StsCredentials> getSessionCredentialsSupplier() {
        return supplier;
      }
    };
  }

  @Test
  void aQueueSendChecksTheCredentialsBeforeEverySubBatch() {
    CloudQueue queue = mock(CloudQueue.class);
    UnAuthorizedException failure = new UnAuthorizedException("token service unavailable");
    MNSClient client = mock(MNSClient.class);
    when(client.getQueueRef(NAME)).thenReturn(queue);
    AliSmqQueue publisher =
        new AliSmqQueue.Builder()
            .withSmqClient(client)
            .withBodyEncodingStrategy(AliBaseTopic.Base64EncodingStrategy.ALWAYS)
            .withTopicName(NAME)
            .withCredentialsOverrider(failingFromTheSecondResolution(failure))
            .build();
    closeables.add(publisher);
    // Each body is about 26 KB on the wire, so the 64 KB request limit splits three into two
    // sub-batches.
    List<Message> batch = new ArrayList<>();
    for (int i = 0; i < 3; i++) {
      batch.add(Message.builder().withBody(new byte[20_000]).build());
    }

    assertSame(
        failure, assertThrows(UnAuthorizedException.class, () -> publisher.doSendBatch(batch)));

    verify(queue, times(1)).batchPutMessage(anyList());
  }

  @Test
  void aTopicSendChecksTheCredentialsBeforeEveryPublish() {
    CloudTopic topic = mock(CloudTopic.class);
    UnAuthorizedException failure = new UnAuthorizedException("token service unavailable");
    AliSmqTopic publisher =
        topicPublisher(mock(MNSClient.class), topic, failingFromTheSecondResolution(failure));
    List<Message> batch =
        List.of(
            Message.builder().withBody("one".getBytes()).build(),
            Message.builder().withBody("two".getBytes()).build());

    assertSame(
        failure, assertThrows(UnAuthorizedException.class, () -> publisher.doSendBatch(batch)));

    verify(topic, times(1)).publishMessage(any(TopicMessage.class));
  }

  @Test
  void anAckChecksTheCredentialsBeforeEveryChunk() throws Exception {
    CloudQueue queue = mock(CloudQueue.class);
    UnAuthorizedException failure = new UnAuthorizedException("token service unavailable");
    AliSubscription subscription =
        subscription(mock(MNSClient.class), queue, failingFromTheSecondResolution(failure));
    List<AckID> ackIds = new ArrayList<>();
    for (int i = 0; i < 17; i++) {
      ackIds.add(new AliSubscription.AliAckID("rh-" + i));
    }

    assertSame(
        failure,
        assertThrows(UnAuthorizedException.class, () -> subscription.doSendAcks(ackIds)));

    verify(queue, times(1)).batchDeleteMessage(anyList());
  }

  @Test
  void aNackChecksTheCredentialsBeforeEveryVisibilityChange() throws Exception {
    CloudQueue queue = mock(CloudQueue.class);
    UnAuthorizedException failure = new UnAuthorizedException("token service unavailable");
    AliSubscription subscription =
        subscription(mock(MNSClient.class), queue, failingFromTheSecondResolution(failure));
    List<AckInfo> nacks =
        List.of(
            new AckInfo(new AliSubscription.AliAckID("rh-1"), false),
            new AckInfo(new AliSubscription.AliAckID("rh-2"), false));

    assertSame(
        failure,
        assertThrows(UnAuthorizedException.class, () -> subscription.doSendNacks(nacks)));

    verify(queue, times(1)).changeMessageVisibility(anyString(), anyInt());
  }

  @Test
  void aLocalSizeErrorSurfacesBeforeASupplierFailureAndTheSupplierIsNotCalled() {
    CloudTopic topic = mock(CloudTopic.class);
    AtomicInteger resolutions = new AtomicInteger();
    CredentialsOverrider failing =
        overrider(
            () -> {
              resolutions.incrementAndGet();
              throw new UnAuthorizedException("token service unavailable");
            });
    AliSmqTopic publisher = topicPublisher(mock(MNSClient.class), topic, failing);
    List<Message> batch = List.of(Message.builder().withBody(new byte[70_000]).build());

    assertThrows(InvalidArgumentException.class, () -> publisher.doSendBatch(batch));

    assertEquals(0, resolutions.get());
    verifyNoInteractions(topic);
  }

  @Test
  void receiveResolvesTheSupplierOnce() throws Exception {
    AtomicInteger calls = new AtomicInteger();
    CloudQueue queue = mock(CloudQueue.class);
    AliSubscription subscription =
        subscription(
            mock(MNSClient.class),
            queue,
            overrider(
                () -> {
                  calls.incrementAndGet();
                  return expiring("k", "s", "t");
                }));
    when(queue.batchPopMessage(anyInt())).thenReturn(new ArrayList<>());

    subscription.doReceiveBatch(1);

    assertEquals(1, calls.get());
  }

  @Test
  void withoutASupplierNothingIsResolvedAndTheRequestProceeds() throws Exception {
    CloudQueue queue = mock(CloudQueue.class);
    CredentialsOverrider fixed =
        new CredentialsOverrider.Builder(CredentialsType.SESSION)
            .withSessionCredentials(new StsCredentials(" ", " ", " "))
            .build();

    queuePublisher(mock(MNSClient.class), queue, fixed).doSendBatch(oneMessage());
    queuePublisher(mock(MNSClient.class), queue, null).doSendBatch(oneMessage());

    verify(queue, times(2)).batchPutMessage(anyList());
  }

  @Test
  void publicClientSurfacesTheSupplierFailureUnchanged() {
    CloudQueue queue = mock(CloudQueue.class);
    UnAuthorizedException failure = new UnAuthorizedException("token service unavailable");
    AliSmqQueue publisher =
        queuePublisher(mock(MNSClient.class), queue, overrider(failing(failure)));
    TopicClient client = new TopicClient(publisher) {};

    SubstrateSdkException thrown =
        assertThrows(
            SubstrateSdkException.class,
            () -> client.send(Message.builder().withBody("hello".getBytes()).build()));

    assertSame(failure, thrown);
    verifyNoInteractions(queue);
  }

  @Test
  void publicClientMapsAPlainSupplierFailureToARetryableUnknownException() {
    CloudQueue queue = mock(CloudQueue.class);
    AliSmqQueue publisher =
        queuePublisher(
            mock(MNSClient.class),
            queue,
            overrider(
                () -> {
                  throw new IllegalStateException("issuer unavailable");
                }));
    TopicClient client = new TopicClient(publisher) {};

    SubstrateSdkException thrown =
        assertThrows(
            SubstrateSdkException.class,
            () -> client.send(Message.builder().withBody("hello".getBytes()).build()));

    assertEquals(UnknownException.class, thrown.getClass());
    assertTrue(thrown.isRetryable());
    assertEquals(IllegalStateException.class, thrown.getCause().getClass());
    verifyNoInteractions(queue);
  }

  @Test
  void publicClientReceiveCarriesTheSupplierFailureAsTheCause() {
    CloudQueue queue = mock(CloudQueue.class);
    UnAuthorizedException failure = new UnAuthorizedException("token service unavailable");
    AliSubscription subscription =
        subscription(mock(MNSClient.class), queue, overrider(failing(failure)));
    SubscriptionClient client = new SubscriptionClient(subscription) {};

    SubstrateSdkException thrown =
        assertTimeoutPreemptively(
            Duration.ofSeconds(10),
            () -> assertThrows(SubstrateSdkException.class, client::receive));

    assertTrue(causeChain(thrown).contains(failure), "supplier failure missing from " + thrown);
    verifyNoInteractions(queue);
  }

  private static List<Throwable> causeChain(Throwable t) {
    List<Throwable> chain = new ArrayList<>();
    for (Throwable c = t; c != null && !chain.contains(c); c = c.getCause()) {
      chain.add(c);
    }
    return chain;
  }
}
