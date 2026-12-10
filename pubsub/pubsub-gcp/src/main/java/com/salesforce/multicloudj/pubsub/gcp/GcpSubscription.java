package com.salesforce.multicloudj.pubsub.gcp;

import com.google.api.client.http.HttpTransport;
import com.google.api.client.http.javanet.NetHttpTransport;
import com.google.api.gax.core.FixedCredentialsProvider;
import com.google.api.gax.httpjson.InstantiatingHttpJsonChannelProvider;
import com.google.api.gax.rpc.ApiException;
import com.google.api.gax.rpc.StatusCode;
import com.google.api.gax.rpc.TransportChannelProvider;
import com.google.api.gax.rpc.UnaryCallSettings;
import com.google.auth.Credentials;
import com.google.auto.service.AutoService;
import com.google.cloud.pubsub.v1.SubscriptionAdminClient;
import com.google.cloud.pubsub.v1.SubscriptionAdminSettings;
import com.google.pubsub.v1.AcknowledgeRequest;
import com.google.pubsub.v1.ModifyAckDeadlineRequest;
import com.google.pubsub.v1.PubsubMessage;
import com.google.pubsub.v1.PullRequest;
import com.google.pubsub.v1.PullResponse;
import com.google.pubsub.v1.ReceivedMessage;
import com.google.pubsub.v1.Subscription;
import com.salesforce.multicloudj.common.exceptions.ExceptionHandler;
import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.exceptions.SubstrateSdkException;
import com.salesforce.multicloudj.common.exceptions.UnknownException;
import com.salesforce.multicloudj.common.gcp.CommonErrorCodeMapping;
import com.salesforce.multicloudj.common.gcp.GcpConstants;
import com.salesforce.multicloudj.common.gcp.GcpCredentialsProvider;
import com.salesforce.multicloudj.common.gcp.GcpGrpcTransport;
import com.salesforce.multicloudj.common.gcp.GcpRetryClassifier;
import com.salesforce.multicloudj.common.gcp.GcpRetrySettings;
import com.salesforce.multicloudj.common.retries.RetryConfig;
import com.salesforce.multicloudj.pubsub.batcher.Batcher;
import com.salesforce.multicloudj.pubsub.client.GetAttributeResult;
import com.salesforce.multicloudj.pubsub.driver.AbstractSubscription;
import com.salesforce.multicloudj.pubsub.driver.AckID;
import com.salesforce.multicloudj.pubsub.driver.AckInfo;
import com.salesforce.multicloudj.pubsub.driver.Message;
import com.salesforce.multicloudj.pubsub.driver.Message.SystemMetadataKeys;
import com.salesforce.multicloudj.sts.model.CredentialsOverrider;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;

@SuppressWarnings("rawtypes")
@AutoService(AbstractSubscription.class)
public class GcpSubscription extends AbstractSubscription<GcpSubscription> {

  // Pub/Sub caps ModifyAckDeadline at 600s.
  // https://cloud.google.com/pubsub/docs/reference/rest/v1/projects.subscriptions/modifyAckDeadline
  private static final int PUBSUB_MAX_ACK_DEADLINE_SECONDS = 600;

  private final BlockingQueue<Message> messageQueue = new LinkedBlockingQueue<>();
  private Batcher.Options receiveBatcherOptions;
  private volatile SubscriptionAdminClient subscriptionAdminClient;
  private final boolean nackLazy;

  public GcpSubscription() {
    this(new Builder());
  }

  public GcpSubscription(Builder builder) {
    super(builder);
    this.nackLazy = builder.nackLazy;
  }

  public GcpSubscription(Builder builder, SubscriptionAdminClient subscriptionAdminClient) {
    super(builder);
    this.nackLazy = builder.nackLazy;
    this.subscriptionAdminClient = subscriptionAdminClient;
  }

  /**
   * Gets or creates the SubscriptionAdminClient lazily.
   *
   * @return the SubscriptionAdminClient instance
   * @throws SubstrateSdkException if client creation fails
   */
  private SubscriptionAdminClient getOrCreateSubscriptionAdminClient() {
    if (subscriptionAdminClient == null) {
      synchronized (this) {
        if (subscriptionAdminClient == null) {
          try {
            boolean useGrpc = Boolean.TRUE.equals(grpcEnabled);
            SubscriptionAdminSettings.Builder settingsBuilder =
                useGrpc
                    ? SubscriptionAdminSettings.newBuilder()
                    : SubscriptionAdminSettings.newHttpJsonBuilder();

            // Configure credentials if available
            if (credentialsOverrider != null) {
              Credentials credentials = GcpCredentialsProvider.getCredentials(credentialsOverrider);
              if (credentials != null) {
                settingsBuilder.setCredentialsProvider(
                    FixedCredentialsProvider.create(credentials));
              }
            }

            // Configure endpoint if specified
            if (this.endpoint != null) {
              settingsBuilder.setEndpoint(
                  useGrpc ? GcpGrpcTransport.endpoint(this.endpoint) : this.endpoint.toString());
            }

            // Configure proxy if specified
            if (useGrpc) {
              if (this.proxyEndpoint != null) {
                settingsBuilder.setTransportChannelProvider(
                    GcpGrpcTransport.withProxy(
                        settingsBuilder.getTransportChannelProvider(), this.proxyEndpoint));
              }
            } else {
              InstantiatingHttpJsonChannelProvider.Builder httpJson =
                  InstantiatingHttpJsonChannelProvider.newBuilder();
              if (this.proxyEndpoint != null) {
                HttpTransport httpTransport =
                    new NetHttpTransport.Builder()
                        .setProxy(
                            new Proxy(
                                Proxy.Type.HTTP,
                                new InetSocketAddress(
                                    this.proxyEndpoint.getHost(), this.proxyEndpoint.getPort())))
                        .build();
                httpJson.setHttpTransport(httpTransport);
              }
              TransportChannelProvider channelProvider = httpJson.build();
              settingsBuilder.setTransportChannelProvider(channelProvider);
            }

            applyRetryConfig(settingsBuilder);

            subscriptionAdminClient = SubscriptionAdminClient.create(settingsBuilder.build());
          } catch (IOException e) {
            throw new SubstrateSdkException("Failed to create subscription admin client", e);
          }
        }
      }
    }
    return subscriptionAdminClient;
  }

  private void applyRetryConfig(SubscriptionAdminSettings.Builder settingsBuilder) {
    if (retryConfig == null) {
      return;
    }
    for (UnaryCallSettings.Builder<?, ?> callSettings :
        List.of(
            settingsBuilder.pullSettings(),
            settingsBuilder.acknowledgeSettings(),
            settingsBuilder.modifyAckDeadlineSettings(),
            settingsBuilder.getSubscriptionSettings())) {
      callSettings.setRetrySettings(
          GcpRetrySettings.apply(callSettings.getRetrySettings(), retryConfig));
    }
  }

  @Override
  protected void doSendAcks(List<AckID> ackIDs) {
    List<String> ackIds = new ArrayList<>();
    for (AckID ackID : ackIDs) {
      ackIds.add(ackID.toString());
    }

    AcknowledgeRequest request =
        AcknowledgeRequest.newBuilder()
            .setSubscription(subscriptionName)
            .addAllAckIds(ackIds)
            .build();

    getOrCreateSubscriptionAdminClient().acknowledgeCallable().call(request);
  }

  @Override
  protected void doSendNacks(List<AckInfo> nacks) {
    // Lazy mode waits for the existing deadline to expire instead of calling ModifyAckDeadline.
    if (nackLazy) {
      return;
    }
    if (nacks.isEmpty()) {
      return;
    }

    // Two layers of nack visibility timeout:
    //   1) subscription-level default (set on the SubscriptionClient builder)
    //   2) per-message override (passed via nack(ackId, duration))
    // Resolve per-message > subscription default for each AckInfo, then bucket ack ids by the
    // resolved deadline because ModifyAckDeadline only accepts one deadline per request.
    Duration subscriptionDefault = getNackVisibilityTimeout();
    Map<Integer, List<String>> ackIdsByDeadline = new LinkedHashMap<>();
    for (AckInfo nack : nacks) {
      // Per-message override wins; otherwise fall back to the subscription default.
      Duration timeoutToApply =
          nack.getVisibilityTimeout() != null ? nack.getVisibilityTimeout() : subscriptionDefault;
      // Pub/Sub only accepts 0 (immediate redelivery) ... 600s (10 minutes).
      int ackDeadlineSeconds =
          (int) Math.min(timeoutToApply.getSeconds(), PUBSUB_MAX_ACK_DEADLINE_SECONDS);
      ackIdsByDeadline
          .computeIfAbsent(ackDeadlineSeconds, k -> new ArrayList<>())
          .add(nack.getAckID().toString());
    }

    SubscriptionAdminClient client = getOrCreateSubscriptionAdminClient();
    for (Map.Entry<Integer, List<String>> deadlineGroup : ackIdsByDeadline.entrySet()) {
      int deadlineSeconds = deadlineGroup.getKey();
      List<String> ackIdsForThisDeadline = deadlineGroup.getValue();
      ModifyAckDeadlineRequest request =
          ModifyAckDeadlineRequest.newBuilder()
              .setSubscription(subscriptionName)
              .addAllAckIds(ackIdsForThisDeadline)
              .setAckDeadlineSeconds(deadlineSeconds)
              .build();
      client.modifyAckDeadlineCallable().call(request);
    }
  }

  @Override
  public boolean canNack() {
    return true;
  }

  @Override
  public boolean isRetryable(Throwable error) {
    // The default pull retry codes (UNKNOWN, ABORTED, UNAVAILABLE, INTERNAL) exclude
    // DEADLINE_EXCEEDED and RESOURCE_EXHAUSTED, so gax reports them as non-retryable even though
    // both are transient and the caller can retry on the same subscription.
    ApiException apiException = findApiException(error);
    if (apiException != null) {
      StatusCode.Code code = apiException.getStatusCode().getCode();
      if (code == StatusCode.Code.DEADLINE_EXCEEDED
          || code == StatusCode.Code.RESOURCE_EXHAUSTED) {
        return true;
      }
    }
    // Errors that gax marks retryable (for example UNAVAILABLE on pull) are still transient after
    // the call's own retries run out, so the caller can retry on the same subscription.
    return Boolean.TRUE.equals(GcpRetryClassifier.classify(error));
  }

  // The client layer hands callers the mapped exception with the gax exception as its cause.
  private static ApiException findApiException(Throwable error) {
    Throwable current = error;
    for (int depth = 0; current != null && depth < 5; depth++) {
      if (current instanceof ApiException) {
        return (ApiException) current;
      }
      current = current.getCause();
    }
    return null;
  }

  @Override
  public GetAttributeResult getAttributes() {
    try {
      Subscription sub = getOrCreateSubscriptionAdminClient().getSubscription(subscriptionName);

      return new GetAttributeResult.Builder().name(sub.getName()).topic(sub.getTopic()).build();
    } catch (ApiException e) {
      throw new SubstrateSdkException("Failed to retrieve subscription attributes", e);
    }
  }

  @Override
  public SubstrateSdkException mapException(Throwable t) {
    Class<? extends SubstrateSdkException> exceptionClass = UnknownException.class;
    if (t instanceof ApiException) {
      exceptionClass = CommonErrorCodeMapping.getException((ApiException) t);
    }
    // Keeps the mapped exception's isRetryable() in line with this subscription's isRetryable(),
    // which also treats DEADLINE_EXCEEDED and RESOURCE_EXHAUSTED on pull as transient.
    Boolean retryable = isRetryable(t) ? Boolean.TRUE : GcpRetryClassifier.classify(t);
    return ExceptionHandler.build(exceptionClass, t, retryable);
  }

  @Override
  protected Batcher.Options createReceiveBatcherOptions() {
    if (receiveBatcherOptions == null) {
      this.receiveBatcherOptions =
          new Batcher.Options()
              .setMaxHandlers(10)
              .setMinBatchSize(1)
              .setMaxBatchSize(1000) // GCP Pub/Sub returns at most 1000 messages per RPC
              .setMaxBatchByteSize(0); // No limit
    }
    return receiveBatcherOptions;
  }

  @Override
  protected Batcher.Options createAckBatcherOptions() {
    return new Batcher.Options()
        .setMaxHandlers(2)
        .setMinBatchSize(1)
        .setMaxBatchSize(1000)
        .setMaxBatchByteSize(0);
  }

  @Override
  protected List<Message> doReceiveBatch(int batchSize) {
    PullRequest req =
        PullRequest.newBuilder()
            .setSubscription(subscriptionName)
            .setMaxMessages(Math.max(1, batchSize))
            .setReturnImmediately(true)
            .build();

    PullResponse resp = getOrCreateSubscriptionAdminClient().pullCallable().call(req);

    List<Message> receivedMessages = new ArrayList<>();
    for (ReceivedMessage rm : resp.getReceivedMessagesList()) {
      Message m = convertToMessage(rm);
      receivedMessages.add(m);
    }
    return receivedMessages;
  }

  /** Closes the GCP subscription and releases all resources. */
  @Override
  public void close() throws Exception {
    try {
      super.close();
    } finally {
      if (subscriptionAdminClient != null) {
        subscriptionAdminClient.close();
        subscriptionAdminClient = null;
      }
    }
  }

  /**
   * Validates that the subscription name is in the correct GCP Pub/Sub format. Expected format:
   * "projects/{project-id}/subscriptions/{subscription-id}"
   *
   * @param subscriptionName the subscription name to validate
   * @throws InvalidArgumentException if the subscription name is invalid
   */
  static void validateSubscriptionName(String subscriptionName) {
    if (subscriptionName == null || subscriptionName.trim().isEmpty()) {
      throw new InvalidArgumentException("Subscription name cannot be null or empty");
    }
    if (!subscriptionName.matches("projects/[^/]+/subscriptions/[^/]+")) {
      throw new InvalidArgumentException(
          "Subscription name must be in format:"
              + " projects/{projectId}/subscriptions/{subscriptionId}, got: "
              + subscriptionName);
    }
  }

  Message convertToMessage(ReceivedMessage receivedMessage) {
    PubsubMessage pubsubMessage = receivedMessage.getMessage();
    String ackId = receivedMessage.getAckId();

    AckID ackID = new GcpAckID(ackId);

    Message.Builder builder =
        Message.builder()
            .withBody(pubsubMessage.getData().toByteArray())
            .withMetadata(pubsubMessage.getAttributesMap())
            .withAckID(ackID)
            .withLoggableID(pubsubMessage.getMessageId());

    // Pub/Sub reports a delivery attempt of 0 when the subscription has no dead-letter policy,
    // meaning attempts are not tracked, so the delivery counter is omitted in that case.
    int deliveryAttempt = receivedMessage.getDeliveryAttempt();
    if (deliveryAttempt > 0) {
      builder.withSystemMetadata(
          Map.of(SystemMetadataKeys.DELIVERY_COUNTER, Integer.toString(deliveryAttempt)));
    }
    return builder.build();
  }

  /** GCP-specific implementation of AckID that wraps the acknowledgment ID string. */
  public static class GcpAckID implements AckID {
    private final String ackId;

    public GcpAckID(String ackId) {
      if (ackId == null || ackId.trim().isEmpty()) {
        throw new IllegalArgumentException("AckID string cannot be null or empty");
      }
      this.ackId = ackId;
    }

    @Override
    public String toString() {
      return ackId;
    }
  }

  @Override
  public Builder builder() {
    return new Builder();
  }

  public static class Builder extends AbstractSubscription.Builder<GcpSubscription> {
    private boolean nackLazy = false;

    public Builder() {
      this.providerId = GcpConstants.PROVIDER_ID;
    }

    @Override
    public GcpSubscription.Builder withSubscriptionName(String subscriptionName) {
      super.withSubscriptionName(subscriptionName);
      return this;
    }

    @Override
    public GcpSubscription.Builder withRegion(String region) {
      super.withRegion(region);
      return this;
    }

    @Override
    public GcpSubscription.Builder withEndpoint(URI endpoint) {
      super.withEndpoint(endpoint);
      return this;
    }

    @Override
    public GcpSubscription.Builder withProxyEndpoint(URI proxyEndpoint) {
      super.withProxyEndpoint(proxyEndpoint);
      return this;
    }

    @Override
    public GcpSubscription.Builder withCredentialsOverrider(
        CredentialsOverrider credentialsOverrider) {
      super.withCredentialsOverrider(credentialsOverrider);
      return this;
    }

    @Override
    public GcpSubscription.Builder withNackVisibilityTimeout(Duration nackVisibilityTimeout) {
      super.withNackVisibilityTimeout(nackVisibilityTimeout);
      return this;
    }

    /**
     * Sets the nackLazy mode for negative acknowledgments.
     *
     * <p>By default (false), Nack uses ModifyAckDeadline to set the ack deadline for the nacked
     * message to 0, so that it will be redelivered immediately.
     *
     * <p>Set to true to bypass this behavior; Nack will do nothing, and the message will be
     * redelivered after the existing ack deadline expires.
     *
     * <p>This is useful when you don't want immediate retry but prefer to wait for the natural
     * timeout before reprocessing the message.
     *
     * @param nackLazy true to enable lazy NACK mode, false for immediate redelivery
     * @return this builder for method chaining
     */
    public GcpSubscription.Builder withNackLazy(boolean nackLazy) {
      this.nackLazy = nackLazy;
      return this;
    }

    @Override
    public GcpSubscription.Builder withRetryConfig(RetryConfig retryConfig) {
      super.withRetryConfig(retryConfig);
      return this;
    }

    @Override
    public GcpSubscription build() {
      validateSubscriptionName(this.subscriptionName);
      return new GcpSubscription(this);
    }
  }
}
