package com.salesforce.multicloudj.blob.gcp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.api.client.json.gson.GsonFactory;
import com.google.api.client.testing.http.MockHttpTransport;
import com.google.api.client.testing.http.MockLowLevelHttpResponse;
import com.google.api.client.util.DateTime;
import com.google.api.services.storage.model.StorageObject;
import com.google.cloud.NoCredentials;
import com.google.cloud.http.HttpTransportOptions;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.CopyWriter;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageException;
import com.google.cloud.storage.StorageOptions;
import java.time.OffsetDateTime;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;

class GcpTagLifecycleTest {
  private static final String BUCKET = "test-bucket";
  private static final String KEY = "test-key";
  private static final String EXPIRATION = "gcp-tag-expiration-days";
  private static final OffsetDateTime CREATED = OffsetDateTime.parse("2026-01-01T00:00:00Z");
  private static final OffsetDateTime DISABLED = OffsetDateTime.parse("2100-01-01T00:00:00Z");
  private Storage storage;
  private GcpBlobStore store;

  @BeforeEach
  void setUp() {
    storage = mock(Storage.class);
    store = new GcpBlobStore.Builder().withStorage(storage).withBucket(BUCKET).build();
  }

  @Test
  void deleteTagsPostponesExpirationAndPreservesMetadata() throws Exception {
    givenBlob(
        Map.of(EXPIRATION, "30", "gcp-tag-team", "sdk", "owner", "alice"), CREATED.plusDays(30));

    store.doDeleteTags(KEY);

    BlobInfo update = updatedBlob();
    assertEquals(DISABLED, update.getCustomTimeOffsetDateTime());
    assertEquals("alice", update.getMetadata().get("owner"));
    assertNull(update.getMetadata().get(EXPIRATION));
    assertNull(update.getMetadata().get("gcp-tag-team"));
    verify(storage, never()).copy(any());
    verify(storage, never()).delete(any(BlobId.class), any(Storage.BlobSourceOption[].class));
  }

  @Test
  void deletingTagsDoesNotShortenAnExpirationBeyond2100() throws Exception {
    OffsetDateTime later = DISABLED.plusYears(1);
    givenBlob(Map.of(EXPIRATION, "30000"), later);

    store.doDeleteTags(KEY);

    assertEquals(later, updatedBlob().getCustomTimeOffsetDateTime());
    verify(storage, never()).copy(any());
    verify(storage, never()).delete(any(BlobId.class), any(Storage.BlobSourceOption[].class));
  }

  @Test
  void replacingTagsWithoutExpirationPostponesIt() throws Exception {
    givenBlob(Map.of(EXPIRATION, "30", "owner", "alice"), CREATED.plusDays(30));

    store.doSetTags(KEY, Map.of("team", "sdk"));

    BlobInfo update = updatedBlob();
    assertEquals(DISABLED, update.getCustomTimeOffsetDateTime());
    assertEquals("sdk", update.getMetadata().get("gcp-tag-team"));
    assertEquals("alice", update.getMetadata().get("owner"));
  }

  @Test
  void neverExpirationPostponesAnExistingDeadline() throws Exception {
    givenBlob(Map.of(EXPIRATION, "30"), CREATED.plusDays(30));

    store.doSetTags(KEY, Map.of("expiration-days", "Never"));

    BlobInfo update = updatedBlob();
    assertEquals(DISABLED, update.getCustomTimeOffsetDateTime());
    assertEquals("Never", update.getMetadata().get(EXPIRATION));
  }

  @Test
  void settingALaterDeadlineUsesMetadataUpdate() throws Exception {
    givenBlob(Map.of(EXPIRATION, "10"), CREATED.plusDays(10));

    store.doSetTags(KEY, Map.of("expiration-days", "30"));

    assertEquals(CREATED.plusDays(30), updatedBlob().getCustomTimeOffsetDateTime());
    verify(storage, never()).copy(any());
    verify(storage, never()).delete(any(BlobId.class), any(Storage.BlobSourceOption[].class));
  }

  @Test
  void settingAnEarlierDeadlineRewritesEvenWhenTheDeadlineIsInTheFuture() throws Exception {
    givenBlob(Map.of(EXPIRATION, "30000", "owner", "alice"), CREATED.plusDays(30000));
    CopyWriter writer = mock(CopyWriter.class);
    when(storage.copy(any())).thenReturn(writer);

    store.doSetTags(KEY, Map.of("expiration-days", "29000"));

    Storage.CopyRequest request = rewrittenBlob();
    assertEquals(CREATED.plusDays(29000), request.getTarget().getCustomTimeOffsetDateTime());
    assertEquals("alice", request.getTarget().getMetadata().get("owner"));
    verify(writer).getResult();
    verify(storage, never()).update(any(), any(Storage.BlobTargetOption[].class));
  }

  @Test
  void expirationCanBeRestoredAfterDeletingTags() throws Exception {
    givenBlob(Map.of("owner", "alice", "gcp-tag-old", "remove"), DISABLED);
    CopyWriter writer = mock(CopyWriter.class);
    when(storage.copy(any())).thenReturn(writer);

    store.doSetTags(KEY, Map.of("expiration-days", "30"));

    Storage.CopyRequest request = rewrittenBlob();
    assertEquals(BlobId.of(BUCKET, KEY, 17L), request.getSource());
    assertEquals(BlobId.of(BUCKET, KEY), request.getTarget().getBlobId());
    assertEquals(CREATED.plusDays(30), request.getTarget().getCustomTimeOffsetDateTime());
    assertEquals(Map.of("owner", "alice", EXPIRATION, "30"), request.getTarget().getMetadata());
    assertEquals("text/plain", request.getTarget().getContentType());
    assertEquals("private, max-age=60", request.getTarget().getCacheControl());
    assertTrue(
        request.getTargetOptions().contains(Storage.BlobTargetOption.kmsKeyName("test-kms-key")));
    assertTrue(
        request.getSourceOptions().contains(Storage.BlobSourceOption.metagenerationMatch(3L)));
    assertTrue(request.getTargetOptions().contains(Storage.BlobTargetOption.generationMatch(17L)));
    assertTrue(
        request.getTargetOptions().contains(Storage.BlobTargetOption.metagenerationMatch(3L)));
    verify(writer).getResult();
  }

  @Test
  void rewriteFailurePropagatesWithoutFallingBackToAnUpdate() throws Exception {
    givenBlob(Map.of(EXPIRATION, "30"), DISABLED);
    StorageException conflict = new StorageException(412, "object changed");
    when(storage.copy(any())).thenThrow(conflict);

    assertSame(
        conflict,
        assertThrows(
            StorageException.class, () -> store.doSetTags(KEY, Map.of("expiration-days", "30"))));

    verify(storage, never()).update(any(), any(Storage.BlobTargetOption[].class));
    verify(storage, never()).delete(any(BlobId.class), any(Storage.BlobSourceOption[].class));
  }

  @Test
  void rewriteCompletionFailurePropagates() throws Exception {
    givenBlob(Map.of(EXPIRATION, "30"), DISABLED);
    CopyWriter writer = mock(CopyWriter.class);
    when(storage.copy(any())).thenReturn(writer);
    StorageException denied = new StorageException(403, "permission denied");
    when(writer.getResult()).thenThrow(denied);

    assertSame(
        denied,
        assertThrows(
            StorageException.class, () -> store.doSetTags(KEY, Map.of("expiration-days", "30"))));
    verify(storage, never()).update(any(), any(Storage.BlobTargetOption[].class));
    verify(storage, never()).delete(any(BlobId.class), any(Storage.BlobSourceOption[].class));
  }

  @Test
  void successfulRewriteDeletesOnlyItsSourceGeneration() throws Exception {
    givenBlob(Map.of(EXPIRATION, "30", "owner", "alice"), DISABLED);
    CopyWriter writer = mock(CopyWriter.class);
    when(storage.copy(any())).thenReturn(writer);

    store.doSetTags(KEY, Map.of("expiration-days", "30"));

    InOrder order = inOrder(storage, writer);
    order.verify(storage).copy(any());
    order.verify(writer).getResult();
    order
        .verify(storage)
        .delete(
            BlobId.of(BUCKET, KEY, 17L),
            Storage.BlobSourceOption.generationMatch(17L),
            Storage.BlobSourceOption.metagenerationMatch(3L));
    verify(storage, never())
        .delete(eq(BlobId.of(BUCKET, KEY)), any(Storage.BlobSourceOption[].class));
  }

  @Test
  void sourceCleanupFailureIsReportedAfterRewriteCompletes() throws Exception {
    givenBlob(Map.of(EXPIRATION, "30"), DISABLED);
    CopyWriter writer = mock(CopyWriter.class);
    when(storage.copy(any())).thenReturn(writer);
    StorageException denied = new StorageException(403, "source cleanup denied");
    when(storage.delete(eq(BlobId.of(BUCKET, KEY, 17L)), any(Storage.BlobSourceOption[].class)))
        .thenThrow(denied);

    assertSame(
        denied,
        assertThrows(
            StorageException.class, () -> store.doSetTags(KEY, Map.of("expiration-days", "30"))));
    verify(writer).getResult();
    verify(storage, never())
        .delete(eq(BlobId.of(BUCKET, KEY)), any(Storage.BlobSourceOption[].class));
  }

  @Test
  void sourceAlreadyGoneIsSuccessful() throws Exception {
    givenBlob(Map.of(EXPIRATION, "30"), DISABLED);
    when(storage.copy(any())).thenReturn(mock(CopyWriter.class));
    when(storage.delete(eq(BlobId.of(BUCKET, KEY, 17L)), any(Storage.BlobSourceOption[].class)))
        .thenReturn(false);

    store.doSetTags(KEY, Map.of("expiration-days", "30"));

    verify(storage)
        .delete(
            BlobId.of(BUCKET, KEY, 17L),
            Storage.BlobSourceOption.generationMatch(17L),
            Storage.BlobSourceOption.metagenerationMatch(3L));
  }

  @Test
  void unrelatedCustomTimeIsPreservedWhenDeletingOrdinaryTags() throws Exception {
    givenBlob(Map.of("gcp-tag-team", "sdk", "owner", "alice"), CREATED);

    store.doDeleteTags(KEY);

    assertEquals(CREATED, updatedBlob().getCustomTimeOffsetDateTime());
  }

  private BlobInfo updatedBlob() {
    ArgumentCaptor<BlobInfo> captor = ArgumentCaptor.forClass(BlobInfo.class);
    verify(storage)
        .update(
            captor.capture(),
            eq(Storage.BlobTargetOption.generationMatch()),
            eq(Storage.BlobTargetOption.metagenerationMatch()));
    return captor.getValue();
  }

  private Storage.CopyRequest rewrittenBlob() {
    ArgumentCaptor<Storage.CopyRequest> captor = ArgumentCaptor.forClass(Storage.CopyRequest.class);
    verify(storage).copy(captor.capture());
    return captor.getValue();
  }

  private void givenBlob(Map<String, String> metadata, OffsetDateTime customTime) throws Exception {
    StorageObject object =
        new StorageObject()
            .setBucket(BUCKET)
            .setName(KEY)
            .setGeneration(17L)
            .setMetageneration(3L)
            .setMetadata(metadata)
            .setTimeCreated(new DateTime(CREATED.toInstant().toEpochMilli(), 0))
            .setCustomTime(new DateTime(customTime.toInstant().toEpochMilli(), 0))
            .setKmsKeyName("test-kms-key")
            .setContentType("text/plain")
            .setCacheControl("private, max-age=60");
    MockLowLevelHttpResponse response =
        new MockLowLevelHttpResponse()
            .setContentType("application/json")
            .setContent(GsonFactory.getDefaultInstance().toString(object));
    MockHttpTransport transport =
        new MockHttpTransport.Builder().setLowLevelHttpResponse(response).build();
    Storage snapshotReader =
        StorageOptions.newBuilder()
            .setCredentials(NoCredentials.getInstance())
            .setTransportOptions(
                HttpTransportOptions.newBuilder().setHttpTransportFactory(() -> transport).build())
            .build()
            .getService();
    Blob blob = snapshotReader.get(BlobId.of(BUCKET, KEY));
    when(storage.get(BlobId.of(BUCKET, KEY))).thenReturn(blob);
  }
}
