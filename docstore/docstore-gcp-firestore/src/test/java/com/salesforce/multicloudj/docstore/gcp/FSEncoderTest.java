package com.salesforce.multicloudj.docstore.gcp;

import com.google.firestore.v1.Value;
import com.google.protobuf.Timestamp;
import com.salesforce.multicloudj.docstore.driver.codec.Codec;
import java.time.Instant;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class FSEncoderTest {
  @Test
  public void testInstantBounds() {
    for (Instant instant :
        List.of(
            Instant.parse("0001-01-01T00:00:00Z").minusNanos(1),
            Instant.parse("9999-12-31T23:59:59.999999999Z").plusNanos(1),
            Instant.MIN,
            Instant.MAX)) {
      Assertions.assertThrows(IllegalArgumentException.class, () -> FSCodec.encodeValue(instant));
    }
  }

  @Test
  public void testEncode() {
    class TestCase {
      final Object in;
      final Value want;

      TestCase(Object in, Value want) {
        this.in = in;
        this.want = want;
      }
    }

    Timestamp ts = Timestamp.newBuilder().setNanos(1000).build();

    List<TestCase> testCases =
        Arrays.asList(
            new TestCase(5, Value.newBuilder().setIntegerValue(5).build()),
            new TestCase(5L, Value.newBuilder().setIntegerValue(5).build()),
            new TestCase("input", Value.newBuilder().setStringValue("input").build()),
            new TestCase(3.14, Value.newBuilder().setDoubleValue(3.14).build()),
            new TestCase(true, Value.newBuilder().setBooleanValue(true).build()),
            new TestCase(ts, Value.newBuilder().setBytesValue(ts.toByteString()).build()));

    for (TestCase test : testCases) {
      FSEncoder encoder = new FSEncoder();
      Codec.encode(test.in, encoder);
      Value got = encoder.getValue();
      Assertions.assertEquals(test.want, got);
    }
  }

  @Test
  public void testEncodeList() {
    FSEncoder encoder = new FSEncoder();
    List<Integer> list = Arrays.asList(1, 2, 3);
    Codec.encode(list, encoder);

    Value got = encoder.getValue();
    Assertions.assertTrue(got.hasArrayValue());
    Assertions.assertEquals(3, got.getArrayValue().getValuesCount());
    Assertions.assertEquals(1, got.getArrayValue().getValues(0).getIntegerValue());
    Assertions.assertEquals(2, got.getArrayValue().getValues(1).getIntegerValue());
    Assertions.assertEquals(3, got.getArrayValue().getValues(2).getIntegerValue());
  }

  @Test
  public void testEncodeMap() {
    FSEncoder encoder = new FSEncoder();
    Map<String, String> map = new HashMap<>();
    map.put("a", "b");
    map.put("c", "d");
    Codec.encode(map, encoder);

    Value got = encoder.getValue();
    Assertions.assertTrue(got.hasMapValue());
    Assertions.assertEquals(2, got.getMapValue().getFieldsCount());
    Assertions.assertEquals("b", got.getMapValue().getFieldsMap().get("a").getStringValue());
    Assertions.assertEquals("d", got.getMapValue().getFieldsMap().get("c").getStringValue());
  }

  @Test
  public void testEncodeNull() {
    FSEncoder encoder = new FSEncoder();
    Codec.encode(null, encoder);

    Value got = encoder.getValue();
    Assertions.assertTrue(got.hasNullValue());
    Assertions.assertEquals(com.google.protobuf.NullValue.NULL_VALUE, got.getNullValue());
  }

  @Test
  public void testSiblingMapsDoNotMerge() {
    Map<String, Object> doc = new LinkedHashMap<>();
    doc.put("a", new LinkedHashMap<>(Map.of("x", 1)));
    doc.put("b", new LinkedHashMap<>(Map.of("y", 2)));

    FSEncoder encoder = new FSEncoder();
    Codec.encode(doc, encoder);
    Value result = encoder.getValue();

    Assertions.assertTrue(result.hasMapValue());
    Map<String, Value> fields = result.getMapValue().getFieldsMap();
    Assertions.assertEquals(2, fields.size());

    Value a = fields.get("a");
    Assertions.assertTrue(a.hasMapValue());
    Assertions.assertEquals(1, a.getMapValue().getFieldsCount());
    Assertions.assertEquals(1, a.getMapValue().getFieldsMap().get("x").getIntegerValue());

    Value b = fields.get("b");
    Assertions.assertTrue(b.hasMapValue());
    Assertions.assertEquals(1, b.getMapValue().getFieldsCount());
    Assertions.assertEquals(2, b.getMapValue().getFieldsMap().get("y").getIntegerValue());
  }

  @Test
  public void testMixedMapAndListSiblings() {
    Map<String, Object> doc = new LinkedHashMap<>();
    doc.put("id", "test123");
    doc.put("features", new LinkedHashMap<>(Map.of("color", "red")));
    doc.put("ratings", Arrays.asList(1, 2, 3));

    FSEncoder encoder = new FSEncoder();
    Codec.encode(doc, encoder);
    Value result = encoder.getValue();

    Assertions.assertTrue(result.hasMapValue());
    Map<String, Value> fields = result.getMapValue().getFieldsMap();
    Assertions.assertEquals(3, fields.size());
    Assertions.assertEquals("test123", fields.get("id").getStringValue());

    Value features = fields.get("features");
    Assertions.assertTrue(features.hasMapValue());
    Assertions.assertEquals(1, features.getMapValue().getFieldsCount());
    Assertions.assertEquals(
        "red", features.getMapValue().getFieldsMap().get("color").getStringValue());

    Value ratings = fields.get("ratings");
    Assertions.assertTrue(ratings.hasArrayValue());
    Assertions.assertEquals(3, ratings.getArrayValue().getValuesCount());
    Assertions.assertEquals(1, ratings.getArrayValue().getValues(0).getIntegerValue());
    Assertions.assertEquals(2, ratings.getArrayValue().getValues(1).getIntegerValue());
    Assertions.assertEquals(3, ratings.getArrayValue().getValues(2).getIntegerValue());
  }
}
