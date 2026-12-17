package com.salesforce.multicloudj.iam.ali;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.salesforce.multicloudj.iam.ali.InlinePolicyNaming.PolicyTag;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

class InlinePolicyNamingTest {

  @Test
  void hashIsTheFirstTwelveHexCharactersOfSha256() {
    assertEquals("ba7816bf8f01", InlinePolicyNaming.hash("abc"));
  }

  @Test
  void hashIsDeterministicAndCaseSensitive() {
    assertEquals(InlinePolicyNaming.hash("Role-A"), InlinePolicyNaming.hash("Role-A"));
    assertNotEquals(InlinePolicyNaming.hash("Role-A"), InlinePolicyNaming.hash("role-a"));
  }

  @Test
  void nativeNameUsesPrefixHashAndPolicyName() {
    assertEquals("mcj-ba7816bf8f01-", InlinePolicyNaming.prefix("abc"));
    assertEquals("mcj-ba7816bf8f01-my.policy", InlinePolicyNaming.nativeName("abc", "my.policy"));
  }

  @Test
  void nativeNameOfALongestPolicyNameIsExactlyTheRamLimit() {
    String name = InlinePolicyNaming.nativeName("abc", "p".repeat(111));
    assertEquals(128, name.length());
  }

  @Test
  void tagsAreTheThreeFixedTagsInOrder() {
    assertEquals(
        List.of(
            new PolicyTag("multicloudj-managed", "inline-policy"),
            new PolicyTag("multicloudj-role", "R"),
            new PolicyTag("multicloudj-policy", "P")),
        InlinePolicyNaming.tagsFor("R", "P"));
  }

  @Test
  void tagKeysAreDistinctLowercaseAndNotReserved() {
    List<String> keys =
        InlinePolicyNaming.tagsFor("R", "P").stream().map(PolicyTag::key).toList();
    Set<String> distinct = keys.stream().collect(Collectors.toSet());
    assertEquals(keys.size(), distinct.size());
    for (String key : keys) {
      assertEquals(key.toLowerCase(), key);
      assertTrue(!key.startsWith("acs:") && !key.startsWith("aliyun"), key);
    }
  }

  @Test
  void descriptionNamesTheRoleAndPolicy() {
    assertEquals(
        "multicloudj inline policy; role=R; policy=P", InlinePolicyNaming.description("R", "P"));
  }
}
