/*
 * Copyright 2026 LinkedIn Corp. All rights reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 */
package com.github.ambry.account;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.ambry.quota.QuotaResourceType;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import static org.junit.Assert.*;


@RunWith(Parameterized.class)
public class AccountInfoMapTest {
  private final Map<String, MigrationConfig> migrationConfigs;

  public AccountInfoMapTest(Map<String, MigrationConfig> migrationConfigs) {
    this.migrationConfigs = migrationConfigs;
  }

  @Parameterized.Parameters
  public static List<Object[]> data() {
    return Arrays.asList(new Object[][]{{null}, {Collections.emptyMap()},
        {Collections.singletonMap("DC-1", new MigrationConfig())}});
  }

  @Test
  public void testRepeatedContainerReplayPreservesSerializableMetadata() throws IOException {
    ObjectMapper mapper = new ObjectMapper();
    Account original = new AccountBuilder((short) 1, "account", Account.AccountStatus.ACTIVE)
        .snapshotVersion(7)
        .lastModifiedTime(1234)
        .aclInheritedByContainer(true)
        .quotaResourceType(QuotaResourceType.CONTAINER)
        .rampControl(new RampControl(true))
        .migrationConfig(new MigrationConfig())
        .migrationConfigs(migrationConfigs)
        .build();
    Container container =
        new ContainerBuilder((short) 1, "container", Container.ContainerStatus.ACTIVE, "description", original.getId())
            .build();
    Account expected = new AccountBuilder(original).addOrUpdateContainer(container).build();
    AccountInfoMap infoMap = new AccountInfoMap(Collections.singletonList(original));
    infoMap.addOrUpdateContainers(Collections.nCopies(100_000, container));
    Account replayed = infoMap.getAccountById(original.getId());
    assertSame("Both indexes should reference the rebuilt account", replayed,
        infoMap.getAccountByName(original.getName()));
    assertEquals("Replayed container should match", container, replayed.getContainerById(container.getId()));
    assertEquals("Migration configs should match", migrationConfigs, replayed.getMigrationConfigs());

    Collection<Account> expectedAccounts = Collections.singletonList(expected);
    byte[] response = AccountCollectionSerde.serializeAccountsInJson(infoMap.getAccounts(), false);
    assertEquals(mapper.readTree(AccountCollectionSerde.serializeAccountsInJson(expectedAccounts, false)),
        mapper.readTree(response));
    assertEquals(expectedAccounts,
        AccountCollectionSerde.accountsFromInputStreamInJson(new ByteArrayInputStream(response)));
    assertEquals(mapper.readTree(AccountCollectionSerde.serializeAccountsInJsonNoContainers(expected)),
        mapper.readTree(AccountCollectionSerde.serializeAccountsInJsonNoContainers(replayed)));
    assertEquals(expectedAccounts,
        BackupFileManager.deserializeAccounts(BackupFileManager.serializeAccounts(infoMap.getAccounts()).array()));
  }

  /**
   * A full sync loads every container at once. Each account must be rebuilt once per batch, not once per container,
   * otherwise loading a large account is quadratic and takes minutes.
   */
  @Test(timeout = 20_000)
  public void testAddOrUpdateContainersLargeAccount() {
    Account original =
        new AccountBuilder((short) 1, "account", Account.AccountStatus.ACTIVE).migrationConfigs(migrationConfigs)
            .build();
    AccountInfoMap infoMap = new AccountInfoMap(Collections.singletonList(original));
    int numContainers = 30_000;
    List<Container> containers = new ArrayList<>(numContainers);
    for (short id = 1; id <= numContainers; id++) {
      containers.add(new ContainerBuilder(id, "container-" + id, Container.ContainerStatus.ACTIVE, "description",
          original.getId()).build());
    }
    infoMap.addOrUpdateContainers(containers);
    Account updated = infoMap.getAccountById(original.getId());
    assertEquals("All containers should be added", numContainers, updated.getAllContainers().size());
    assertEquals("Migration configs should be preserved", migrationConfigs, updated.getMigrationConfigs());
    assertSame("Both indexes should reference the rebuilt account", updated,
        infoMap.getAccountByName(original.getName()));
  }

  /**
   * Containers for several accounts in one batch are applied to the right accounts, and a later update of the same
   * container in the batch wins.
   */
  @Test
  public void testAddOrUpdateContainersMultipleAccounts() {
    Container existing =
        new ContainerBuilder((short) 1, "existing", Container.ContainerStatus.ACTIVE, "old", (short) 1).build();
    Account account1 =
        new AccountBuilder((short) 1, "account1", Account.AccountStatus.ACTIVE).addOrUpdateContainer(existing).build();
    Account account2 = new AccountBuilder((short) 2, "account2", Account.AccountStatus.ACTIVE).build();
    AccountInfoMap infoMap = new AccountInfoMap(Arrays.asList(account1, account2));

    Container firstUpdate =
        new ContainerBuilder((short) 1, "existing", Container.ContainerStatus.ACTIVE, "first", (short) 1).build();
    Container added1 =
        new ContainerBuilder((short) 2, "added1", Container.ContainerStatus.ACTIVE, "description", (short) 1).build();
    Container added2 =
        new ContainerBuilder((short) 1, "added2", Container.ContainerStatus.ACTIVE, "description", (short) 2).build();
    Container lastUpdate =
        new ContainerBuilder((short) 1, "existing", Container.ContainerStatus.INACTIVE, "last", (short) 1).build();
    infoMap.addOrUpdateContainers(Arrays.asList(firstUpdate, added1, added2, lastUpdate));

    Account updated1 = infoMap.getAccountById((short) 1);
    assertEquals(2, updated1.getAllContainers().size());
    assertEquals("Last update of a container should win", lastUpdate, updated1.getContainerById((short) 1));
    assertEquals(added1, updated1.getContainerById((short) 2));
    assertSame(updated1, infoMap.getAccountByName("account1"));
    Account updated2 = infoMap.getAccountById((short) 2);
    assertEquals(Collections.singletonList(added2), new ArrayList<>(updated2.getAllContainers()));
    assertSame(updated2, infoMap.getAccountByName("account2"));
  }

  /**
   * If any container's parent account is unknown, the whole batch is rejected and no account is changed.
   */
  @Test
  public void testAddOrUpdateContainersUnknownAccount() {
    Account original = new AccountBuilder((short) 1, "account", Account.AccountStatus.ACTIVE).build();
    AccountInfoMap infoMap = new AccountInfoMap(Collections.singletonList(original));
    Container valid =
        new ContainerBuilder((short) 1, "valid", Container.ContainerStatus.ACTIVE, "description", (short) 1).build();
    Container orphan =
        new ContainerBuilder((short) 1, "orphan", Container.ContainerStatus.ACTIVE, "description", (short) 2).build();
    try {
      infoMap.addOrUpdateContainers(Arrays.asList(valid, orphan));
      fail("Should fail for a container whose parent account doesn't exist");
    } catch (IllegalArgumentException e) {
      // expected
    }
    assertSame("Account should be unchanged", original, infoMap.getAccountById((short) 1));
    assertSame(original, infoMap.getAccountByName("account"));
  }
}
