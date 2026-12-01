/*
 * Licensed to the Apache Software Foundation (ASF) under one or more contributor license
 * agreements. See the NOTICE file distributed with this work for additional information regarding
 * copyright ownership. The ASF licenses this file to You under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance with the License. You may obtain a
 * copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under the License
 * is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
 * or implied. See the License for the specific language governing permissions and limitations under
 * the License.
 */

package org.apache.geode.cache.query.internal.index;

import static org.apache.geode.distributed.ConfigurationProperties.LOCATORS;
import static org.apache.geode.distributed.ConfigurationProperties.MCAST_PORT;
import static org.apache.geode.test.awaitility.GeodeAwaitility.await;
import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import junitparams.Parameters;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import org.apache.geode.cache.CacheFactory;
import org.apache.geode.cache.Region;
import org.apache.geode.cache.RegionShortcut;
import org.apache.geode.cache.query.Index;
import org.apache.geode.cache.query.QueryService;
import org.apache.geode.cache.query.SelectResults;
import org.apache.geode.cache.query.internal.DefaultQuery;
import org.apache.geode.cache.query.internal.QueryObserver;
import org.apache.geode.cache.query.internal.QueryObserverAdapter;
import org.apache.geode.cache.query.internal.QueryObserverHolder;
import org.apache.geode.internal.cache.InternalCache;
import org.apache.geode.pdx.PdxInstance;
import org.apache.geode.test.junit.categories.OQLIndexTest;
import org.apache.geode.test.junit.runners.GeodeParamsRunner;

@Category(OQLIndexTest.class)
@RunWith(GeodeParamsRunner.class)
public class PdxSchemaEvolutionIndexIntegrationTest {
  private static final String RECORD = "EvolvingRecord";
  private InternalCache cache;
  private QueryService queries;
  private Region<Integer, PdxInstance> data;
  private Region<Integer, PdxInstance> scan;

  @Before
  public void createCache() {
    cache = (InternalCache) new CacheFactory().set(MCAST_PORT, "0").set(LOCATORS, "")
        .setPdxReadSerialized(true).create();
    queries = cache.getQueryService();
  }

  @After
  public void closeCache() {
    IndexManager.TEST_RANGEINDEX_ONLY = false;
    cache.close();
  }

  @Test
  @Parameters({"LOCAL, false, false", "REPLICATE, true, true", "PARTITION, false, true",
      "PARTITION, true, true"})
  public void indexMatchesScanAfterEvolution(RegionShortcut shortcut, boolean rangeIndex,
      boolean crossRegion) throws Exception {
    IndexManager.TEST_RANGEINDEX_ONLY = rangeIndex;
    createRegions(shortcut, true);
    putBoth(1, oldValue(RECORD, 1));
    putBoth(2, oldValue(RECORD, 2));

    Index score = queries.createIndex("scoreIndex", "p.score", "/data p");
    assertIndexImplementation(score, shortcut,
        rangeIndex ? RangeIndex.class : CompactRangeIndex.class);
    Index label = queries.createIndex("labelIndex", "p.label", "/data p");
    Index enabled = queries.createIndex("enabledIndex", "p.enabled", "/data p");

    PdxInstance evolved = newValue(RECORD, 3);
    if (crossRegion) {
      cache.<Integer, PdxInstance>createRegionFactory(RegionShortcut.LOCAL)
          .create("typeSource").put(3, evolved);
    } else {
      putBoth(3, evolved);
    }
    // This thread populated all three indexes before the new type was registered.
    putBoth(4, oldValue(RECORD, 4));

    if (shortcut != RegionShortcut.PARTITION) {
      assertThat(score.getStatistics().getNumberOfValues(0)).isEqualTo(1);
    }

    long updatesBeforeRefresh = score.getStatistics().getNumUpdates();
    for (String predicate : List.of("p.score = 0", "p.score != 0",
        "p.score >= 0 AND p.score < 1", "p.score IN SET(0, 7)",
        "IS_UNDEFINED(p.score)", "IS_DEFINED(p.score)")) {
      assertMatchesScan("SELECT p.id FROM %s p WHERE " + predicate, score, false);
    }
    assertMatchesScan("SELECT p.id FROM %s p WHERE p.label = null", label, false);
    assertMatchesScan("SELECT p.id FROM %s p WHERE p.label LIKE 'n%%'", label, false);
    assertMatchesScan("<HINT 'scoreIndex'> SELECT p.id FROM %s p WHERE p.score = 0", score, false);
    assertMatchesScan("SELECT p.id FROM %s p WHERE p.enabled = false", enabled, false);
    assertMatchesScan("SELECT COUNT(*) FROM %s p WHERE p.score = 0", score, false);
    assertMatchesScan(
        "SELECT DISTINCT p.id, p.score FROM %s p WHERE p.score >= 0 ORDER BY p.score, p.id LIMIT 2",
        score, true);
    assertThat(results("SELECT p.id FROM /data p WHERE p.score = 0"))
        .containsExactlyInAnyOrder(1, 2, 4);
    assertThat(score.getStatistics().getNumberOfValues()).isEqualTo(data.size());
    // In the partitioned case, key 4 populated a new bucket after registration.
    int entriesRebuilt = shortcut == RegionShortcut.PARTITION ? 2 : data.size();
    assertThat(score.getStatistics().getNumUpdates())
        .isEqualTo(updatesBeforeRefresh + entriesRebuilt);
    assertThat(score.getStatistics().getNumberOfKeys())
        .isEqualTo(shortcut == RegionShortcut.PARTITION ? 3 : crossRegion ? 1 : 2);
  }

  @Test
  @Parameters({"LOCAL", "PARTITION"})
  @SuppressWarnings("deprecation")
  public void hashIndexRebuildsUndefinedMappings(RegionShortcut shortcut) throws Exception {
    createRegions(shortcut, true);
    putBoth(1, oldValue(RECORD, 1));
    Index index = queries.createHashIndex("scoreIndex", "p.score", "/data p");
    assertIndexImplementation(index, shortcut, HashIndex.class);
    putBoth(2, newValue(RECORD, 2));
    putBoth(3, oldValue(RECORD, 3));

    long updatesBeforeRefresh = index.getStatistics().getNumUpdates();
    assertMatchesScan("SELECT p.id FROM %s p WHERE p.score = 0", index, false);
    assertMatchesScan("SELECT p.id FROM %s p WHERE p.score != 0", index, false);
    assertThat(index.getStatistics().getNumberOfValues()).isEqualTo(3);
    assertThat(index.getStatistics().getNumberOfKeys()).isZero();
    int entriesRebuilt = shortcut == RegionShortcut.PARTITION ? 1 : 3;
    assertThat(index.getStatistics().getNumUpdates())
        .isEqualTo(updatesBeforeRefresh + entriesRebuilt);
  }

  @Test
  @Parameters({"LOCAL, false", "LOCAL, true", "PARTITION, false"})
  public void mapIndexRebuildsOmittedMappings(RegionShortcut shortcut, boolean rangeIndex)
      throws Exception {
    IndexManager.TEST_RANGEINDEX_ONLY = rangeIndex;
    createRegions(shortcut, true);
    putBoth(1, oldValue(RECORD, 1));
    Index index =
        queries.createIndex("attributesIndex", "p.attributes['rating','other']", "/data p");
    assertIndexImplementation(index, shortcut,
        rangeIndex ? MapRangeIndex.class : CompactMapRangeIndex.class);
    assertThat(index.getStatistics().getNumberOfValues()).isZero();
    putBoth(2, newValue(RECORD, 2));

    assertThat(assertMatchesScan("SELECT p.id FROM %s p WHERE p.attributes['rating'] = 7",
        index, false)).containsExactly(2);
    // Two explicit map keys per row, including the old row whose map now defaults to null.
    assertThat(index.getStatistics().getNumberOfValues()).isEqualTo(4);
    assertThat(index.getStatistics().getNumberOfMapIndexKeys()).isEqualTo(2);
    assertThat(index.getStatistics().getNumberOfKeys()).isEqualTo(1);
  }

  @Test
  public void nestedFieldIntroductionRefreshesIndexWithoutOuterTypeEvolution() throws Exception {
    createRegions(RegionShortcut.LOCAL, true);
    PdxInstance nestedV1 = oldValue("NestedRecord", 1);
    putBoth(1, outerValue(1, nestedV1));
    AbstractIndex index =
        (AbstractIndex) queries.createIndex("nestedScoreIndex", "p.nested.score", "/data p");
    assertThat(index.hasMissingPdxField()).isTrue();

    PdxInstance nestedV2 = newValue("NestedRecord", 2);
    putBoth(2, outerValue(2, nestedV2));

    assertThat(cache.getPdxRegistry().getPdxTypesForClassName("OuterRecord")).hasSize(1);
    assertThat(cache.getPdxRegistry().getFieldEpoch("NestedRecord", "score")).isPositive();
    assertThat(assertMatchesScan("SELECT p.id FROM %s p WHERE p.nested.score = 0", index, false))
        .containsExactly(1);
    assertThat(assertMatchesScan("SELECT p.id FROM %s p WHERE p.nested.score = 7", index, false))
        .containsExactly(2);
  }

  @Test
  public void indexCreatedOnEmptyRegionTracksMissingFieldsDuringMaintenance() throws Exception {
    createRegions(RegionShortcut.LOCAL, true);
    AbstractIndex index =
        (AbstractIndex) queries.createIndex("scoreIndex", "p.score", "/data p");
    assertThat(index.hasMissingPdxField()).isFalse();

    putBoth(1, oldValue(RECORD, 1));
    assertThat(index.hasMissingPdxField()).isTrue();
    assertThat(index.hasUndefinedMapping()).isTrue();
    newValue(RECORD, 2);

    assertThat(assertMatchesScan("SELECT p.id FROM %s p WHERE p.score = 0", index, false))
        .containsExactly(1);
    assertThat(index.hasUndefinedMapping()).isFalse();
    assertThat(index.pdxSchemaEpoch).isEqualTo(cache.getPdxRegistry().getSchemaEpoch());
  }

  @Test
  public void successiveTypeVersionsRefreshOnlyTheAffectedIndex() throws Exception {
    createRegions(RegionShortcut.LOCAL, true);
    putBoth(1, oldValue(RECORD, 1));
    AbstractIndex score =
        (AbstractIndex) queries.createIndex("scoreIndex", "p.score", "/data p");
    AbstractIndex tier =
        (AbstractIndex) queries.createIndex("tierIndex", "p.tier", "/data p");

    putBoth(2, cache.createPdxInstanceFactory(RECORD, false).writeInt("id", 2)
        .writeInt("score", 7).create());
    long tierUpdates = tier.getStatistics().getNumUpdates();
    long scoreUpdates = score.getStatistics().getNumUpdates();
    assertThat(assertMatchesScan("SELECT p.id FROM %s p WHERE p.score = 0", score, false))
        .containsExactly(1);
    assertThat(score.getStatistics().getNumUpdates()).isEqualTo(scoreUpdates + 2);
    assertThat(assertMatchesScan("SELECT p.id FROM %s p WHERE IS_UNDEFINED(p.tier)", tier, false))
        .containsExactlyInAnyOrder(1, 2);
    assertThat(tier.getStatistics().getNumUpdates()).isEqualTo(tierUpdates);
    long secondVersionEpoch = score.pdxSchemaEpoch;
    scoreUpdates = score.getStatistics().getNumUpdates();

    cache.createPdxInstanceFactory(RECORD, false).writeInt("id", 3)
        .writeInt("score", 7).writeInt("tier", 9).create();

    assertThat(assertMatchesScan("SELECT p.id FROM %s p WHERE p.tier = 0", tier, false))
        .containsExactlyInAnyOrder(1, 2);
    assertThat(tier.getStatistics().getNumUpdates()).isEqualTo(tierUpdates + 2);
    assertThat(assertMatchesScan("SELECT p.id FROM %s p WHERE p.score = 0", score, false))
        .containsExactly(1);
    assertThat(score.getStatistics().getNumUpdates()).isEqualTo(scoreUpdates);
    assertThat(score.pdxSchemaEpoch).isGreaterThan(secondVersionEpoch)
        .isEqualTo(cache.getPdxRegistry().getSchemaEpoch());
    assertThat(tier.pdxSchemaEpoch).isEqualTo(score.pdxSchemaEpoch);
  }

  @Test
  public void removingLastUndefinedMappingAllowsEpochAdvanceWithoutRebuild() throws Exception {
    createRegions(RegionShortcut.LOCAL, true);
    putBoth(1, oldValue(RECORD, 1));
    putBoth(2, newValue("DefinedRecord", 2));
    AbstractIndex index =
        (AbstractIndex) queries.createIndex("scoreIndex", "p.score", "/data p");
    assertThat(index.hasMissingPdxField()).isTrue();
    assertThat(index.hasUndefinedMapping()).isTrue();

    data.destroy(1);
    scan.destroy(1);
    assertThat(index.hasUndefinedMapping()).isFalse();
    long updates = index.getStatistics().getNumUpdates();
    long previousEpoch = index.pdxSchemaEpoch;
    newValue(RECORD, 3);

    assertThat(assertMatchesScan("SELECT p.id FROM %s p WHERE p.score = 7", index, false))
        .containsExactly(2);
    assertThat(index.pdxSchemaEpoch).isGreaterThan(previousEpoch)
        .isEqualTo(cache.getPdxRegistry().getSchemaEpoch());
    assertThat(index.getStatistics().getNumUpdates()).isEqualTo(updates);
  }

  @Test
  public void unrelatedFieldAndDefinedValuesAdvanceEpochWithoutRebuild() throws Exception {
    createRegions(RegionShortcut.LOCAL, true);
    putBoth(1, oldValue(RECORD, 1));
    AbstractIndex missing =
        (AbstractIndex) queries.createIndex("scoreIndex", "p.score", "/data p");
    AbstractIndex defined = (AbstractIndex) queries.createIndex("idIndex", "p.id", "/data p");
    long missingUpdates = missing.getStatistics().getNumUpdates();
    long definedUpdates = defined.getStatistics().getNumUpdates();
    long initialEpoch = missing.pdxSchemaEpoch;

    cache.createPdxInstanceFactory("OtherRecord", false).writeInt("base", 1).create();
    cache.createPdxInstanceFactory("OtherRecord", false).writeInt("unrelated", 1).create();
    assertMatchesScan("SELECT p.id FROM %s p WHERE IS_UNDEFINED(p.score)", missing, false);
    assertThat(missing.pdxSchemaEpoch).isGreaterThan(initialEpoch);
    assertThat(missing.getStatistics().getNumUpdates()).isEqualTo(missingUpdates);

    cache.createPdxInstanceFactory("OtherRecord", false).writeInt("score", 1).create();
    assertMatchesScan("SELECT p.id FROM %s p WHERE IS_UNDEFINED(p.score)", missing, false);
    assertThat(missing.getStatistics().getNumUpdates()).isEqualTo(missingUpdates);

    cache.createPdxInstanceFactory("OtherRecord", false).writeInt("id", 1).create();
    assertMatchesScan("SELECT p.id FROM %s p WHERE p.id = 1", defined, false);
    assertThat(defined.pdxSchemaEpoch).isEqualTo(cache.getPdxRegistry().getSchemaEpoch());
    assertThat(defined.getStatistics().getNumUpdates()).isEqualTo(definedUpdates);
  }

  @Test
  public void equijoinRefreshesBothIndexes() throws Exception {
    createRegions(RegionShortcut.REPLICATE, true);
    Region<Integer, PdxInstance> right = cache.<Integer, PdxInstance>createRegionFactory(
        RegionShortcut.REPLICATE).create("rightData");
    Region<Integer, PdxInstance> rightScan = cache.<Integer, PdxInstance>createRegionFactory(
        RegionShortcut.REPLICATE).create("rightScan");

    putBoth(1, oldValue(RECORD, 1));
    PdxInstance rightValue = oldValue(RECORD, 2);
    right.put(2, rightValue);
    rightScan.put(2, rightValue);
    Index leftIndex = queries.createIndex("leftScore", "p.score", "/data p");
    Index rightIndex = queries.createIndex("rightScore", "p.score", "/rightData p");
    newValue(RECORD, 3);

    List<Object> indexed =
        results("SELECT a.id, b.id FROM /data a, /rightData b WHERE a.score = b.score");
    assertThat(indexed).containsExactlyElementsOf(
        results("SELECT a.id, b.id FROM /scan a, /rightScan b WHERE a.score = b.score"));
    assertThat(indexed).hasSize(1);
    assertThat(leftIndex.getStatistics().getTotalUses()).isPositive();
    assertThat(rightIndex.getStatistics().getTotalUses()).isPositive();
    assertThat(leftIndex.getStatistics().getReadLockCountLong()).isZero();
    assertThat(rightIndex.getStatistics().getReadLockCountLong()).isZero();
  }

  @Test
  public void registrationDuringRefreshRequiresAnotherRefresh() throws Exception {
    createRegions(RegionShortcut.LOCAL, true);
    putBoth(1, oldValue(RECORD, 1));
    putBoth(2, oldValue("SecondRecord", 2));
    AbstractIndex index =
        (AbstractIndex) queries.createIndex("scoreIndex", "p.score", "/data p");
    newValue(RECORD, 3);
    long firstEpoch = cache.getPdxRegistry().getSchemaEpoch();
    AtomicBoolean registered = new AtomicBoolean();
    DefaultQuery.TestHook previousHook = DefaultQuery.testHook;
    try {
      DefaultQuery.testHook = (spot, query, context) -> {
        if (spot == DefaultQuery.TestHook.SPOTS.BEFORE_ADD_OR_UPDATE_MAPPING_OR_DESERIALIZING_NTH_STREAMINGOPERATION
            && registered.compareAndSet(false, true)) {
          newValue("SecondRecord", 4);
        }
      };
      assertThat(results("SELECT p.id FROM /data p WHERE p.score = 0"))
          .containsExactlyInAnyOrder(1, 2);
    } finally {
      DefaultQuery.testHook = previousHook;
    }
    assertThat(registered).isTrue();
    assertThat(index.pdxSchemaEpoch).isEqualTo(firstEpoch);
    assertThat(index.pdxSchemaEpoch).isLessThan(cache.getPdxRegistry().getSchemaEpoch());

    assertMatchesScan("SELECT p.id FROM %s p WHERE p.score = 0", index, false);
    assertThat(index.pdxSchemaEpoch).isEqualTo(cache.getPdxRegistry().getSchemaEpoch());
  }

  @Test
  @Parameters({"true", "false"})
  public void concurrentQueriesAndWritesCompleteAcrossSchemaEvolution(boolean synchronous)
      throws Exception {
    createRegions(RegionShortcut.REPLICATE, synchronous);
    putBoth(1, oldValue(RECORD, 1));
    Index index = queries.createIndex("scoreIndex", "p.score", "/data p");
    CountDownLatch ready = new CountDownLatch(2);
    CountDownLatch start = new CountDownLatch(1);
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      Future<?> writer = executor.submit(() -> {
        ready.countDown();
        start.await();
        putBoth(2, newValue(RECORD, 2));
        for (int id = 3; id <= 100; id++) {
          putBoth(id, oldValue(RECORD, id));
        }
        return null;
      });
      Future<?> reader = executor.submit(() -> {
        ready.countDown();
        start.await();
        for (int iteration = 0; iteration < 100; iteration++) {
          results("SELECT p.id FROM /data p WHERE p.score = 0");
        }
        return null;
      });
      assertThat(ready.await(30, TimeUnit.SECONDS)).isTrue();
      start.countDown();
      writer.get(30, TimeUnit.SECONDS);
      reader.get(30, TimeUnit.SECONDS);
      await().untilAsserted(
          () -> assertMatchesScan("SELECT p.id FROM %s p WHERE p.score = 0", index, false));
      assertThat(index.getStatistics().getNumberOfValues()).isEqualTo(100);
      assertThat(index.getStatistics().getReadLockCountLong()).isZero();
    } finally {
      executor.shutdownNow();
      assertThat(executor.awaitTermination(30, TimeUnit.SECONDS)).isTrue();
    }
  }

  private void assertIndexImplementation(Index index, RegionShortcut shortcut,
      Class<? extends AbstractIndex> implementation) {
    if (shortcut == RegionShortcut.PARTITION) {
      assertThat(index).isInstanceOf(PartitionedIndex.class);
      assertThat(((PartitionedIndex) index).getBucketIndex()).isInstanceOf(implementation);
    } else {
      assertThat(index).isInstanceOf(implementation);
    }
  }

  private PdxInstance outerValue(int id, PdxInstance nested) {
    return cache.createPdxInstanceFactory("OuterRecord", false).writeInt("id", id)
        .writeObject("nested", nested).create();
  }

  private void createRegions(RegionShortcut shortcut, boolean synchronous) {
    data = cache.<Integer, PdxInstance>createRegionFactory(shortcut)
        .setIndexMaintenanceSynchronous(synchronous).create("data");
    scan = cache.<Integer, PdxInstance>createRegionFactory(shortcut).create("scan");
  }

  private void putBoth(int id, PdxInstance value) {
    data.put(id, value);
    scan.put(id, value);
  }

  private PdxInstance oldValue(String name, int id) {
    return cache.createPdxInstanceFactory(name, false).writeInt("id", id).create();
  }

  private PdxInstance newValue(String name, int id) {
    return cache.createPdxInstanceFactory(name, false).writeInt("id", id)
        .writeInt("score", 7).writeString("label", "new").writeBoolean("enabled", true)
        .writeObject("attributes", Map.of("rating", 7)).create();
  }

  private List<Object> results(String query) throws Exception {
    return new ArrayList<>(((SelectResults<?>) queries.newQuery(query).execute()).asList());
  }

  private List<Object> assertMatchesScan(String template, Index expected, boolean ordered)
      throws Exception {
    List<String> used = new ArrayList<>();
    QueryObserver previous = QueryObserverHolder.setInstance(new QueryObserverAdapter() {
      @Override
      public void beforeIndexLookup(Index index, int operator, Object key) {
        used.add(index.getName());
      }

      @Override
      public void beforeIndexLookup(Index index, int lowerBoundOperator, Object lowerBoundKey,
          int upperBoundOperator, Object upperBoundKey, Set keysToRemove) {
        used.add(index.getName());
      }
    });
    List<Object> indexed;
    try {
      indexed = results(String.format(template, "/data"));
    } finally {
      QueryObserverHolder.setInstance(previous);
    }
    assertThat(used).as(template, "/data").contains(expected.getName());
    List<?> unindexed = results(String.format(template, "/scan"));
    if (ordered) {
      assertThat(indexed).as(template, "/data").isEqualTo(unindexed);
    } else {
      assertThat(indexed).as(template, "/data").containsExactlyInAnyOrderElementsOf(unindexed);
    }
    assertThat(expected.getStatistics().getReadLockCountLong()).isZero();
    return indexed;
  }
}
