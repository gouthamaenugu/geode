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

package org.apache.geode.cache.query.dunit;

import static org.apache.geode.test.awaitility.GeodeAwaitility.await;
import static org.apache.geode.test.dunit.NetworkUtils.getServerHostName;
import static org.apache.geode.test.dunit.VM.getVM;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;

import junitparams.Parameters;
import org.junit.Rule;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import org.apache.geode.cache.Region;
import org.apache.geode.cache.RegionShortcut;
import org.apache.geode.cache.client.ClientCacheFactory;
import org.apache.geode.cache.client.ClientRegionShortcut;
import org.apache.geode.cache.client.internal.InternalClientCache;
import org.apache.geode.cache.query.Index;
import org.apache.geode.cache.query.QueryService;
import org.apache.geode.cache.query.SelectResults;
import org.apache.geode.cache.server.CacheServer;
import org.apache.geode.internal.cache.InternalCache;
import org.apache.geode.pdx.PdxInstance;
import org.apache.geode.pdx.internal.TypeRegistry;
import org.apache.geode.test.dunit.VM;
import org.apache.geode.test.dunit.rules.CacheRule;
import org.apache.geode.test.dunit.rules.ClientCacheRule;
import org.apache.geode.test.dunit.rules.DistributedRule;
import org.apache.geode.test.junit.categories.OQLIndexTest;
import org.apache.geode.test.junit.runners.GeodeParamsRunner;

@Category(OQLIndexTest.class)
@RunWith(GeodeParamsRunner.class)
@SuppressWarnings("serial")
public class PdxSchemaEvolutionIndexDUnitTest implements Serializable {
  private static final String RECORD = "DistributedEvolvingRecord";

  @Rule
  public DistributedRule distributedRule = new DistributedRule(2);

  @Rule
  public CacheRule cacheRule = new CacheRule();

  @Rule
  public ClientCacheRule clientCacheRule = ClientCacheRule.builder().build();

  @Test
  @Parameters({"REPLICATE, false", "REPLICATE, true", "PARTITION, false", "PARTITION, true"})
  public void remoteTypeRegistrationRefreshesUntouchedEntries(RegionShortcut shortcut,
      boolean crossRegion) {
    VM indexMember = getVM(0);
    VM typeMember = getVM(1);
    indexMember.invoke(() -> createRegions(shortcut));
    typeMember.invoke(() -> createRegions(shortcut));
    indexMember.invoke(() -> {
      InternalCache cache = cacheRule.getCache();
      Region<Integer, PdxInstance> data = cache.getRegion("data");
      data.put(1, cache.createPdxInstanceFactory(RECORD, false).writeInt("id", 1).create());
      data.put(2, cache.createPdxInstanceFactory(RECORD, false).writeInt("id", 2).create());
      cache.getQueryService().createIndex("scoreIndex", "p.score", "/data p");
    });

    typeMember.invoke(() -> {
      InternalCache cache = cacheRule.getCache();
      Region<Integer, PdxInstance> target = cache.getRegion(crossRegion ? "typeSource" : "data");
      target.put(3, cache.createPdxInstanceFactory(RECORD, false).writeInt("id", 3)
          .writeInt("score", 7).create());
    });

    indexMember.invoke(() -> {
      InternalCache cache = cacheRule.getCache();
      await().untilAsserted(
          () -> assertThat(cache.getPdxRegistry().getFieldEpoch(RECORD, "score")).isPositive());
      QueryService queries = cache.getQueryService();
      Index index = queries.getIndex(cache.getRegion("data"), "scoreIndex");
      long priorUses = index.getStatistics().getTotalUses();
      assertThat(results(queries, "SELECT p.id FROM /data p WHERE p.score = 0"))
          .containsExactlyInAnyOrder(1, 2);
      assertThat(index.getStatistics().getTotalUses()).isGreaterThan(priorUses);
      assertThat(results(queries, "SELECT p.id FROM /data p WHERE p.score = 7"))
          .containsExactlyElementsOf(crossRegion ? List.of() : List.of(3));
      assertThat(index.getStatistics().getReadLockCountLong()).isZero();
    });
  }

  @Test
  public void initialImageSuppliesPriorPdxVersionToLateJoiningPeer() {
    VM indexMember = getVM(0);
    VM typeMember = getVM(1);
    typeMember.invoke(() -> {
      createRegions(RegionShortcut.REPLICATE);
      InternalCache cache = cacheRule.getCache();
      cache.getRegion("data").put(1,
          cache.createPdxInstanceFactory(RECORD, false).writeInt("id", 1).create());
    });
    indexMember.invoke(() -> {
      createRegions(RegionShortcut.REPLICATE);
      InternalCache cache = cacheRule.getCache();
      cache.getQueryService().createIndex("scoreIndex", "p.score", "/data p");
    });
    typeMember.invoke(() -> {
      InternalCache cache = cacheRule.getCache();
      cache.getRegion("typeSource").put(2,
          cache.createPdxInstanceFactory(RECORD, false).writeInt("id", 2)
              .writeInt("score", 7).create());
    });
    indexMember.invoke(() -> {
      InternalCache cache = cacheRule.getCache();
      await().untilAsserted(
          () -> assertThat(cache.getPdxRegistry().getFieldEpoch(RECORD, "score")).isPositive());
      QueryService queries = cache.getQueryService();
      Index index = queries.getIndex(cache.getRegion("data"), "scoreIndex");
      assertThat(results(queries, "SELECT p.id FROM /data p WHERE p.score = 0"))
          .containsExactly(1);
      assertThat(index.getStatistics().getTotalUses()).isPositive();
      assertThat(index.getStatistics().getReadLockCountLong()).isZero();
    });
  }

  @Test
  public void clientQueryUsesRefreshedServerIndex() {
    VM server = getVM(0);
    VM client = getVM(1);
    int port = server.invoke(() -> {
      int serverPort = startServer();
      InternalCache cache = cacheRule.getCache();
      cache.getRegion("data").put(1,
          cache.createPdxInstanceFactory(RECORD, false).writeInt("id", 1).create());
      cache.getQueryService().createIndex("scoreIndex", "p.score", "/data p");
      return serverPort;
    });

    client.invoke(() -> {
      InternalClientCache cache = connectClient(port);
      Region<Integer, PdxInstance> data = cache.<Integer, PdxInstance>createClientRegionFactory(
          ClientRegionShortcut.PROXY).create("data");
      data.put(2, ((InternalCache) cache).createPdxInstanceFactory(RECORD, false).writeInt("id", 2)
          .writeInt("score", 7).create());

      QueryService queries = cache.getQueryService();
      assertThat(results(queries, "SELECT p.id FROM /data p WHERE p.score = 0"))
          .containsExactly(1);
      assertThat(results(queries, "SELECT p.id FROM /data p WHERE p.score = 7"))
          .containsExactly(2);
    });

    server.invoke(() -> {
      InternalCache cache = cacheRule.getCache();
      Index index = cache.getQueryService().getIndex(cache.getRegion("data"), "scoreIndex");
      assertThat(index.getStatistics().getTotalUses()).isEqualTo(2);
      assertThat(index.getStatistics().getReadLockCountLong()).isZero();
    });
  }

  @Test
  public void clientLocalQueryScansWhenSchemasAreNotTracked() {
    VM server = getVM(0);
    VM client = getVM(1);
    int port = server.invoke(this::startServer);

    client.invoke(() -> {
      InternalClientCache cache = connectClient(port);
      Region<Integer, PdxInstance> local = cache.<Integer, PdxInstance>createClientRegionFactory(
          ClientRegionShortcut.CACHING_PROXY).create("data");
      InternalCache internalCache = (InternalCache) cache;
      local.put(1,
          internalCache.createPdxInstanceFactory(RECORD, false).writeInt("id", 1).create());
      QueryService queries = cache.getLocalQueryService();
      Index index = queries.createIndex("scoreIndex", "p.score", "/data p");
      assertThat(internalCache.getPdxRegistry().getSchemaEpoch())
          .isEqualTo(TypeRegistry.UNKNOWN_SCHEMA_EPOCH);
      assertThat(index.getStatistics().getNumberOfValues()).isEqualTo(1);
      assertThat(results(queries, "SELECT p.id FROM /data p WHERE IS_UNDEFINED(p.score)"))
          .containsExactly(1);
    });

    server.invoke(() -> {
      InternalCache cache = cacheRule.getCache();
      cache.getRegion("typeSource").put(2,
          cache.createPdxInstanceFactory(RECORD, false).writeInt("id", 2)
              .writeInt("score", 7).create());
    });

    client.invoke(() -> {
      InternalClientCache cache = clientCacheRule.getClientCache();
      QueryService queries = cache.getLocalQueryService();
      Index index = queries.getIndex(cache.getRegion("data"), "scoreIndex");
      assertThat(results(queries, "SELECT p.score FROM /data p WHERE p.score = 0"))
          .containsExactly(0);
      assertThat(results(queries, "SELECT p.id FROM /data p WHERE IS_UNDEFINED(p.score)"))
          .isEmpty();
      assertThat(index.getStatistics().getTotalUses()).isZero();
      assertThat(index.getStatistics().getReadLockCountLong()).isZero();
    });
  }

  private int startServer() throws IOException {
    createRegions(RegionShortcut.REPLICATE);
    CacheServer server = cacheRule.getCache().addCacheServer();
    server.setPort(0);
    server.start();
    return server.getPort();
  }

  private InternalClientCache connectClient(int port) {
    clientCacheRule.createClientCache(new ClientCacheFactory()
        .addPoolServer(getServerHostName(), port).setPdxReadSerialized(true));
    return clientCacheRule.getClientCache();
  }

  private List<Object> results(QueryService queries, String query) throws Exception {
    return new ArrayList<>(((SelectResults<?>) queries.newQuery(query).execute()).asList());
  }

  private void createRegions(RegionShortcut shortcut) {
    cacheRule.createCache();
    InternalCache cache = cacheRule.getCache();
    cache.createRegionFactory(shortcut).create("data");
    cache.createRegionFactory(RegionShortcut.REPLICATE).create("typeSource");
  }
}
