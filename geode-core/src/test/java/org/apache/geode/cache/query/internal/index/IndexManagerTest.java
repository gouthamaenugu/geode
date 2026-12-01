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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.geode.LogWriter;
import org.apache.geode.cache.EvictionAction;
import org.apache.geode.cache.EvictionAttributes;
import org.apache.geode.cache.RegionAttributes;
import org.apache.geode.cache.query.IndexType;
import org.apache.geode.cache.query.MultiIndexCreationException;
import org.apache.geode.cache.query.NameNotFoundException;
import org.apache.geode.cache.query.internal.AttributeDescriptor;
import org.apache.geode.cache.query.internal.CompiledValue;
import org.apache.geode.cache.query.internal.DefaultQuery;
import org.apache.geode.cache.query.internal.ExecutionContext;
import org.apache.geode.cache.query.internal.QueryConfigurationService;
import org.apache.geode.internal.cache.InternalCache;
import org.apache.geode.internal.cache.LocalRegion;
import org.apache.geode.internal.cache.RegionEntry;
import org.apache.geode.pdx.PdxSerializationException;
import org.apache.geode.pdx.internal.InternalPdxInstance;
import org.apache.geode.pdx.internal.TypeRegistry;

@SuppressWarnings("deprecation")
public class IndexManagerTest {
  private final LocalRegion region = mock(LocalRegion.class);
  private final InternalCache cache = mock(InternalCache.class);
  private final TypeRegistry registry = mock(TypeRegistry.class);
  private IndexManager indexManager;

  @Before
  public void setUp() {
    RegionAttributes regionAttributes = mock(RegionAttributes.class);
    when(regionAttributes.getIndexMaintenanceSynchronous()).thenReturn(true);
    when(regionAttributes.getEvictionAttributes()).thenReturn(mock(EvictionAttributes.class));
    when(regionAttributes.getEvictionAttributes().getAction())
        .thenReturn(EvictionAction.DEFAULT_EVICTION_ACTION);
    when(region.getAttributes()).thenReturn(regionAttributes);

    when(region.getCache()).thenReturn(cache);
    when(cache.getLogger()).thenReturn(mock(LogWriter.class));
    when(cache.getPdxRegistry()).thenReturn(registry);
    when(cache.getService(QueryConfigurationService.class))
        .thenReturn(mock(QueryConfigurationService.class));
    indexManager = new IndexManager(cache, region);
  }

  @After
  public void clearPdxLookups() {
    DefaultQuery.clearPdxThreadLocals();
  }

  @Test
  public void refreshSkipsUnrelatedFieldsAndEmptyUndefinedMappings() throws Exception {
    String[] definitions = {"/records"};
    CompactRangeIndex index = spy(new CompactRangeIndex(cache, "score", region, "/records p",
        "index_iter1.score", "*", "/records p", "p.score", definitions,
        mock(AbstractIndex.InternalIndexStatistics.class)));
    index.markValid(true);
    FunctionalIndexCreationHelper helper = mock(FunctionalIndexCreationHelper.class);
    helper.canonicalizedIteratorNames = new String[] {"index_iter1"};
    index.setPdxFieldName(helper);
    assertMissingField(index.newIndexExecutionContext(null));

    when(registry.getFieldEpoch("Record", "score")).thenReturn(0L);
    assertThat(indexManager.refreshIfNeeded(index, 1)).isTrue();
    assertThat(index.pdxSchemaEpoch).isEqualTo(1);
    when(registry.getFieldEpoch("Record", "score")).thenReturn(2L);
    assertThat(indexManager.refreshIfNeeded(index, 2)).isTrue();
    assertThat(index.pdxSchemaEpoch).isEqualTo(2);
    verify(index).hasUndefinedMapping();
    verify(index, never()).rebuildIndexData();
  }

  @Test
  public void unknownSchemaEpochFallsBackBeforeTakingAnIndexLock() throws Exception {
    String[] definitions = {"/records"};
    CompiledValue expression = mock(CompiledValue.class);
    ExecutionContext context = mock(ExecutionContext.class);
    AbstractIndex index = mock(AbstractIndex.class);
    when(index.isValid()).thenReturn(true);
    when(index.isPopulated()).thenReturn(true);
    when(index.getType()).thenReturn(IndexType.FUNCTIONAL);
    when(index.getCanonicalizedIteratorDefinitions()).thenReturn(definitions);
    when(index.isMatchingWithIndexExpression(expression, "", context)).thenReturn(true);
    when(index.hasMissingPdxField()).thenReturn(true);
    when(registry.getSchemaEpoch()).thenReturn(TypeRegistry.UNKNOWN_SCHEMA_EPOCH);
    indexManager.addIndex("score", index);

    assertThat(
        indexManager.getBestMatchIndex(IndexType.FUNCTIONAL, definitions, expression, context))
            .isNull();
    assertThat(indexManager.getIndex(IndexType.FUNCTIONAL, definitions, expression, context))
        .isNull();
    verify(index, never()).tryAcquireIndexWriteLock();
    verify(index, never()).acquireIndexReadLockForRemove();
  }

  @Test
  public void corruptedIndexIsRejectedBeforeTakingReadLock() throws Exception {
    AbstractIndex index = mock(AbstractIndex.class);
    when(index.isPopulated()).thenReturn(true);
    when(index.getType()).thenReturn(IndexType.FUNCTIONAL);
    when(registry.getSchemaEpoch()).thenReturn(2L);
    indexManager.addIndex("score", index);

    String[] definitions = {"/records"};
    CompiledValue expression = mock(CompiledValue.class);
    ExecutionContext context = mock(ExecutionContext.class);
    assertThat(
        indexManager.getBestMatchIndex(IndexType.FUNCTIONAL, definitions, expression, context))
            .isNull();
    assertThat(indexManager.getIndex(IndexType.FUNCTIONAL, definitions, expression, context))
        .isNull();
    assertThat(indexManager.refreshIfNeeded(index, 2)).isFalse();
    assertThat(index.pdxSchemaEpoch).isZero();
    verify(index, never()).acquireIndexReadLockForRemove();
    verify(index, never()).rebuildIndexData();
  }

  @Test
  public void failedPopulationClearsCachedPdxFieldAndMethodMisses() throws Exception {
    RegionEntry entry = mock(RegionEntry.class);
    when(region.getBestIterator(true)).thenReturn(List.of(entry).iterator());
    AbstractIndex index = mock(AbstractIndex.class);
    when(index.getType()).thenReturn(IndexType.FUNCTIONAL);
    ExecutionContext context = new ExecutionContext(null, cache);
    when(index.addIndexMapping(entry)).thenAnswer(invocation -> {
      assertMissingField(context);
      assertThat(DefaultQuery.getPdxClasstoMethodsmap())
          .isEqualTo(Map.of("Record", Set.of("score")));
      throw new IMQException("failed population");
    });

    assertThatThrownBy(() -> indexManager.populateIndexes(new ArrayList<>(List.of(index))))
        .isInstanceOf(MultiIndexCreationException.class);
    assertThat(DefaultQuery.getPdxClasstoMethodsmap()).isEmpty();
    assertMissingField(context);
    verify(registry, times(2)).getPdxTypeForField("score", "Record");
  }

  private void assertMissingField(ExecutionContext context) throws Exception {
    InternalPdxInstance value = mock(InternalPdxInstance.class);
    when(value.getClassName()).thenReturn("Record");
    when(value.getCachedObject()).thenThrow(new PdxSerializationException("no domain class"));
    assertThatThrownBy(() -> new AttributeDescriptor(registry, "score").read(value, context))
        .isInstanceOf(NameNotFoundException.class);
  }

  @Test
  public void addIndexMappingShouldMarkIndexAsInvalidWhenAddMappingOperationFails()
      throws IMQException {
    RegionEntry mockEntry = mock(RegionEntry.class);
    AbstractIndex mockIndex = mock(AbstractIndex.class);
    mockIndex.prIndex = mock(AbstractIndex.class);
    when(mockIndex.addIndexMapping(any())).thenThrow(new IMQException("Mock Exception"));

    assertThatCode(() -> indexManager.addIndexMapping(mockEntry, mockIndex))
        .doesNotThrowAnyException();
    verify(mockIndex, times(1)).markValid(false);
    verify((AbstractIndex) mockIndex.prIndex, times(1)).markValid(false);
  }

  @Test
  public void removeIndexMappingShouldMarkIndexAsInvalidWhenRemoveMappingOperationFails()
      throws IMQException {
    RegionEntry mockEntry = mock(RegionEntry.class);
    AbstractIndex mockIndex = mock(AbstractIndex.class);
    mockIndex.prIndex = mock(AbstractIndex.class);
    when(mockIndex.removeIndexMapping(mockEntry, 1)).thenThrow(new IMQException("Mock Exception"));

    assertThatCode(() -> indexManager.removeIndexMapping(mockEntry, mockIndex, 1))
        .doesNotThrowAnyException();
    verify(mockIndex, times(1)).markValid(false);
    verify((AbstractIndex) mockIndex.prIndex, times(1)).markValid(false);
  }
}
