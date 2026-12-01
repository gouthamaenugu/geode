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
package org.apache.geode.cache.query.cq.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Set;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.geode.CancelCriterion;
import org.apache.geode.cache.query.NameNotFoundException;
import org.apache.geode.cache.query.QueryInvocationTargetException;
import org.apache.geode.cache.query.internal.AttributeDescriptor;
import org.apache.geode.cache.query.internal.CompiledSelect;
import org.apache.geode.cache.query.internal.DefaultQuery;
import org.apache.geode.cache.query.internal.ExecutionContext;
import org.apache.geode.distributed.DistributedSystem;
import org.apache.geode.internal.cache.InternalCache;
import org.apache.geode.pdx.PdxSerializationException;
import org.apache.geode.pdx.internal.InternalPdxInstance;
import org.apache.geode.pdx.internal.TypeRegistry;

public class CqServiceImplTest {
  private final ExecutionContext context = mock(ExecutionContext.class);
  private final CqQueryImpl cq = mock(CqQueryImpl.class);
  private final DefaultQuery query = mock(DefaultQuery.class);
  private final CompiledSelect select = mock(CompiledSelect.class);
  private final TypeRegistry registry = mock(TypeRegistry.class);
  private final InternalPdxInstance value = mock(InternalPdxInstance.class);
  private final AttributeDescriptor attribute = new AttributeDescriptor(registry, "score");
  private CqServiceImpl service;

  @Before
  public void setUp() {
    InternalCache cache = mock(InternalCache.class);
    when(cache.getCancelCriterion()).thenReturn(mock(CancelCriterion.class));
    when(cache.getDistributedSystem()).thenReturn(mock(DistributedSystem.class));
    service = new CqServiceImpl(cache);

    when(cq.getQueryExecutionContext()).thenReturn(context);
    when(context.getScopeNum()).thenReturn(1);
    when(cq.getQuery()).thenReturn(query);
    when(query.getSelect()).thenReturn(select);
    when(value.getClassName()).thenReturn("Record");
    when(value.getCachedObject()).thenThrow(new PdxSerializationException("no domain class"));
  }

  @After
  public void clearPdxLookups() {
    DefaultQuery.clearPdxThreadLocals();
  }

  @Test
  public void fastEvaluationClearsPdxMissesOnSuccess() throws Exception {
    when(select.evaluateCq(context)).thenAnswer(invocation -> {
      readMissingAttribute();
      return true;
    });

    assertThat(service.evaluateQuery(cq, new Object[] {value})).isTrue();
    assertPdxMissesWereCleared();
  }

  @Test
  public void fastEvaluationClearsPdxMissesWhenEvaluationThrows() throws Exception {
    QueryInvocationTargetException failure =
        new QueryInvocationTargetException("evaluation failed");
    when(select.evaluateCq(context)).thenAnswer(invocation -> {
      readMissingAttribute();
      throw failure;
    });

    assertThatThrownBy(() -> service.evaluateQuery(cq, new Object[] {value})).isSameAs(failure);
    assertPdxMissesWereCleared();
  }

  private void readMissingAttribute() {
    assertThatThrownBy(() -> attribute.read(value, context))
        .isInstanceOf(NameNotFoundException.class);
    assertThat(DefaultQuery.getPdxClasstoMethodsmap()).containsEntry("Record", Set.of("score"));
  }

  private void assertPdxMissesWereCleared() throws Exception {
    verify(select).evaluateCq(context);
    verify(query, never()).executeUsingContext(context);
    assertThat(DefaultQuery.getPdxClasstoMethodsmap()).isEmpty();
    readMissingAttribute();
    verify(registry, times(2)).getPdxTypeForField("score", "Record");
  }
}
