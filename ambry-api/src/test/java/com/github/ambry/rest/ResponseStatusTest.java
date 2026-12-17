/**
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
package com.github.ambry.rest;

import org.junit.Test;

import static org.junit.Assert.*;


/**
 * Unit tests for {@link ResponseStatus}.
 */
public class ResponseStatusTest {

  /**
   * Verifies that {@link ResponseStatus#NotImplemented} carries HTTP status code 501 and is classified exclusively as
   * a server error so downstream metrics and handlers do not misclassify it.
   */
  @Test
  public void testNotImplementedStatusCodeAndClassification() {
    assertEquals(501, ResponseStatus.NotImplemented.getStatusCode());
    assertTrue(ResponseStatus.NotImplemented.isServerError());
    assertFalse(ResponseStatus.NotImplemented.isSuccess());
    assertFalse(ResponseStatus.NotImplemented.isRedirection());
    assertFalse(ResponseStatus.NotImplemented.isClientError());
  }
}
