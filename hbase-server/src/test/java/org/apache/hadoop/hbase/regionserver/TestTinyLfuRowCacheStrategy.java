/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.hadoop.hbase.regionserver;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.Waiter;
import org.apache.hadoop.hbase.client.RegionInfo;
import org.apache.hadoop.hbase.testclassification.RegionServerTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

@Tag(RegionServerTests.TAG)
@Tag(SmallTests.TAG)
public class TestTinyLfuRowCacheStrategy {

  @Test
  public void testEvictionsAndInvalidationsAreCountedSeparately() throws Exception {
    Configuration conf = HBaseConfiguration.create();
    conf.setFloat(HConstants.ROW_CACHE_SIZE_KEY, 0.01f);
    TinyLfuRowCacheStrategy strategy = new TinyLfuRowCacheStrategy(conf);
    HRegion region = Mockito.mock(HRegion.class);
    RegionInfo regionInfo = Mockito.mock(RegionInfo.class);
    Mockito.when(regionInfo.getEncodedName()).thenReturn("region");
    Mockito.when(region.getRegionInfo()).thenReturn(regionInfo);

    // A replaced row is still cached, so it is neither evicted nor invalidated
    RowCacheKey key = new RowCacheKey(region, Bytes.toBytes("row"));
    strategy.cacheRow(key, row("row", 100));
    strategy.cacheRow(key, row("row", 100));
    // Removing the row explicitly invalidates it. The cache notifies the removals asynchronously.
    strategy.evictRow(key);
    Waiter.waitFor(conf, 10_000, () -> strategy.getInvalidatedRowCount() == 1);
    assertEquals(0, strategy.getEvictedRowCount());

    // Rows that do not fit in the cache evict others because the cache is full
    int rowSize = (int) (strategy.getMaxSize() / 10);
    for (int i = 0; i < 30; i++) {
      strategy.cacheRow(new RowCacheKey(region, Bytes.toBytes("row" + i)), row("row" + i, rowSize));
    }
    Waiter.waitFor(conf, 10_000, () -> strategy.getEvictedRowCount() > 0);
    assertTrue(strategy.getCount() < 30);
    assertEquals(1, strategy.getInvalidatedRowCount());
  }

  private static RowCells row(String row, int valueLength) throws CloneNotSupportedException {
    RowCells rowCells = new RowCells(List.of(new KeyValue(Bytes.toBytes(row), Bytes.toBytes("CF"),
      Bytes.toBytes("q"), 1, new byte[valueLength])));
    assertNotNull(rowCells);
    return rowCells;
  }
}
