/**
 * Copyright (c) 2012 - 2020 YCSB contributors. All rights reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you
 * may not use this file except in compliance with the License. You
 * may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or
 * implied. See the License for the specific language governing
 * permissions and limitations under the License. See accompanying
 * LICENSE file.
 */

package site.ycsb.db;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.lookup.LookupResult;
import org.apache.fluss.client.lookup.Lookuper;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.types.RowType;
import site.ycsb.ByteArrayByteIterator;
import site.ycsb.ByteIterator;
import site.ycsb.DB;
import site.ycsb.DBException;
import site.ycsb.Status;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.Vector;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

/**
 * Fluss client binding for YCSB.
 *
 * <p>This binding uses Fluss client API to interact with Fluss tables.
 * The table must be a Primary Key Table with a STRING primary key column.
 *
 * <p>Configuration properties:
 * <ul>
 *   <li>fluss.bootstrap.servers - Bootstrap servers for Fluss cluster (required)
 *   <li>fluss.database - Database name (default: "default")
 *   <li>fluss.table - Table name (default: "ycsb")
 *   <li>fluss.client.id - Client ID (default: "ycsb-client")
 * </ul>
 */
public class FlussClient extends DB {

  public static final String BOOTSTRAP_SERVERS_PROPERTY = "fluss.bootstrap.servers";
  public static final String DATABASE_PROPERTY = "fluss.database";
  public static final String TABLE_PROPERTY = "fluss.table";

  private static final String DEFAULT_DATABASE = "fluss";
  private static final String DEFAULT_TABLE = "ycsb";

  private Connection connection;
  private Table table;
  private TablePath tablePath;
  private TableInfo tableInfo;
  private Lookuper lookuper;
  private UpsertWriter upsertWriter;
  private RowType rowType;
  private int primaryKeyIndex = 0;
  GenericRow lookupKey;

  GenericRow deleteRow;

  GenericRow insertRow;

  GenericRow updateRow;

  @Override
  public void init() throws DBException {
    Properties props = getProperties();

    String bootstrapServers = props.getProperty(BOOTSTRAP_SERVERS_PROPERTY);
    if (bootstrapServers == null || bootstrapServers.isEmpty()) {
      throw new DBException("Property " + BOOTSTRAP_SERVERS_PROPERTY + " is required");
    }

    String database = props.getProperty(DATABASE_PROPERTY, DEFAULT_DATABASE);
    String tableName = props.getProperty(TABLE_PROPERTY, DEFAULT_TABLE);

    try {
      Configuration conf = new Configuration();
      conf.setString(ConfigOptions.BOOTSTRAP_SERVERS.key(), bootstrapServers);
        for (Map.Entry<Object, Object> property : props
                .entrySet()) {
            conf.setString((String) property.getKey(),
                    (String) property.getValue());
        }

      connection = ConnectionFactory.createConnection(conf);
      tablePath = TablePath.of(database, tableName);
      table = connection.getTable(tablePath);
      tableInfo = table.getTableInfo();

      if (!tableInfo.hasPrimaryKey()) {
        throw new DBException("Table " + tablePath + " must be a Primary Key Table");
      }

      rowType = tableInfo.getRowType();
      List<String> primaryKeys = tableInfo.getPrimaryKeys();
      if (primaryKeys.isEmpty()) {
        throw new DBException("Table " + tablePath + " must have at least one primary key");
      }

      primaryKeyIndex = tableInfo.getSchema().getPrimaryKeyIndexes()[0];

      lookuper = table.newLookup().createLookuper();
      upsertWriter = table.newUpsert().createWriter();
      lookupKey = new GenericRow(primaryKeys.size());
      deleteRow = new GenericRow(primaryKeys.size());
      insertRow = new GenericRow(rowType.getFieldCount());
      updateRow = new GenericRow(rowType.getFieldCount());
    } catch (Exception e) {
      throw new DBException("Failed to initialize Fluss client", e);
    }
  }

  @Override
  public void cleanup() throws DBException {
    try {
      if (upsertWriter != null) {
        upsertWriter.flush();
      }
      if (lookuper != null) {
        // Lookuper doesn't have close method, but we can set it to null
        lookuper = null;
      }
      if (table != null) {
        table.close();
      }
      if (connection != null) {
        connection.close();
      }
    } catch (Exception e) {
      throw new DBException("Failed to cleanup Fluss client", e);
    }
  }

  @Override
  public Status read(String tableName, String key, Set<String> fields,
                     Map<String, ByteIterator> result) {
    try {
      // Create lookup key row with the primary key
      // The lookup key row should only contain primary key fields in order
      // For YCSB, we assume the first primary key is the key field
      lookupKey.setField(0, BinaryString.fromBytes(
              key.getBytes(StandardCharsets.UTF_8)
      ));

      CompletableFuture<LookupResult> future = lookuper.lookup(lookupKey);
      LookupResult lookupResult = future.get();

      InternalRow row = lookupResult.getSingletonRow();
      if (row == null) {
        return Status.NOT_FOUND;
      }

      if (fields != null) {
        // Extract fields from the row
        List<String> fieldNames = rowType.getFieldNames();
        for (int i = 0; i < fieldNames.size(); i++) {
          String fieldName = fieldNames.get(i);
          if (fields.contains(fieldName)) {
            result.put(fieldName, new ByteArrayByteIterator(row.getString(i)
                    .toBytes()
            ));
          }
        }
      }
      return Status.OK;
    } catch (InterruptedException | ExecutionException e) {
      System.err.println("Error reading key " + key + ": " + e.getMessage());
      e.printStackTrace();
      return Status.ERROR;
    } catch (Exception e) {
      System.err.println("Unexpected error reading key " + key + ": " + e.getMessage());
      e.printStackTrace();
      return Status.ERROR;
    }
  }

  @Override
  public Status insert(String tableName, String key, Map<String, ByteIterator> values) {
    GenericRow row = createRowFromValues(key, values);
    upsertWriter.upsert(row);
    return Status.OK;
  }

  @Override
  public Status update(String tableName, String key, Map<String, ByteIterator> values) {
    // Update is the same as insert (upsert) in Fluss
    return insert(tableName, key, values);
  }

  @Override
  public Status delete(String tableName, String key) {
    GenericRow deleteRow = new GenericRow(11);

    // Set primary key
    deleteRow.setField(0, BinaryString.fromBytes(key.getBytes(StandardCharsets.UTF_8)));
    // Other fields are null, which is fine for delete operation

    upsertWriter.delete(deleteRow);
    return Status.OK;
  }

  @Override
  public Status scan(String tableName, String startkey, int recordcount,
                     Set<String> fields, Vector<HashMap<String, ByteIterator>> result) {
    throw new UnsupportedOperationException("Not supported yet.");
  }

  /**
   * Creates a GenericRow from YCSB key and values.
   * The primary key is set at the primary key position, and other fields are set based on row type.
   */
  private GenericRow createRowFromValues(String key, Map<String, ByteIterator> values) {
    List<String> fieldNames = rowType.getFieldNames();
    GenericRow row = new GenericRow(fieldNames.size());
    for (int i = 0; i < fieldNames.size(); i++) {
      String fieldName = fieldNames.get(i);
      if (i == primaryKeyIndex) {
        // Set primary key
        row.setField(i, BinaryString.fromBytes(key.getBytes(StandardCharsets.UTF_8)));
      } else {
        // Set field value from values map
        ByteIterator byteIter = values.get(fieldName);
        row.setField(i, BinaryString.fromBytes(byteIter.toArray()));
      }
    }

    return row;
  }
}

