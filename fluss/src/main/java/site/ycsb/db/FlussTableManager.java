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
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.metadata.ChangelogImage;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.types.DataTypes;

import java.util.concurrent.CompletableFuture;

/**
 * A utility class to create or drop Fluss tables for YCSB testing.
 *
 * <p>Usage:
 * <pre>
 *   java -cp ... site.ycsb.db.FlussTableManager \
 *     --bootstrap-servers localhost:9092 \
 *     --table fluss.ycsb \
 *     --action create
 *
 *   java -cp ... site.ycsb.db.FlussTableManager \
 *     --bootstrap-servers localhost:9092 \
 *     --table fluss.ycsb \
 *     --action drop
 * </pre>
 */
public class FlussTableManager {

  private static final String DEFAULT_DATABASE = "fluss";
  private static final int DEFAULT_BUCKET_NUMBER = 30;

  public static void main(String[] args) {
    if (args.length < 4) {
      printUsage();
      System.exit(1);
    }

    String bootstrapServers = null;
    String tablePath = null;
    String action = null;

    // Parse arguments
    for (int i = 0; i < args.length; i++) {
      if (args[i].equals("--bootstrap-servers") && i + 1 < args.length) {
        bootstrapServers = args[++i];
      } else if (args[i].equals("--table") && i + 1 < args.length) {
        tablePath = args[++i];
      } else if (args[i].equals("--action") && i + 1 < args.length) {
        action = args[++i];
      }
    }

    if (bootstrapServers == null || tablePath == null || action == null) {
      System.err.println("Error: Missing required arguments");
      printUsage();
      System.exit(1);
    }

    if (!action.equals("create") && !action.equals("drop")) {
      System.err.println("Error: action must be 'create' or 'drop'");
      printUsage();
      System.exit(1);
    }

    // Parse table path (format: database.table or just table)
    String database;
    String table;
    if (tablePath.contains(".")) {
      String[] parts = tablePath.split("\\.", 2);
      database = parts[0];
      table = parts[1];
    } else {
      database = DEFAULT_DATABASE;
      table = tablePath;
    }

    try {
      // Create connection
      Configuration conf = new Configuration();
      conf.set(ConfigOptions.BOOTSTRAP_SERVERS, java.util.Arrays.asList(bootstrapServers.split(",")));

      Connection connection = ConnectionFactory.createConnection(conf);
      Admin admin = connection.getAdmin();

      TablePath path = TablePath.of(database, table);

      if (action.equals("create")) {
        createTable(admin, path);
      } else {
        dropTable(admin, path);
      }

      admin.close();
      connection.close();
      System.out.println("Operation completed successfully.");
    } catch (Exception e) {
      System.err.println("Error: " + e.getMessage());
      e.printStackTrace();
      System.exit(1);
    }
  }

  private static void createTable(Admin admin, TablePath tablePath) throws Exception {
    System.out.println("Creating table: " + tablePath);

    // Check if table already exists
    CompletableFuture<Boolean> existsFuture = admin.tableExists(tablePath);
    if (existsFuture.get()) {
      System.out.println("Table " + tablePath + " already exists. Skipping creation.");
      return;
    }

    // Create schema for YCSB workload
    // Primary key: key (STRING)
    // Fields: field0-field9 (STRING)
    Schema schema = Schema.newBuilder()
        .column("key", DataTypes.STRING())
        .column("field0", DataTypes.STRING())
        .column("field1", DataTypes.STRING())
        .column("field2", DataTypes.STRING())
        .column("field3", DataTypes.STRING())
        .column("field4", DataTypes.STRING())
        .column("field5", DataTypes.STRING())
        .column("field6", DataTypes.STRING())
        .column("field7", DataTypes.STRING())
        .column("field8", DataTypes.STRING())
        .column("field9", DataTypes.STRING())
        .primaryKey("key")
        .build();

    // Create table descriptor
    TableDescriptor tableDescriptor = TableDescriptor.builder()
        .schema(schema)
        .distributedBy(DEFAULT_BUCKET_NUMBER, "key")
        .logFormat(LogFormat.COMPACTED)
        .property(ConfigOptions.TABLE_CHANGELOG_IMAGE, ChangelogImage.WAL)
        .build();

    // Create table
    CompletableFuture<Void> createFuture = admin.createTable(tablePath, tableDescriptor, true);
    createFuture.get();

    System.out.println("Table " + tablePath + " created successfully.");
  }

  private static void dropTable(Admin admin, TablePath tablePath) throws Exception {
    System.out.println("Dropping table: " + tablePath);

    // Check if table exists
    CompletableFuture<Boolean> existsFuture = admin.tableExists(tablePath);
    if (!existsFuture.get()) {
      System.out.println("Table " + tablePath + " does not exist. Skipping drop.");
      return;
    }

    // Drop table
    CompletableFuture<Void> dropFuture = admin.dropTable(tablePath, true);
    dropFuture.get();

    System.out.println("Table " + tablePath + " dropped successfully.");
  }

  private static void printUsage() {
    System.out.println("Usage: FlussTableManager --bootstrap-servers <servers> --table <table> --action <create|drop>");
    System.out.println();
    System.out.println("Arguments:");
    System.out.println("  --bootstrap-servers  Bootstrap servers for Fluss cluster (comma-separated)");
    System.out.println("  --table              Table path in format 'database.table' or just 'table' (default database: fluss)");
    System.out.println("  --action             Action to perform: 'create' or 'drop'");
    System.out.println();
    System.out.println("Examples:");
    System.out.println("  Create table:");
    System.out.println("    FlussTableManager --bootstrap-servers localhost:9092 --table fluss.ycsb --action create");
    System.out.println();
    System.out.println("  Drop table:");
    System.out.println("    FlussTableManager --bootstrap-servers localhost:9092 --table fluss.ycsb --action drop");
  }
}

