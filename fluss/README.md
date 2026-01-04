<!--
Copyright (c) 2012 - 2020 YCSB contributors. All rights reserved.

Licensed under the Apache License, Version 2.0 (the "License"); you
may not use this file except in compliance with the License. You
may obtain a copy of the License at

http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or
implied. See the License for the specific language governing
permissions and limitations under the License. See accompanying
LICENSE file.
-->

## Quick Start

This section describes how to run YCSB on Fluss.

### 1. Start Fluss Cluster

Make sure your Fluss cluster is running and accessible. For more information on setting up Fluss, please refer to the [Fluss documentation](https://fluss.apache.org/).

### 2. Create a Primary Key Table

Before running YCSB, you need to create a Primary Key Table in Fluss. The table must have at least one STRING primary key column. Example:

```sql
CREATE TABLE default.ycsb (
  key STRING PRIMARY KEY,
  field0 STRING,
  field1 STRING,
  field2 STRING,
  field3 STRING,
  field4 STRING,
  field5 STRING,
  field6 STRING,
  field7 STRING,
  field8 STRING,
  field9 STRING
) WITH (
  'bucket' = '4'
);
```

### 3. Install Java and Maven

### 4. Set Up YCSB

Git clone YCSB and compile:

    git clone http://github.com/brianfrankcooper/YCSB.git
    cd YCSB
    mvn -pl site.ycsb:fluss-binding -am clean package

### 5. Provide Fluss Connection Parameters

Set the following properties in the workload file or via command line:

**Required properties:**
- `fluss.bootstrap.servers` - Bootstrap servers for Fluss cluster (e.g., "localhost:9092")

**Optional properties:**
- `fluss.database` - Database name (default: "default")
- `fluss.table` - Table name (default: "ycsb")
- `fluss.client.id` - Client ID (default: "ycsb-client")

Example command:

    ./bin/ycsb load fluss -s -P workloads/workloada \
      -p "fluss.bootstrap.servers=localhost:9092" \
      -p "fluss.database=default" \
      -p "fluss.table=ycsb" > outputLoad.txt

### 6. Load data and run tests

Load the data:

    ./bin/ycsb load fluss -s -P workloads/workloada \
      -p "fluss.bootstrap.servers=localhost:9092" > outputLoad.txt

Run the workload test:

    ./bin/ycsb run fluss -s -P workloads/workloada \
      -p "fluss.bootstrap.servers=localhost:9092" > outputRun.txt

## Configuration Properties

### Required Properties

| Property | Description | Default |
|----------|-------------|---------|
| `fluss.bootstrap.servers` | Bootstrap servers for Fluss cluster (comma-separated list of host:port) | None (required) |

### Optional Properties

| Property | Description | Default |
|----------|-------------|---------|
| `fluss.database` | Database name | `default` |
| `fluss.table` | Table name | `ycsb` |
| `fluss.client.id` | Client ID for Fluss connection | `ycsb-client` |

## Table Requirements

- The table must be a **Primary Key Table** (not a Log Table)
- The table must have at least one **STRING** primary key column
- The primary key column will be used to store YCSB record keys
- Other columns can be of any supported type (STRING, BINARY, etc.)

## Limitations

1. **Scan Operation**: The current implementation scans only the first bucket of the table. For a complete scan across all buckets, you may need to modify the implementation.

2. **Data Type Mapping**: Field values are stored as STRING or BINARY based on the table schema. Make sure your table schema matches your data requirements.

3. **Schema Compatibility**: The table schema must be compatible with YCSB workloads. The primary key must be STRING type.

## Versions

This binding supports Fluss client version 0.9-SNAPSHOT and later.

