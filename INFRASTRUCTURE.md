# Infrastructure

This repo brings up a small local "lakehouse" stack via `docker-compose.yml`:

```text
                               Your machine (host)

  Browser
   |  http://localhost:8888  (Jupyter)
   |  http://localhost:4040  (Spark UI - notebook)
   |  http://localhost:4041  (Spark UI - thrift)
   |  http://localhost:3903  (Garage web)
   |
   |                      Thrift / JDBC-ish
   +---------------------> localhost:10000
                            (dbt -> Spark Thrift Server)


                     Docker network: datainc (bridge)
  +-------------------------------------------------------------------+
  |                                                                   |
  |  +-------------------+        REST        +--------------------+  |
  |  | spark             |<------------------>| nessie             |  |
  |  | (Jupyter + Spark) |  http://nessie:    | (catalog/branches) |  |
  |  | ports: 8888,4040  |     19120/api/v1   | port: 19120        |  |
  |  +-------------------+                    | persists: ./nessie |  |
  |            |                               +--------------------+  |
  |            | S3A (Iceberg warehouse + data files)                 |
  |            v                                                      |
  |  +-------------------+                                           |
  |  | garage            |  S3 API: http://garage:3900                |
  |  | (S3-compatible)   |  bucket: lakehouse                         |
  |  | ports: 3900-3903  |  persists: docker volumes                   |
  |  +-------------------+                                           |
  |                                                                   |
  |  +-------------------+                                            |
  |  | spark-thrift       |-------------------------------------------+
  |  | (Spark ThriftSrv)  |  uses same Spark config + jars
  |  | ports: 10000,4040  |
  |  +-------------------+ 
  +-------------------------------------------------------------------+
```

Notes

- Spark is configured with Iceberg + Nessie extensions and points its Iceberg warehouse at `s3a://lakehouse/warehouse/`.
- Nessie stores catalog metadata (branches/refs, table pointers) and persists it under `./nessie/data`.
- Garage stores the actual table data/metadata files in its `lakehouse` bucket and persists to `garage-data`/`garage-meta` volumes.
- `spark/conf/spark-defaults.conf` is bind-mounted into both Spark containers.
- `notebooks/` is bind-mounted into the `spark` container.
