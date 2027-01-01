Files written by Google Cloud Datastream for MySQL sources, copied unchanged from
https://github.com/GoogleCloudPlatform/DataflowTemplates at commit 843e9bc4822d50da2b36fc59fc5a4c5cd497cf71
(Apache License 2.0, see LICENSE-DataflowTemplates), folder `v2/datastream-to-spanner/src/test/resources`:

- `DataStreamToSpannerDDLIT/mysql-cdc1-AllDatatypeColumns.avro`, `mysql-backfill-AllDatatypeColumns.avro`
- `SeparateShadowTableDatabaseIT/my_table-simpleTest-pk-update.avro`
- `DataStreamToSpannerMixedIT/Books.avro`, renamed to `shared-position-Books.avro`

They contain no JSON or SET columns and no GTID-mode events. `scripts/capture_datastream_fixtures.py` collects those
from a stream of your own.
