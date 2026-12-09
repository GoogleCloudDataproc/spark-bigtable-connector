# Release Notes

## Next

* fix: mask custom authentication provider arguments in the connector's log and error messages, and stop printing the options map in the query plans of reads (a read now shows only its project, instance and table). Versions 0.7.0 to 0.10.2 could print these arguments in clear text.

## 0.10.2 - 2026-11-19

* fix: relocate the remaining third-party classes in the shaded jars and stop bundling Conscrypt

## 0.10.1 - 2026-08-05

* fix: publish the Spark 4 connector artifact (spark-bigtable-spark4_2.13), which was missing from the 0.10.0 release

## 0.10.0 - 2026-08-04

* PR #115: feat: add spark 4.x support

## 0.9.1 - 2026-05-14

* PR #110: chore: remove unused StaticLoggerBinder import

## 0.9.0 - 2026-04-27

* PR #107: feat: add an option to skip reading large rows

## 0.8.0 - 2025-11-26

* PR #99: feat: provide option to pass in a row filter in df and RDD
* PR #101: feat: pushdown column filters from catalog

## 0.7.2 - 2025-10-20

* PR #97: fix: set max cell version to 1 for reads from dataframe

## 0.7.1 - 2025-09-23

* PR #92: fix: regex read row conversions
* PR #87: fix: fix script for pyspark job to include scala 2.13 version 

## 0.7.0 - 2025-08-11

* PR #81: feat: Support parameters on custom authentication providers

## 0.6.0 - 2025-05-23

* PR #69: feat: Push down joins for reading from Bigtable
* PR #75: feat: Support for custom authentication providers

## 0.5.0 - 2025-05-16

* PR #72: feat: Dynamic column qualifier support for reading from Bigtable

## 0.4.0 - 2025-03-10

* PR #52: feat: Scala Version Upgrade (2.12 -> 2.13).

## 0.3.0 - 2025-01-09

* PR #46: feat: Improve BigtableRDD usage.
* PR #44: feat: Add OpenLineage reporting support.
* PR #42: feat: Add RDD support to the connector.

## 0.2.1 - 2024-08-21

* PR #36: chore: Update Bigtable Java client version to 2.42.0.
* PR #35: test: Add testing for Data Boost.

## 0.2.0 - 2024-07-29

* PR #33: feat: Add support for more primitive types, i.e., Int, Float, etc.

## 0.1.1 - 2024-06-11

* PR #10: ci: Create a new profile for the release

## 0.1.0 - 2024-05-01

* Initial release
