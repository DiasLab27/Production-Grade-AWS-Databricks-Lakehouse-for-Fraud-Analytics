# Right to Erasure – Procedure

How to erase one cardholder from the platform (GDPR Article 17, CCPA).

> Tested offline only: unit tests, and a local Delta Lake run of the deletion, the streams and the file clean-up.
> Run it once on Dev with a test card before the first real request.

## Where the data is

| Place | Holds | How it is erased |
|---|---|---|
| Source system | The original record | By its owner, first. Otherwise the next file brings the data back |
| Raw CSV files in S3 | Card number, name, address, date of birth | File rewritten without the rows |
| `raw_transactions` | A copy of every row | Script |
| `bronze_transactions` | Valid rows | Script |
| `bronze_transactions_quarantine` | Rejected rows, sometimes with the number in `_rescued_data` | Script |
| `silver_transactions` | Card number and name | Script |
| Gold tables | A token, and totals that include the cardholder | Recomputed from Silver |

## Before you start

- Check the identity of the requester, and whether a law requires you to keep some of the data. This is a decision for the data protection officer, not for the script
- Use an identity that is a member of `data-engineering`. Others see masked card numbers and would find nothing. The script checks it
- Set `DATABRICKS_HOST` and `DATABRICKS_SQL_WAREHOUSE_ID`
- Use a request reference without personal data, for example `REQ-2027-014`

## Steps

1. **Ask the source system** to erase the record and to stop sending it.
2. **Run the daily job once, then pause its schedule.** `make run-pipeline ENV=prod`. Every row must have reached Silver, because a row still on its way would come back later. The script stops if this is not the case.
3. **Count and list.** `make erasure-check ENV=prod REQUEST=REQ-2027-014`. Nothing is changed. Keep the list of source files: it cannot be rebuilt after step 4.
4. **Delete.** `make erasure-run ENV=prod REQUEST=REQ-2027-014`. The script deletes from raw, Bronze, quarantine and Silver, in this order. It rewrites the files that held the rows, and logs each step in `audit.erasure_log`. If it is interrupted, run it again.
5. **Rewrite the source files** of the list without the rows, at the same path, starting with the oldest. A file older than one year is in Glacier: restore it before you read it. S3 keeps the old version of a replaced or deleted object. The lifecycle rule of the bucket removes it after 14 days.
6. **Refresh Gold.** `make run-gold ENV=prod`.
7. **Verify.** `make erasure-verify ENV=prod REQUEST=REQ-2027-014`. It must find no row, and as many cardholders in Gold as in Silver.
8. **Resume the schedule.**
9. **Check the end of the delay.** `DESCRIBE HISTORY` on each table must show a `VACUUM END` more than 7 days after step 4. Then close the request.

The card number is typed at a hidden prompt. It is never in the command, on the screen or in the log.

Two copies deserve attention:

- **History of the tables.** Delta writes the condition of a `DELETE` in the table history. So the script puts the number in a temporary table, deletes with a `MERGE` on that table, and drops it at the end. Never run a `DELETE` with the number written in it
- **Query history.** The number is sent to the warehouse as a query parameter. Restrict who can read the query history

## When the data is really gone

After step 4, no query on the current tables returns the rows. The old files still exist for a while, and an engineer could read them with time travel.

With the default settings, the last copy disappears after about 22 days: 7 days of table history, up to 1 day for the maintenance, 14 days of old S3 versions.

The dropped temporary table holds only the card number. Unity Catalog removes its files after its own delay.

Table statistics are limited to columns without personal data (`delta.dataSkippingStatsColumns`). Otherwise the lowest and highest card numbers would stay in the table log.

This delay relies on the automatic maintenance of the pipelines, and on a daily job that keeps running.

## Why the pipelines had to change

Silver follows Bronze as a stream, and a stream stops when rows are deleted in its source. The option `skipChangeCommits` tells it to ignore deletions. So a deletion in Bronze never reaches Silver by itself, and the script deletes in each table.

## Limits

- **Full refresh.** Bronze is then rebuilt from the source files. If step 5 was skipped, the erased data comes back
- **Order of the files.** Silver keeps the version from the most recent file, and a rewritten file becomes recent. After a rewrite, a full refresh can prefer an old version of a transaction that a later file had corrected. Rewrite the later files too, in their original order, before a full refresh
- **Exports.** Copies made outside the platform, such as extracts and dashboards sent by email, are not covered
- **One card at a time.** A person with several cards needs one run per card. For many requests, use a table of requests and a scheduled job
