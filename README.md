NYC Taxi Data Engineering — AWS Glue Pipeline
Course: 908402 — Data Engineering Project
Instructor: Dr. Mohammad Aloun
Semester: First Semester 2026/2027
Overview
This repository documents a batch data pipeline for NYC Yellow Taxi data. Amazon S3 stores the Raw, Clean, Curated and Bad Rows zones. AWS Glue crawlers populate the Glue Data Catalog, three Glue ETL jobs process and organize the data, a Glue Workflow orchestrates the jobs, and Amazon Athena supports SQL analytics.
Architecture
Raw S3 → job1_clean_raw → Clean Parquet + Bad Rows → job2_build_curated → Fact + Dimensions → job3_summary_stats → Athena / dashboard
Data inputs
- Yellow Taxi trip records — Parquet.
- Taxi Zone lookup — CSV.
- Payment lookup — TXT containing JSON Lines (six mappings).
Official TLC source: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page

TLC notes that the trip records are supplied by authorized technology providers and that TLC does not guarantee their accuracy.
AWS resources
- S3 bucket: alaboode (region observed: eu-north-1).
- Glue database: taxi_raw_db.
- Crawlers: taxi-raw-crawler, taxi-clean-crawler, taxi-curated-crawler.
- Jobs: job1_clean_raw, job2_build_curated, job3_summary_stats.
- Workflow: taxi-etl-workflow.
Curated model
- curated_fact_taxi_trips
- curated_dim_date
- curated_dim_zone
- curated_dim_payment
Data quality rules
R1 required timestamps/location IDs; R2 chronological timestamps; R3 passenger count 1–6; R4 distance >0 and ≤200; R5 fare/tip non-negative and total amount >0; R6 pickup/drop-off zone IDs exist; R7 duplicate-trip composite-key heuristic; R8 payment type 1–6.
Monthly export snapshot
The supplied Athena monthly CSV contains seven month buckets, summing to 8,552,951 trips and $238,436,336.85 in reported revenue. January–March 2025 are the three high-volume months used in the dashboard trend charts. December 2007, January 2009, December 2024 and April 2025 have fewer than 1,000 trips and are flagged for verification. Validate source files and date grouping before using these aggregates as final project findings.
Final checks before submission
1. Attach the latest successful Glue Workflow run and three Job run screenshots.
2. Save and capture five successful Athena queries.
3. Capture CloudWatch data-quality counts (total, clean, bad, first reject reason).
4. Complete the 5-worker benchmark and record runtime/DPU-hours; the available baseline is 2 workers, G.1X, 2:56, Succeeded.
5. Confirm the month coverage from the raw input filenames.
6. Add team-member contributions and verify payment-lookup mapping provenance.
Repository contents
Keep final Glue scripts under src/, SQL files under sql/, evidence under docs/screenshots/, and the dashboard under reports/. Do not commit AWS keys, passwords, session tokens or large raw data files.

## team 
-> abdullah mohammed al-awaysi
-> yacut jacob 
-> saed barakat
