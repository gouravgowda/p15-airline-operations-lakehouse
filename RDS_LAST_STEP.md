# REMEMBER: RDS is the LAST step

Sir's requirements for the friend-account (Just Ship It / 601068118038) build:
- All 3 layers inside `processed/` in S3: processed/bronze, processed/silver, processed/gold
- 3 Glue ETL jobs: airline_bronze, airline_silver, airline_gold
- Dimension tables stay in S3: dim airports, airlines, aircraft
- **LAST: load fact tables into RDS** (database airline_dw):
  - fact_flight_performance
  - fact_delay_propagation
- RDS password is entered by the account owner in the terminal prompt only.
  Never in chat, never in a screenshot, never saved in project files.
- Do this RDS step ONLY after: raw uploads, IAM role check, 3 Glue jobs,
  Athena tables, SNS + EventBridge.
- Do not disturb the friend's existing citibike resources.
