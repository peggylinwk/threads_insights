# Threads Insights to BigQuery

Two Cloud Run functions that automatically back up **Threads** post performance and account/follower data into **BigQuery**, so social teams can monitor results in **Looker Studio** without manually exporting data.

The Threads API only exposes limited history, so storing the data daily in BigQuery also creates a long-term archive for trend analysis.

> Built with AI-assisted development (Claude, ChatGPT, Gemini). I designed the data model, reviewed and debugged the code, and ran it in production for a social media team.

## Architecture

```mermaid
flowchart LR
    S[Cloud Scheduler<br/>daily trigger] --> F1[Cloud Run function<br/>threads_post_insights]
    S --> F2[Cloud Run function<br/>threads_account_insights]
    F1 -->|Threads API| T[(Threads Graph API)]
    F2 -->|Threads API| T
    F1 --> BQ[(BigQuery)]
    F2 --> BQ
    BQ --> L[Looker Studio dashboard]
```

## What each function does

| Function | Entry point | Data collected | Write mode |
|---|---|---|---|
| `threads_post_insights/` | `threads_post_insights_to_bq` | Per post: views, likes, replies, reposts, quotes, shares, permalink, media type, topic tag | Merge with existing rows, dedupe by `thread_id` (latest wins) |
| `threads_account_insights/` | `threads_insights_to_bigquery` | Daily views; likes, replies, reposts, quotes, followers_count; follower demographics (country, city, age, gender) | Views: merge by `end_time`. Account metrics: append snapshot. Demographics: replace with latest snapshot |

### BigQuery tables

| Table | Source function |
|---|---|
| `TABLE_NAME` (env var, e.g. `threads_post_insights`) | post insights |
| `daily_view_insights` | account insights |
| `account_insights` | account insights |
| `follower_country_demographics` / `follower_city_demographics` / `follower_age_demographics` / `follower_gender_demographics` | account insights |

## Setup

1. **Threads API**: create a Meta app with Threads API access and generate a long-lived access token with insights permissions (e.g. `threads_basic`, `threads_manage_insights`). Long-lived tokens expire, so refresh them periodically.
2. **BigQuery**: create a dataset. The tables are created automatically on first run.
3. **Deploy** each function (replace placeholders with your own values):

```bash
gcloud run deploy threads-post-insights \
  --source ./threads_post_insights \
  --function threads_post_insights_to_bq \
  --base-image python312 \
  --region YOUR_REGION \
  --no-allow-unauthenticated \
  --set-env-vars PROJECT_ID=YOUR_PROJECT,DATASET_ID=YOUR_DATASET,TABLE_NAME=threads_post_insights,RETENTION_DAYS=30 \
  --set-secrets ACCESS_TOKEN=threads-access-token:latest
```

Repeat for `threads_account_insights/` with `--function threads_insights_to_bigquery` (it does not need `TABLE_NAME` or `RETENTION_DAYS`).

4. **Schedule**: create a Cloud Scheduler job that calls each function once a day, using a service account with the Cloud Run Invoker role.
5. **Dashboard**: connect Looker Studio to the BigQuery tables.

### Environment variables

See [`.env.example`](.env.example). Store `ACCESS_TOKEN` in **Secret Manager**, not in plain environment variables or source code.

## Security notes

- No credentials are stored in this repo. Everything is read from environment variables.
- Error messages are redacted so the access token does not leak into Cloud Logging (the Threads API pagination URL contains the token).
- The service account running the function needs BigQuery Data Editor and Job User roles on the target dataset/project.

## Known limitations and ideas for improvement

- Both sync functions read the whole table, merge in pandas, then `replace` it. This is simple and fine for small accounts, but it gets slower and costlier as data grows, and a failure mid-write could lose data. A better approach is writing to a staging table and using BigQuery `MERGE`.
- Follower demographics are overwritten each run, so there is no history. Appending with a snapshot date would allow trend analysis.
- Per-post insights are fetched one request at a time, which may hit rate limits for very active accounts.
- No automated tests yet.

## License

MIT
