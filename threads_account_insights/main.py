# -*- coding: utf-8 -*-
"""
Threads account-level insights -> BigQuery
Cloud Run function entry point: threads_insights_to_bigquery

Pulls account metrics (daily views, likes, replies, reposts, quotes,
followers_count) and follower demographics (country, city, age, gender)
from the Threads API and writes them to BigQuery.
"""

import os
from datetime import datetime, timedelta

import pandas as pd
import pandas_gbq
import requests

RETENTION_DAYS = 365
REQUEST_TIMEOUT = 30  # seconds


def redact(message, token):
    """Remove the access token from any text before it is logged."""
    return str(message).replace(token, "***") if token else str(message)


def get_user_id(access_token):
    url = "https://graph.threads.net/v1.0/me"
    res = requests.get(url, params={"access_token": access_token}, timeout=REQUEST_TIMEOUT)
    res.raise_for_status()
    return res.json()["id"]


def fetch_metrics(user_id, metrics, access_token):
    url = f"https://graph.threads.net/v1.0/{user_id}/threads_insights"

    # 動態計算起始時間
    start_date = datetime.now() - timedelta(days=RETENTION_DAYS)
    since_timestamp = int(start_date.timestamp())

    params = {
        "metric": ",".join(metrics),
        "since": str(since_timestamp),
        "access_token": access_token,
    }
    response = requests.get(url, params=params, timeout=REQUEST_TIMEOUT)
    response.raise_for_status()
    data = response.json()

    records = []
    for metric in data.get("data", []):
        name = metric.get("name")
        period = metric.get("period")
        values = metric.get("values", [])
        total_value = metric.get("total_value", {"value": 0})
        if isinstance(total_value, dict):
            total_value = total_value.get("value", 0)
        else:
            total_value = 0
        if not values:
            end_time_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            values = [{"value": total_value, "end_time": end_time_str}]
        for v in values:
            end_time_raw = v.get("end_time", "")
            formatted_end_time = None
            if end_time_raw:
                try:
                    dt_object = datetime.fromisoformat(end_time_raw.replace("Z", "+00:00"))
                    formatted_end_time = dt_object.strftime("%Y-%m-%d %H:%M:%S")
                except ValueError:
                    formatted_end_time = f"{end_time_raw} 00:00:00"
            records.append({
                "name": name,
                "period": period,
                "value": v["value"],
                "end_time": formatted_end_time,
            })

    df = pd.DataFrame(records)
    if "end_time" in df.columns:
        df["end_time"] = pd.to_datetime(df["end_time"], errors="coerce")
    return df


def fetch_account_metrics_row(user_id, access_token):
    metrics = ["likes", "replies", "reposts", "quotes", "followers_count"]
    df = fetch_metrics(user_id, metrics, access_token)
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    if df.empty or "name" not in df.columns or "value" not in df.columns:
        print("無法從 API 取得 account metrics 資料")
        return pd.DataFrame()

    df_clean = df[["name", "value"]].drop_duplicates(subset="name")
    row_df = df_clean.set_index("name").T
    row_df["timestamp"] = timestamp

    for metric in metrics:
        if metric not in row_df.columns:
            row_df[metric] = None
    row_df = row_df[metrics + ["timestamp"]]

    row_df["timestamp"] = pd.to_datetime(row_df["timestamp"])
    return row_df


def fetch_demographics(user_id, breakdown, access_token):
    url = f"https://graph.threads.net/v1.0/{user_id}/threads_insights"
    params = {
        "metric": "follower_demographics",
        "breakdown": breakdown,
        "access_token": access_token,
    }
    response = requests.get(url, params=params, timeout=REQUEST_TIMEOUT)
    response.raise_for_status()
    data = response.json()

    records = []
    try:
        results = data["data"][0]["total_value"]["breakdowns"][0]["results"]
        for r in results:
            records.append({breakdown: r["dimension_values"][0], "value": r["value"]})
    except Exception as e:
        print(f"Error parsing {breakdown}: {e}")
    return pd.DataFrame(records)


def sync_daily_view_to_bq(new_df, table_name, project_id, dataset_id):
    """讀取 BigQuery 既有資料，合併後依 end_time 去重（保留最新），全量寫回"""
    full_table_id = f"{project_id}.{dataset_id}.{table_name}"

    try:
        # 1. 讀取現有資料
        query = f"SELECT * FROM `{full_table_id}`"
        existing_df = pandas_gbq.read_gbq(query, project_id=project_id)
        print(f"成功讀取舊資料，共 {len(existing_df)} 筆。")

        # 2. 合併新舊資料
        combined_df = pd.concat([existing_df, new_df], ignore_index=True)

        # 3. 依 end_time 去重，保留最後一筆（即新資料）
        combined_df = combined_df.drop_duplicates(subset=["end_time"], keep="last")
        combined_df = combined_df.sort_values(by="end_time")

        # 4. 全量覆蓋寫回
        pandas_gbq.to_gbq(combined_df, full_table_id,
                          project_id=project_id, if_exists="replace")
        print(f"Daily View 已完成合併去重並覆蓋寫入，最終筆數：{len(combined_df)}")

    except Exception:
        # 表格不存在（第一次執行）時直接寫入
        print("無法讀取舊表（可能是第一次建立），直接寫入新資料。")
        pandas_gbq.to_gbq(new_df, full_table_id,
                          project_id=project_id, if_exists="replace")


def upload_df_to_bigquery(dataframe, table_name, project_id, dataset_id, if_exists="append"):
    full_table_id = f"{project_id}.{dataset_id}.{table_name}"
    print(f"嘗試將資料寫入 BigQuery 表格: {full_table_id}...")
    try:
        pandas_gbq.to_gbq(
            dataframe,
            destination_table=full_table_id,
            project_id=project_id,
            if_exists=if_exists,
        )
        print(f"資料成功寫入表格: {full_table_id}")
    except Exception as e:
        print(f"寫入 BigQuery 發生錯誤 ({full_table_id}): {e}")


# --- Cloud Run / Cloud Function 入口 ---
def threads_insights_to_bigquery(request):
    PROJECT_ID = os.environ.get("PROJECT_ID")
    DATASET_ID = os.environ.get("DATASET_ID")
    ACCESS_TOKEN = os.environ.get("ACCESS_TOKEN")

    if not all([PROJECT_ID, DATASET_ID, ACCESS_TOKEN]):
        print("錯誤：請設定 PROJECT_ID, DATASET_ID 和 ACCESS_TOKEN 環境變數。")
        return "Error: Missing environment variables.", 500

    print("開始執行 Threads Insights 數據抓取與上傳...")

    try:
        user_id = get_user_id(ACCESS_TOKEN)

        df_views = fetch_metrics(user_id, ["views"], ACCESS_TOKEN)
        account_metrics_row = fetch_account_metrics_row(user_id, ACCESS_TOKEN)
        df_country = fetch_demographics(user_id, "country", ACCESS_TOKEN)
        df_city = fetch_demographics(user_id, "city", ACCESS_TOKEN)
        df_age = fetch_demographics(user_id, "age", ACCESS_TOKEN)
        df_gender = fetch_demographics(user_id, "gender", ACCESS_TOKEN)

        TABLE_VIEWS = "daily_view_insights"
        TABLE_ACCOUNT_METRICS = "account_insights"
        TABLE_COUNTRY = "follower_country_demographics"
        TABLE_CITY = "follower_city_demographics"
        TABLE_AGE = "follower_age_demographics"
        TABLE_GENDER = "follower_gender_demographics"

        # 1. 每日觀看數：合併去重，保留歷史
        if not df_views.empty:
            sync_daily_view_to_bq(df_views, TABLE_VIEWS, PROJECT_ID, DATASET_ID)

        # 2. 帳號指標：每次執行追加一列快照
        if not account_metrics_row.empty:
            upload_df_to_bigquery(account_metrics_row, TABLE_ACCOUNT_METRICS,
                                  PROJECT_ID, DATASET_ID, if_exists="append")

        # 3. 粉絲輪廓：目前僅有當下快照，全量替換
        for df, name in [(df_country, TABLE_COUNTRY), (df_city, TABLE_CITY),
                         (df_age, TABLE_AGE), (df_gender, TABLE_GENDER)]:
            if not df.empty:
                upload_df_to_bigquery(df, name, PROJECT_ID, DATASET_ID, if_exists="replace")

        print("\n所有 Threads 數據已成功上傳至 Google BigQuery。")
        return "Success!", 200

    except Exception as e:
        msg = redact(e, ACCESS_TOKEN)  # 錯誤訊息可能含帶 token 的 URL
        print(f"發生錯誤：{msg}")
        return f"Error: {msg}", 500
