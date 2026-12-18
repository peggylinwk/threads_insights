# -*- coding: utf-8 -*-
"""
Threads post-level insights -> BigQuery
Cloud Run function entry point: threads_post_insights_to_bq

Fetches recent Threads posts (within RETENTION_DAYS), pulls per-post
performance metrics, and merges them into a BigQuery table (deduplicated
by thread_id, newest values win).
"""

import os
from datetime import datetime, timedelta, timezone

import pandas as pd
import pandas_gbq
import requests

REQUEST_TIMEOUT = 30  # seconds


def redact(message, token):
    """Remove the access token from any text before it is logged."""
    return str(message).replace(token, "***") if token else str(message)


def fetch_post_details_and_insights(thread_id, post_text, thread_dt, access_token):
    """抓取單篇貼文的詳細資訊與成效數據"""
    detail_url = f"https://graph.threads.net/v1.0/{thread_id}"
    detail_params = {
        "fields": "permalink,timestamp,media_type,media_url,thumbnail_url,topic_tag",
        "access_token": access_token,
    }

    # 欄位名稱採小寫底線，符合 BigQuery 慣例
    row = {
        "thread_id": str(thread_id),
        "post_text": post_text,
        "published_time": thread_dt.replace(tzinfo=None),
        "post_url": "", "media_type": "", "media_url": "",
        "thumbnail_url": "", "topic_tag": "",
        "views": 0, "likes": 0, "replies": 0,
        "reposts": 0, "quotes": 0, "shares": 0,
        "updated_at": datetime.now(),
    }

    try:
        detail_res = requests.get(detail_url, params=detail_params, timeout=REQUEST_TIMEOUT)
        if detail_res.status_code == 200:
            d = detail_res.json()
            row.update({
                "post_url": d.get("permalink", ""),
                "media_type": d.get("media_type", ""),
                "media_url": d.get("media_url", ""),
                "thumbnail_url": d.get("thumbnail_url", ""),
                "topic_tag": str(d.get("topic_tag", "")),
            })

        insights_url = f"https://graph.threads.net/v1.0/{thread_id}/insights"
        insights_params = {
            "metric": "views,likes,replies,reposts,quotes,shares",
            "access_token": access_token,
        }
        ins_res = requests.get(insights_url, params=insights_params, timeout=REQUEST_TIMEOUT)
        if ins_res.status_code == 200:
            for metric in ins_res.json().get("data", []):
                name = metric.get("name")
                val = metric.get("values", [{}])[0].get("value", 0)
                if name in row:
                    row[name] = val
    except Exception as e:
        print(f"抓取 Thread ID {thread_id} 數據失敗: {redact(e, access_token)}")

    return row


def sync_post_insights_to_bq(new_df, project_id, dataset_id, table_name):
    """合併新舊資料、以 thread_id 去重（保留最新），再寫回 BigQuery"""
    full_table_id = f"{project_id}.{dataset_id}.{table_name}"

    # 確保欄位名稱一致性 (強制轉小寫)
    new_df.columns = [c.lower() for c in new_df.columns]

    try:
        # 1. 讀取舊資料
        query = f"SELECT * FROM `{full_table_id}`"
        existing_df = pandas_gbq.read_gbq(query, project_id=project_id)
        existing_df.columns = [c.lower() for c in existing_df.columns]

        # 2. 合併（新資料放前面）
        combined_df = pd.concat([new_df, existing_df], ignore_index=True)

        # 3. 去重：同一篇貼文保留最新一筆
        combined_df = combined_df.drop_duplicates(subset=["thread_id"], keep="first")

    except Exception as e:
        print(f"讀取舊表失敗或表不存在，將建立新表: {e}")
        combined_df = new_df

    # 4. 寫回 BigQuery
    pandas_gbq.to_gbq(
        combined_df,
        full_table_id,
        project_id=project_id,
        if_exists="replace",
        progress_bar=False,
    )
    print(f"數據成功同步至 {table_name}。")


# --- Cloud Run / Cloud Function 入口 ---
def threads_post_insights_to_bq(request):
    PROJECT_ID = os.environ.get("PROJECT_ID")
    DATASET_ID = os.environ.get("DATASET_ID")
    ACCESS_TOKEN = os.environ.get("ACCESS_TOKEN")
    TABLE_NAME = os.environ.get("TABLE_NAME")
    RETENTION_DAYS = int(os.environ.get("RETENTION_DAYS", "30"))

    if not all([PROJECT_ID, DATASET_ID, ACCESS_TOKEN, TABLE_NAME]):
        error_msg = ("Error: Missing environment variables "
                     "(PROJECT_ID, DATASET_ID, ACCESS_TOKEN, or TABLE_NAME).")
        print(error_msg)
        return error_msg, 500

    cutoff_date = datetime.now(timezone.utc) - timedelta(days=RETENTION_DAYS)
    next_page = (
        "https://graph.threads.net/v1.0/me/threads"
        f"?fields=id,text,timestamp&access_token={ACCESS_TOKEN}"
    )

    new_rows = []
    keep_fetching = True

    try:
        while next_page and keep_fetching:
            res = requests.get(next_page, timeout=REQUEST_TIMEOUT)
            res.raise_for_status()
            data = res.json()

            for thread in data.get("data", []):
                t_stamp = thread.get("timestamp", "")
                if t_stamp:
                    thread_dt = datetime.strptime(t_stamp, "%Y-%m-%dT%H:%M:%S%z")
                    # 超過保留天數就停止抓取
                    if thread_dt < cutoff_date:
                        keep_fetching = False
                        break

                    new_rows.append(fetch_post_details_and_insights(
                        thread.get("id"),
                        thread.get("text", ""),
                        thread_dt,
                        ACCESS_TOKEN,
                    ))

            next_page = data.get("paging", {}).get("next", "")

        if new_rows:
            df_new = pd.DataFrame(new_rows)
            sync_post_insights_to_bq(df_new, PROJECT_ID, DATASET_ID, TABLE_NAME)
            return f"Successfully processed {len(new_rows)} posts.", 200

        return "No new posts to update.", 200

    except Exception as e:
        msg = redact(e, ACCESS_TOKEN)  # 錯誤訊息可能含帶 token 的 URL
        print(f"Runtime error: {msg}")
        return f"Error: {msg}", 500
