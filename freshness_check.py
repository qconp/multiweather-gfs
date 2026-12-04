#!/usr/bin/env python3
"""R2 の各モデルの「いつの回か」（*_meta.json の cycle）を見て、更新が止まったモデルを 1 件の issue で知らせる。

Why (2026-12-05): DWD が配布の置き場所を変え、ICON 3 本が 12-04 から全失敗した。各更新ジョブが落ちるたびに
失敗メールが来て 1 日十数通になり、一時的な失敗と本当の故障の見分けがつかなかった。そこで
  - 各更新ジョブは失敗してもメールを出さない（ワークフローの continue-on-error）
  - ここが 3 時間ごとに古さを確かめ、1 回分以上更新が止まったモデルがあれば issue を 1 件開く（＝メール 1 通）
    すでに開いていれば本文を書き換えるだけ（メールは増えない）。全部戻ったら閉じる（＝「復旧」の 1 通）。
issue には各モデルの最後の失敗の要点（エラー行）を載せ、開いた時点で何が起きたか分かるようにする。

WARN_H は「通常の最大の古さ（更新の間隔＋公開待ち）を 1 回分超えた」あたり、かつ Worker が列を捨てる
時間（multi_weather_api/src/index.ts の maxAgeHours）より前に気づける値にしてある。
"""
import json
import os
import subprocess
import sys
from datetime import datetime, timezone

import boto3

BUCKET = os.environ.get("R2_BUCKET", "multiweather-gfs")
LABEL = "stale-data"

# meta, 表示名, ワークフローのファイル, 知らせる古さ(h), Worker が捨てる古さ(h)
MODELS = [
    ("gfs_meta.json", "GFS", "gfs-update.yml", 20, 30),
    ("ecmwf_meta.json", "ECMWF IFS", "ecmwf-update.yml", 28, 36),
    ("aifs_meta.json", "ECMWF AIFS", "aifs-update.yml", 24, 36),
    ("gdps_meta.json", "GDPS", "gdps-update.yml", 24, 30),
    ("icon_meta.json", "ICON-EU", "icon-update.yml", 20, 30),
    ("icond2_meta.json", "ICON-D2", "icon-d2-update.yml", 9, 12),
    ("icong_meta.json", "ICON global", "icon-global-update.yml", 20, 30),
    ("icon2i_meta.json", "ICON-2I", "icon2i-update.yml", 17, 18),
    ("arome_meta.json", "AROME", "arome-update.yml", 13, 15),
    ("hrrr_meta.json", "HRRR", "hrrr-update.yml", 12, 15),
]


def gh(*args: str) -> str:
    return subprocess.run(["gh", *args], check=True, capture_output=True, text=True).stdout


def last_error(workflow: str) -> str:
    """そのワークフローの最新の実行で、更新の段が出したエラー行（continue-on-error なので run 自体は成功扱い）。"""
    try:
        run = json.loads(gh("run", "list", "--workflow", workflow, "--status", "completed", "--limit", "1", "--json", "databaseId,createdAt,url"))[0]
        log = gh("run", "view", str(run["databaseId"]), "--log")
    except Exception as e:
        return f"(ログを読めない: {e})"
    lines = [l.split("\t", 2)[-1] for l in log.splitlines()]
    hits = [l for l in lines if "ERROR" in l or "Error" in l or "Traceback" in l or "##[error]" in l]
    hits = [h[h.find("Z ") + 2:] if "Z " in h[:40] else h for h in hits][-4:]
    return f"最新の実行 {run['createdAt']} {run['url']}\n" + ("\n".join(f"    {h}" for h in hits) or "    (エラー行なし)")


def main() -> int:
    s3 = boto3.client(
        "s3",
        endpoint_url=f"https://{os.environ['R2_ACCOUNT_ID']}.r2.cloudflarestorage.com",
        aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"],
        region_name="auto",
    )
    now = datetime.now(timezone.utc)
    # 試験用: 手動実行で FORCE_STALE=ICON-D2 のように渡すと、そのモデルを止まっている扱いにする（2026-12-05）
    force = {x.strip() for x in os.environ.get("FORCE_STALE", "").split(",") if x.strip()}
    stale, rows = [], []
    for meta, name, wf, warn_h, drop_h in MODELS:
        try:
            m = json.loads(s3.get_object(Bucket=BUCKET, Key=meta)["Body"].read())
            cyc = datetime.strptime(m["cycle"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
            age = (now - cyc).total_seconds() / 3600
        except Exception as e:
            age, cyc = float("inf"), None
            print(f"{name}: meta を読めない ({e})")
        if name in force:
            age = max(age, warn_h + 0.5)
        state = "OK" if age <= warn_h else ("アプリから消えている" if age > drop_h else "更新が止まっている")
        rows.append(f"| {name} | {cyc:%Y-%m-%d %HZ} | {age:.0f} h | {warn_h} h / {drop_h} h | {state} |" if cyc
                    else f"| {name} | 読めない | - | {warn_h} h / {drop_h} h | {state} |")
        print(rows[-1])
        if age > warn_h:
            stale.append((name, wf))

    issues = json.loads(gh("issue", "list", "--label", LABEL, "--state", "open", "--json", "number"))
    if not stale:
        for i in issues:
            gh("issue", "close", str(i["number"]), "--comment", "全モデルの更新が戻りました（自動確認）。\n\n| モデル | 回 | 古さ | 知らせる/捨てる | 状態 |\n|---|---|---|---|---|\n" + "\n".join(rows))
        print("all fresh")
        return 0

    body = (f"確認時刻 {now:%Y-%m-%d %H:%M}Z。更新が 1 回分以上止まっているモデルがあります。\n"
            "全部戻ったらこの issue は自動で閉じます。\n\n"
            "| モデル | 回 | 古さ | 知らせる/捨てる | 状態 |\n|---|---|---|---|---|\n" + "\n".join(rows) + "\n\n"
            "## 止まっているモデルの最後の実行\n\n"
            + "\n\n".join(f"**{n}** ({wf})\n```\n{last_error(wf)}\n```" for n, wf in stale))
    title = "天気データの更新が止まっています: " + ", ".join(n for n, _ in stale)
    if issues:
        # 開いている issue を書き換えるだけ（通知メールは増やさない）
        gh("issue", "edit", str(issues[0]["number"]), "--title", title, "--body", body)
    else:
        try:
            gh("label", "create", LABEL, "--color", "d93f0b", "--description", "freshness_check.py が開閉する")
        except subprocess.CalledProcessError:
            pass  # 既にある
        gh("issue", "create", "--title", title, "--body", body, "--label", LABEL)
    print(title)
    return 0


if __name__ == "__main__":
    sys.exit(main())
