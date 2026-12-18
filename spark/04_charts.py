"""
04_charts.py - كل الرسومات من ملفات CSV (pandas + matplotlib، مش محتاج Spark)

0) رسومات Hive كلها مرة واحدة (بعد ما منار تشغّل collect_results.sh):
     python3 04_charts.py --hive ../hive/results --charts charts
1) رسومات Spark (بعد تشغيل 01 و02 و03):
     python3 04_charts.py --in output --charts charts
2) أي نتيجة CSV تانية (زي نتايج Hive من منار) كـ bar chart:
     python3 04_charts.py --bar ../hive/results/top_pickup_zones.csv --x zone --y trips \
         --title "Top 10 pickup zones" --names zone,trips --sep ,
   --names: لو الملف من غير header (زي INSERT OVERWRITE LOCAL DIRECTORY) اكتبي أسماء الأعمدة.
   --sep: الفاصل (Hive الافتراضي هو \\x01 لو مكتبتوش ROW FORMAT DELIMITED FIELDS TERMINATED BY ',').
"""
import argparse
import glob
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

BLUE, ORANGE, GRAY = "#257de0", "#f47230", "#666666"
DAYS = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]

plt.rcParams.update({
    "figure.figsize": (9, 5), "figure.dpi": 120, "savefig.bbox": "tight",
    "axes.spines.top": False, "axes.spines.right": False,
    "axes.edgecolor": "#bbbbbb", "axes.grid": True, "axes.grid.axis": "y",
    "grid.color": "#e6e6e6", "grid.linewidth": 0.8, "axes.axisbelow": True,
    "axes.titlesize": 14, "axes.titleweight": "bold", "axes.labelcolor": "#333333",
    "xtick.color": "#555555", "ytick.color": "#555555", "font.size": 11,
})


def save(fig, out, name):
    os.makedirs(out, exist_ok=True)
    path = os.path.join(out, name)
    fig.savefig(path)
    plt.close(fig)
    print(f"[chart] {path}")


def bar(ax, x, y, color=BLUE, labels=False, fmt="{:,.0f}"):
    bars = ax.bar(x, y, color=color, width=0.7)
    if labels:
        for b, v in zip(bars, y):
            ax.annotate(fmt.format(v), (b.get_x() + b.get_width() / 2, b.get_height()),
                        ha="center", va="bottom", fontsize=9, color="#333333",
                        xytext=(0, 2), textcoords="offset points")
    return bars


def thousands(ax):
    ax.yaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f"{v:,.0f}"))


def read(inp, name):
    path = os.path.join(inp, name)
    if not os.path.exists(path):  # نقبل اختلاف الحروف الكبيرة/الصغيرة (Q10 vs q10)
        hits = [f for f in glob.glob(os.path.join(inp, "*")) if os.path.basename(f).lower() == name.lower()]
        path = hits[0] if hits else path
    if not os.path.exists(path):
        print(f"[skip] {path} مش موجود (شغلي السكريبت اللي بيطلعه الأول)")
        return None
    return pd.read_csv(path)


def spark_charts(inp, out):
    d = read(inp, "trips_by_hour.csv")
    if d is not None:
        fig, ax = plt.subplots()
        bar(ax, d["pickup_hour"], d["trips"])
        ax.set(title="Trips by pickup hour", xlabel="Hour of day", ylabel="Trips", xticks=range(0, 24))
        thousands(ax)
        save(fig, out, "01_trips_by_hour.png")

    d = read(inp, "trips_by_dow.csv")
    if d is not None:
        fig, ax = plt.subplots()
        bar(ax, d["day_of_week"].map(lambda i: DAYS[i - 1]), d["trips"], labels=True)
        ax.set(title="Trips by day of week", ylabel="Trips")
        thousands(ax)
        save(fig, out, "02_trips_by_dow.png")

    d = read(inp, "trips_by_month.csv")
    if d is not None:
        fig, ax = plt.subplots()
        lbl = d["year"].astype(str) + "-" + d["month"].astype(str).str.zfill(2)
        bar(ax, lbl, d["trips"], labels=True)
        ax.set(title="Trips per month", ylabel="Trips")
        thousands(ax)
        save(fig, out, "03_trips_by_month.png")

    d = read(inp, "scatter_sample.csv")
    c = read(inp, "correlation.csv")
    if d is not None:
        fig, ax = plt.subplots()
        ax.scatter(d["trip_distance"], d["tip_pct"] * 100, s=4, alpha=0.25, color=BLUE, linewidths=0)
        ax.grid(axis="x", color="#e6e6e6")
        title = "Trip distance vs tip % (card payments, sample)"
        if c is not None:
            r = c.set_index("metric")["value"]
            title += f"\nPearson r = {r['pearson_distance_tip_pct']:.3f}, Spearman = {r['spearman_distance_tip_pct']:.3f}"
        ax.set(title=title, xlabel="Trip distance (miles)", ylabel="Tip (% of fare)", ylim=(0, 60))
        save(fig, out, "04_distance_vs_tip_scatter.png")

    d = read(inp, "tip_by_distance_bucket.csv")
    if d is not None:
        fig, ax = plt.subplots(figsize=(7, 5))
        bar(ax, d["distance_bucket"].str[2:], d["avg_tip_pct"], labels=True, fmt="{:.1f}%")
        ax.set(title="Average tip % by trip length (card payments)", ylabel="Avg tip (% of fare)")
        save(fig, out, "05_tip_by_trip_length.png")

    d = read(inp, "tip_by_hour.csv")
    if d is not None:
        fig, ax = plt.subplots()
        ax.plot(d["pickup_hour"], d["avg_tip_pct"], color=BLUE, linewidth=2, marker="o", markersize=5)
        ax.set(title="Average tip % by pickup hour (card payments)", xlabel="Hour of day",
               ylabel="Avg tip (% of fare)", xticks=range(0, 24))
        save(fig, out, "06_tip_by_hour.png")

    d = read(inp, "tip_heatmap_dow_hour.csv")
    if d is not None:
        grid = d.pivot(index="day_of_week", columns="pickup_hour", values="avg_tip_pct").sort_index()
        fig, ax = plt.subplots(figsize=(12, 4.5))
        im = ax.imshow(grid.values, cmap="Blues", aspect="auto")
        ax.set_yticks(range(len(grid.index)), [DAYS[i - 1] for i in grid.index])
        ax.set_xticks(range(len(grid.columns)), grid.columns)
        ax.grid(False)
        ax.set(title="Average tip % by day and hour (card payments)", xlabel="Hour of day")
        fig.colorbar(im, ax=ax, label="Avg tip %")
        save(fig, out, "07_tip_heatmap.png")

    d = read(inp, "model_metrics.csv")
    if d is not None:
        # RMSE و R2 مقياسين مختلفين -> رسمتين جنب بعض مش محور واحد
        fig, (a1, a2) = plt.subplots(1, 2, figsize=(11, 4.5))
        colors = [GRAY if "Baseline" in m else BLUE for m in d["model"]]
        bar(a1, d["model"], d["rmse"], color=colors, labels=True, fmt="{:.2f}")
        a1.set(title="RMSE (minutes, lower is better)")
        bar(a2, d["model"], d["r2"].clip(lower=0), color=colors, labels=True, fmt="{:.3f}")
        a2.set(title="R² (higher is better)", ylim=(0, 1.05))
        for a in (a1, a2):
            a.tick_params(axis="x", labelsize=9)
        fig.suptitle("Trip duration model: test-set results", fontweight="bold", y=1.03)
        save(fig, out, "08_model_metrics.png")

    d = read(inp, "feature_importance.csv")
    if d is not None:
        d = d.sort_values("importance")
        fig, ax = plt.subplots(figsize=(8, 4.5))
        ax.barh(d["feature"], d["importance"], color=BLUE, height=0.6)
        ax.grid(axis="y", visible=False)
        ax.grid(axis="x", color="#e6e6e6")
        ax.set(title="Random Forest feature importance", xlabel="Importance")
        save(fig, out, "09_feature_importance.png")

    d = read(inp, "rf_actual_vs_predicted.csv")
    if d is not None:
        fig, ax = plt.subplots(figsize=(6.5, 6))
        ax.scatter(d["actual"], d["predicted"], s=5, alpha=0.3, color=BLUE, linewidths=0)
        m = float(min(d["actual"].quantile(0.99), 120))
        ax.plot([0, m], [0, m], color=ORANGE, linewidth=2, label="perfect prediction")
        ax.set(xlim=(0, m), ylim=(0, m), title="Random Forest: actual vs predicted duration",
               xlabel="Actual (min)", ylabel="Predicted (min)")
        ax.grid(axis="x", color="#e6e6e6")
        ax.legend(frameon=False)
        save(fig, out, "10_actual_vs_predicted.png")


def hbar(ax, labels, values, fmt="{:,.0f}"):
    """bars أفقية مرتبة (الأكبر فوق) مع الرقم جنب كل bar."""
    labels, values = list(labels)[::-1], list(values)[::-1]
    bars = ax.barh(labels, values, color=BLUE, height=0.6)
    for b, v in zip(bars, values):
        ax.annotate(fmt.format(v), (b.get_width(), b.get_y() + b.get_height() / 2),
                    va="center", fontsize=9, color="#333333", xytext=(3, 0), textcoords="offset points")
    ax.grid(axis="y", visible=False)
    ax.grid(axis="x", color="#e6e6e6")


def grouped(ax, cats, series, names):
    """bars مجمعة لسلسلتين (أزرق + برتقالي) بنفس الوحدة."""
    import numpy as np
    x = np.arange(len(cats)); w = 0.38
    for i, (vals, name) in enumerate(zip(series, names)):
        ax.bar(x + (i - 0.5) * w, vals, width=w - 0.02, color=[BLUE, ORANGE][i], label=name)
    ax.set_xticks(x, cats)
    ax.legend(frameon=False, ncol=2, loc="upper center", bbox_to_anchor=(0.5, -0.08))


def hive_charts(inp, out):
    """رسومات نتايج Hive (منار) من hive/results/qN_*.csv (كلها بـ header)."""
    d = read(inp, "q1_top_pickup_zones.csv")
    if d is not None:
        fig, ax = plt.subplots(figsize=(9, 5.5))
        hbar(ax, d["zone"], d["trips"])
        ax.set(title="Top 10 pickup zones", xlabel="Trips")
        save(fig, out, "h01_top_pickup_zones.png")

    d = read(inp, "q2_top_dropoff_zones.csv")
    if d is not None:
        fig, ax = plt.subplots(figsize=(9, 5.5))
        hbar(ax, d["zone"], d["trips"])
        ax.set(title="Top 10 drop-off zones", xlabel="Trips")
        save(fig, out, "h02_top_dropoff_zones.png")

    d = read(inp, "q3_trips_by_hour.csv")
    if d is not None:
        d = d.sort_values("pickup_hour")
        fig, ax = plt.subplots()
        bar(ax, d["pickup_hour"], d["trips"])
        ax.set(title="Trips by pickup hour (Hive)", xlabel="Hour of day", ylabel="Trips", xticks=range(0, 24))
        thousands(ax)
        save(fig, out, "h03_trips_by_hour.png")

    d = read(inp, "q4_trips_by_day.csv")
    if d is not None:
        d = d.sort_values("day_of_week")
        fig, ax = plt.subplots()
        bar(ax, d["day_name"].astype(str).str[:3], d["trips"], labels=True)
        ax.set(title="Trips by day of week (Hive)", ylabel="Trips")
        thousands(ax)
        save(fig, out, "h04_trips_by_day.png")

    d = read(inp, "q5_fare_by_time_of_day.csv")
    if d is not None:
        fig, ax = plt.subplots(figsize=(8, 5))
        bar(ax, d["time_of_day"], d["avg_fare"], labels=True, fmt="${:.2f}")
        ax.set(title="Average fare by time of day", ylabel="Avg fare (USD)")
        save(fig, out, "h05_fare_by_time_of_day.png")

    d = read(inp, "q6_rush_hour.csv")
    if d is not None:
        # كل مقياس في رسمة لوحده (وحدات مختلفة)
        fig, axes = plt.subplots(1, 3, figsize=(13, 4.5))
        for ax, col, t, f in zip(axes, ["avg_fare", "avg_duration_min", "avg_speed_mph"],
                                 ["Avg fare (USD)", "Avg duration (min)", "Avg speed (mph)"],
                                 ["${:.2f}", "{:.1f}", "{:.1f}"]):
            bar(ax, d["period"].astype(str), d[col], labels=True, fmt=f)
            ax.set(title=t)
        fig.suptitle("Rush hour vs other times", fontweight="bold", y=1.03)
        save(fig, out, "h06_rush_hour.png")

    d = read(inp, "q7_airports.csv")
    if d is not None:
        piv = d.pivot_table(index="airport", columns="direction", values="trips", aggfunc="sum").fillna(0)
        fig, ax = plt.subplots()
        grouped(ax, piv.index, [piv[c] for c in piv.columns[:2]], list(piv.columns[:2]))
        ax.set(title="Airport trips by direction", ylabel="Trips")
        thousands(ax)
        save(fig, out, "h07_airport_trips.png")
        piv = d.pivot_table(index="airport", columns="direction", values="avg_fare").fillna(0)
        fig, ax = plt.subplots()
        grouped(ax, piv.index, [piv[c] for c in piv.columns[:2]], list(piv.columns[:2]))
        ax.set(title="Average airport fare by direction", ylabel="Avg fare (USD)")
        save(fig, out, "h07_airport_fare.png")

    d = read(inp, "q8_monthly.csv")
    if d is not None:
        d = d.sort_values(["year", "month"])
        lbl = d["year"].astype(str) + "-" + d["month"].astype(str).str.zfill(2)
        fig, (a1, a2) = plt.subplots(1, 2, figsize=(12, 4.5))
        bar(a1, lbl, d["trips"], labels=True, fmt="{:,.0f}")
        a1.set(title="Trips per month"); thousands(a1)
        bar(a2, lbl, d["revenue"] / 1e6, labels=True, fmt="${:.1f}M")
        a2.set(title="Revenue per month (USD millions)")
        for a in (a1, a2):
            plt.setp(a.get_xticklabels(), rotation=30, ha="right")
        save(fig, out, "h08_monthly.png")

    d = read(inp, "q9_top_routes.csv")
    if d is not None:
        fig, ax = plt.subplots(figsize=(10, 5.5))
        hbar(ax, d["pickup_zone"] + "  →  " + d["dropoff_zone"], d["trips"])
        ax.set(title="Top 10 routes (pickup → drop-off)", xlabel="Trips")
        save(fig, out, "h09_top_routes.png")

    d = read(inp, "q10_borough_weekend.csv")
    if d is not None:
        d = d.sort_values("weekday_trips", ascending=False)
        fig, ax = plt.subplots(figsize=(10, 5))
        grouped(ax, d["borough"], [d["weekday_trips"], d["weekend_trips"]], ["Weekday", "Weekend"])
        ax.set(title="Trips by pickup borough: weekday vs weekend", ylabel="Trips")
        thousands(ax)
        save(fig, out, "h10_borough_weekend.png")


def generic_bar(a):
    names = a.names.split(",") if a.names else None
    sep = "\x01" if a.sep == "\\x01" else a.sep
    d = pd.read_csv(a.bar, sep=sep, header=None if names else "infer", names=names)
    d = d.head(a.top)
    fig, ax = plt.subplots(figsize=(10, 5))
    if a.horizontal:
        d = d.iloc[::-1]
        ax.barh(d[a.x].astype(str), d[a.y], color=BLUE, height=0.6)
        ax.grid(axis="y", visible=False)
        ax.grid(axis="x", color="#e6e6e6")
        ax.set(xlabel=a.y)
    else:
        bar(ax, d[a.x].astype(str), d[a.y], labels=len(d) <= 12)
        ax.set(ylabel=a.y)
        plt.setp(ax.get_xticklabels(), rotation=30, ha="right")
    ax.set(title=a.title or os.path.basename(a.bar))
    name = os.path.splitext(os.path.basename(a.bar))[0] + ".png"
    save(fig, a.charts, name)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--in", dest="inp", default="output")
    p.add_argument("--charts", default="charts")
    p.add_argument("--hive", help="فولدر نتايج Hive (hive/results) يرسم الـ 10 أسئلة كلهم")
    p.add_argument("--bar", help="CSV file لرسم bar chart عام (نتايج Hive)")
    p.add_argument("--x"); p.add_argument("--y"); p.add_argument("--title")
    p.add_argument("--names", help="أسماء الأعمدة لو الملف من غير header، مفصولة بـ ,")
    p.add_argument("--sep", default=",")
    p.add_argument("--top", type=int, default=24)
    p.add_argument("--horizontal", action="store_true", help="bars أفقية (أحسن لأسماء المناطق الطويلة)")
    a = p.parse_args()
    if a.hive:
        hive_charts(a.hive, a.charts)
    elif a.bar:
        generic_bar(a)
    else:
        spark_charts(a.inp, a.charts)
