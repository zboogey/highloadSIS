import csv
import json
import os
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt


def num(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def seconds(v):
    v = str(v)
    if v.endswith("ms"):
        return float(v[:-2]) / 1000
    if v.endswith("m"):
        return float(v[:-1]) * 60
    if v.endswith("s"):
        return float(v[:-1])
    return float(v)


def phases(ax, stages):
    start = 0.0
    for i, name in enumerate(["warm", "ramp", "hold", "down"]):
        if name not in stages:
            continue
        end = start + seconds(stages[name])
        for a in ax:
            a.axvspan(start, end, color="grey", alpha=0.08 if i % 2 == 0 else 0.0, lw=0)
        ax[0].text((start + end) / 2, 1.02, name, transform=ax[0].get_xaxis_transform(), ha="center", fontsize=9, color="grey")
        start = end


def main(out):
    rows = list(csv.DictReader(open(os.path.join(out, "timeline.csv"))))
    t = [num(r["t_s"]) for r in rows]

    def col(name):
        return [num(r.get(name)) for r in rows]

    fig, ax = plt.subplots(3, 1, figsize=(11, 10), sharex=True)
    ax[0].step(t, col("api_replicas"), where="post", label="api pods")
    ax[0].step(t, col("worker_replicas"), where="post", label="worker pods")
    ax[0].set_ylabel("replicas")
    a0 = ax[0].twinx()
    a0.plot(t, col("api_cpu_pct"), color="tab:red", alpha=0.5, label="api CPU % of request")
    a0.axhline(60, color="tab:red", linestyle=":", alpha=0.5)
    a0.set_ylabel("api CPU % (HPA target 60)")
    h0, l0 = ax[0].get_legend_handles_labels()
    h1, l1 = a0.get_legend_handles_labels()
    ax[0].legend(h0 + h1, l0 + l1, loc="upper left")
    ax[0].set_title("HPA: replicas and CPU", pad=16)

    for name in ["cpu_api_m", "cpu_worker_m", "cpu_postgres_m", "cpu_replica_m", "cpu_pgbouncer_m", "cpu_redis_m", "cpu_kafka_m"]:
        ax[1].plot(t, col(name), label=name.replace("cpu_", "").replace("_m", ""))
    ax[1].set_ylabel("CPU, millicores (sum of pods)")
    ax[1].legend(loc="upper left", ncol=4)
    ax[1].set_title("Where the CPU goes")

    ax[2].plot(t, col("kafka_lag"), label="kafka consumer lag (msgs)")
    ax[2].plot(t, col("outbox_backlog"), label="outbox backlog (rows)")
    ax[2].set_ylabel("messages")
    a2 = ax[2].twinx()
    a2.plot(t, col("e2e_lag_p95_ms"), color="tab:purple", alpha=0.6, label="upload -> READY p95, ms")
    a2.set_ylabel("ms")
    h0, l0 = ax[2].get_legend_handles_labels()
    h1, l1 = a2.get_legend_handles_labels()
    ax[2].legend(h0 + h1, l0 + l1, loc="upper left")
    ax[2].set_xlabel("seconds since start")
    ax[2].set_title("Async pipeline")

    summary = os.path.join(out, "k6_summary.json")
    if os.path.exists(summary):
        try:
            s = json.load(open(summary))
            phases(ax, s.get("stages", {}))
            fig.suptitle(
                f"k6: hold at {s.get('rate_target')} it/s, {s['http_reqs']['count']} requests "
                f"(avg {s['http_reqs']['rate']:.0f} req/s over the whole profile), "
                f"{s['dropped_iterations']['count']} dropped iterations"
            )
        except (ValueError, KeyError):
            pass
    fig.tight_layout()
    fig.savefig(os.path.join(out, "timeline.png"), dpi=120)


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "results/sis4")
