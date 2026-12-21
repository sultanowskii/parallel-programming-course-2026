import argparse
import csv
import re
import subprocess
import sys
from pathlib import Path
from statistics import mean
from time import perf_counter

ROOT = Path(__file__).resolve().parent
RESULTS = ROOT / "results"
DATA = RESULTS / "measurements.csv"
PARTITIONS = (1, 2, 4, 8, 16)
TRAFFIC_P = 4


def run(level, partitions):
    command = [
        sys.executable, "harness.py",
        "--seed", "404",
        "--map-workers", "4",
        "--level", str(level),
        "--partitions", str(partitions),
        "--cmd", "./student-cpp/out/worker",
    ]

    start = perf_counter()
    output = subprocess.check_output(command, cwd=ROOT, text=True)
    elapsed = perf_counter() - start

    shuffle = re.search(r"shuffle=(\d+)", output)
    if not shuffle or "PASS" not in output:
        raise RuntimeError(output)

    return round(elapsed * 1000, 3), int(shuffle.group(1))


def measure():
    rows = []
    for trial in range(1, 4):
        for p in PARTITIONS:
            levels = (1, 2, 4) if p == TRAFFIC_P else (1, 2)
            for level in levels:
                ms, shuffle = run(level, p)
                rows.append((trial, p, level, ms, shuffle))
                print(f"Trial {trial}, P={p}, level {level}: {ms} ms, shuffle={shuffle}")

    RESULTS.mkdir(exist_ok=True)
    with DATA.open("w", newline="") as file:
        writer = csv.writer(file, lineterminator="\n")
        writer.writerow(("trial", "partitions", "level", "ms", "shuffle"))
        writer.writerows(rows)


def average(rows, p, level, metric):
    return mean(
        float(row[metric]) for row in rows
        if int(row["partitions"]) == p and int(row["level"]) == level
    )


def plot():
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    with DATA.open(newline="") as file:
        rows = list(csv.DictReader(file))

    colors = ("#24518C", "#00796B", "#C0591B")
    plt.rcParams.update({
        "figure.figsize": (8, 4.4),
        "figure.constrained_layout.use": True,
        "axes.spines.top": False,
        "axes.spines.right": False,
        "axes.axisbelow": True,
        "axes.titlepad": 15,
        "axes.titleweight": "bold",
        "savefig.dpi": 160,
    })

    fig, ax = plt.subplots()
    for level, label, marker in [(1, "без Combiner", "o"), (2, "с Combiner", "s")]:
        times = [average(rows, p, level, "ms") for p in PARTITIONS]
        ax.plot(
            PARTITIONS, times, color=colors[level - 1], marker=marker,
            linewidth=2, label=f"Уровень {level} · {label}",
        )
        for p, ms in zip(PARTITIONS, times):
            ax.annotate(f"{ms:.0f}", (p, ms), (0, 10), "data", "offset points", ha="center")

    ax.set_xscale("log", base=2)
    ax.set_xticks(PARTITIONS, labels=PARTITIONS)
    ax.set_ylim(0, ax.get_ylim()[1] * 1.12)
    ax.set(title="Время запуска стенда и обработки 50 000 заказов",
           xlabel="Число партиций P", ylabel="Среднее время, мс")
    ax.grid(axis="y", alpha=0.25)
    ax.legend(loc="center", frameon=False)
    fig.savefig(RESULTS / "scaling.png")
    plt.close(fig)

    fig, ax = plt.subplots()
    counts = [average(rows, TRAFFIC_P, level, "shuffle") for level in (1, 2, 4)]
    labels = ["Уровень 1\nбез Combiner", "Уровень 2\nс Combiner", "Уровень 4\nс повторами"]
    bars = ax.bar(labels, counts, color=colors, width=0.58)
    ax.bar_label(bars, labels=[f"{n:,.0f}".replace(",", " ") for n in counts], padding=5)
    ax.set_ylim(0, max(counts) * 1.13)
    ax.set(title=f"Записи в журнале shuffle при P = {TRAFFIC_P}", ylabel="Число записей")
    ax.grid(axis="y", alpha=0.25)
    fig.savefig(RESULTS / "shuffle.png")
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--measure", action="store_true", help="Повторить замеры перед построением")
    if parser.parse_args().measure:
        measure()
    plot()
