import argparse
import csv
import json
from collections import defaultdict
from pathlib import Path
from statistics import median


COLORS = ["#2563eb", "#d97706", "#0f766e", "#7c3aed"]
NAMES = {"seq": "Последовательно", "static": "Статические блоки", "dynamic": "Пул задач"}


def read_csv(path):
    with path.open(encoding="utf-8", newline="") as source:
        return list(csv.DictReader(source))


def stage1_times(rows, series=None):
    samples = defaultdict(list)
    seen = set()
    for row in rows:
        if series and row.get("series") and row["series"] not in series:
            continue
        key = (int(row["query"].lstrip("Q")), row["mode"], int(row["threads"]), int(row["grain"]))
        run = (row.get("series", ""), key, row["repeat"])
        if run in seen:
            continue
        seen.add(run)
        samples[key].append(float(row["ms"]))
    return {key: median(values) for key, values in samples.items()}


def stage2_groups(rows):
    groups = defaultdict(list)
    for row in rows:
        pool = int(row["pool"]) if row.get("pool") else 0
        groups[(row["impl"], pool)].append(row)
    for values in groups.values():
        values.sort(key=lambda row: float(row["rate"]))
    return dict(sorted(groups.items(), key=lambda item: (item[0][0] != "blocking", item[0])))


def group_name(key):
    return "Корутины Asio" if key[0] == "async" else f"Пул {key[1]} потоков"


def holds(row):
    return row["holds"].lower() in ("true", "1", "holds")


def number(value):
    if abs(value) >= 1000:
        return f"{value:,.0f}".replace(",", " ")
    return f"{value:.2f}".rstrip("0").rstrip(".")


def pyplot():
    import os
    os.environ.setdefault("MPLCONFIGDIR", str(Path(__file__).resolve().parent / "local/runs/matplotlib"))
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    plt.rcParams.update({
        "font.family": "DejaVu Sans",
        "font.size": 10,
        "axes.titlesize": 14,
        "axes.labelsize": 11,
        "axes.spines.top": False,
        "axes.spines.right": False,
        "axes.edgecolor": "#9ca3af",
        "axes.labelcolor": "#1f2937",
        "text.color": "#1f2937",
        "xtick.color": "#374151",
        "ytick.color": "#374151",
        "grid.color": "#e5e7eb",
        "svg.fonttype": "path",
        "svg.hashsalt": "lab3",
    })
    return plt


def line_chart(path, title, xlabel, ylabel, series, log_x=False, threshold=None, y_min=0):
    plt = pyplot()
    figure, axes = plt.subplots(figsize=(9.2, 5.6), layout="constrained")
    xs = sorted({point[0] for item in series for point in item[1]})
    ys = [point[1] for item in series for point in item[1]]
    if not xs or not ys:
        plt.close(figure)
        raise ValueError(f"Нет данных для {path.name}")
    if threshold:
        ys.append(threshold[0])
    high_y = max(ys) * 1.07 if max(ys) > y_min else y_min + 1
    if high_y > 100 and ylabel.endswith("%"):
        high_y = 101
    axes.set(title=title, xlabel=xlabel, ylabel=ylabel, ylim=(y_min, high_y))
    axes.grid(axis="y")
    axes.set_axisbelow(True)
    if log_x:
        axes.set_xscale("log", base=2)
    axes.set_xticks(xs, [number(value) for value in xs])
    for index, (label, points, dashed) in enumerate(series):
        color = "#9ca3af" if dashed else COLORS[index % len(COLORS)]
        points = sorted(points)
        axes.plot([point[0] for point in points], [point[1] for point in points],
                  color=color, linewidth=1.8, linestyle="--" if dashed else "-", label=label)
        if not dashed:
            passed = [point for point in points if len(point) < 3 or not point[2]]
            failed = [point for point in points if len(point) > 2 and point[2]]
            axes.scatter([point[0] for point in passed], [point[1] for point in passed],
                         color=color, marker="o", s=26, zorder=3)
            axes.scatter([point[0] for point in failed], [point[1] for point in failed],
                         color=color, marker="x", s=65, linewidths=2, zorder=3)
    if threshold:
        axes.axhline(threshold[0], color="#dc2626", linestyle="--", linewidth=1)
        axes.annotate(threshold[1], xy=(1, threshold[0]), xycoords=("axes fraction", "data"),
                      xytext=(-4, 6), textcoords="offset points", ha="right", color="#b91c1c", fontsize=9)
    axes.legend(loc="upper center", bbox_to_anchor=(0.5, -0.17),
                ncol=min(3, len(series)), frameon=False, fontsize=9)
    figure.savefig(path, format="svg", metadata={"Date": None})
    plt.close(figure)


def balance_data(rows, cpu_count):
    candidates = [row for row in rows if int(row["query"].lstrip("Q")) == 1 and int(row["threads"]) == cpu_count
                  and row["mode"] != "seq" and row.get("series", "balance") == "balance"]
    if not candidates:
        candidates = [row for row in rows if int(row["query"].lstrip("Q")) == 1 and int(row["threads"]) == cpu_count
                      and row["mode"] != "seq" and row.get("series", "threads") == "threads"]
    times = stage1_times(candidates)
    if not times:
        raise ValueError("Нет замеров загрузки потоков для Q1")
    fastest = min(times, key=times.get)
    static = min((key for key in times if key[1] == "static"), key=times.get)
    panels = []
    for key in (static, fastest):
        selected = [row for row in candidates if (int(row["query"].lstrip("Q")), row["mode"], int(row["threads"]), int(row["grain"])) == key]
        repetitions = {}
        for row in selected:
            repetitions[row["repeat"]] = float(row["ms"])
        representative = min(repetitions, key=lambda run: abs(repetitions[run] - times[key]))
        workers = sorted((int(row["worker"]), float(row["work"])) for row in selected if row["repeat"] == representative)
        panels.append((key, representative, workers))
    return panels


def balance_chart(path, panels):
    plt = pyplot()
    figure, axes = plt.subplots(1, 2, figsize=(10.8, 5.2), sharey=True, layout="constrained")
    figure.suptitle("Q1: распределение работы между потоками", fontsize=16)
    maximum = max(work for _, _, workers in panels for _, work in workers) / 1_000_000
    for panel, (key, repeat, workers) in enumerate(panels):
        axis = axes[panel]
        worker_ids = [worker for worker, _ in workers]
        axis.bar(worker_ids, [work / 1_000_000 for _, work in workers],
                 width=0.7, color=COLORS[panel])
        suffix = "простая версия" if panel == 0 else "быстрейшая версия"
        axis.set_title(f"{NAMES[key[1]]}\n{suffix}", fontsize=12)
        axis.set_xticks(worker_ids)
        axis.set_xlabel(f"Номер потока\nРазмер задачи {key[3]}, повтор {repeat}")
        axis.set_ylim(0, max(maximum * 1.1, 1))
        axis.grid(axis="y")
        axis.set_axisbelow(True)
    axes[0].set_ylabel("Подходящие маршруты, млн")
    figure.savefig(path, format="svg", metadata={"Date": None})
    plt.close(figure)


def main():
    parser = argparse.ArgumentParser(description="Графики лабораторной работы 3")
    parser.add_argument("--data", type=Path, default=Path("result"))
    parser.add_argument("--output", type=Path, default=Path("result"))
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    environment = json.loads((args.data / "environment.json").read_text(encoding="utf-8"))
    cpu_count = int(environment["P"])
    rows = read_csv(args.data / "stage1.csv")
    times = stage1_times(rows, {"threads", "baseline"})
    for query in (1, 2, 6, 11):
        base = next(value for key, value in times.items() if key[0] == query and key[1] == "seq")
        series = []
        all_threads = set()
        for mode in ("static", "dynamic"):
            points = [(key[2], base / value) for key, value in times.items() if key[0] == query and key[1] == mode]
            all_threads.update(point[0] for point in points)
            series.append((NAMES[mode], points, False))
        series.append(("Идеальное ускорение", [(value, value) for value in sorted(all_threads)], True))
        line_chart(args.output / f"speedup_q{query}.svg", f"Q{query}: ускорение поиска", "Число потоков", "Ускорение, раз", series)
    grain_times = stage1_times(rows, {"grain"})
    points = [(key[3], value) for key, value in grain_times.items() if key[0] == 1 and key[1] == "dynamic" and key[2] == cpu_count]
    line_chart(args.output / "grain.svg", f"Q1: размер задачи, {cpu_count} потоков", "Первых рейсов в задаче, шкала log₂", "Время, мс", [("Пул задач", points, False)], log_x=True)
    balance_chart(args.output / "balance.svg", balance_data(rows, cpu_count))
    groups = stage2_groups(read_csv(args.data / "stage2.csv"))
    for field, filename, ylabel, threshold in (("p99ms", "stage2_p99.svg", "p99, мс", (300, "Дедлайн 300 мс")),
                                               ("answered", "stage2_answered.svg", "Получено ответов OK, %", (98, "Порог 98%"))):
        series = [(group_name(key), [(float(row["rate"]), float(row[field]), not holds(row)) for row in values], False)
                  for key, values in groups.items()]
        line_chart(args.output / filename, "Этап 2: задержка" if field == "p99ms" else "Этап 2: полнота ответов", "Частота, поисков/с. Крестик обозначает fails", ylabel, series, threshold=threshold)
    print(f"Графики сохранены в {args.output}")


if __name__ == "__main__":
    main()
