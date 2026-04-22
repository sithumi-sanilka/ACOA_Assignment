import time
import csv
import os
import math
import threading
import multiprocessing as mp
import psutil

# =========================
# CONFIGURATION
# =========================
WORKLOAD_SIZE = 12_000_000
THREAD_PROCESS_COUNTS = [2, 4, 8]

# Results file path
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RESULTS_DIR = os.path.join(BASE_DIR, "results")
os.makedirs(RESULTS_DIR, exist_ok=True)

CSV_FILE = os.path.join(RESULTS_DIR, "module1_parallelism_results.csv")


# =========================
# CPU-INTENSIVE TASK
# =========================
def heavy_task(start: int, end: int) -> int:
    """
    CPU-intensive calculation.
    This simulates a computational workload.
    """
    total = 0
    for i in range(start, end):
        total += (i * i) % 97
    return total


# =========================
# HELPER FUNCTIONS
# =========================
def split_workload(total_size: int, parts: int):
    """
    Split the workload into nearly equal chunks.
    Returns a list of (start, end) tuples.
    """
    chunk_size = total_size // parts
    ranges = []

    for i in range(parts):
        start = i * chunk_size
        end = (i + 1) * chunk_size if i != parts - 1 else total_size
        ranges.append((start, end))

    return ranges


def measure_resources_during_run(run_function, *args):
    """
    Measure:
    - execution time
    - CPU utilization
    - memory usage
    while running a given function.
    """
    process = psutil.Process(os.getpid())

    # Prime cpu_percent measurement
    psutil.cpu_percent(interval=None)

    start_mem = process.memory_info().rss / (1024 * 1024)  # MB
    start_time = time.perf_counter()

    result = run_function(*args)

    end_time = time.perf_counter()
    cpu_percent = psutil.cpu_percent(interval=0.2)
    end_mem = process.memory_info().rss / (1024 * 1024)  # MB

    execution_time = end_time - start_time
    memory_used = max(end_mem, start_mem)

    return result, execution_time, cpu_percent, memory_used


# =========================
# SEQUENTIAL VERSION
# =========================
def run_sequential(total_size: int) -> int:
    return heavy_task(0, total_size)


# =========================
# MULTITHREADING VERSION
# =========================
def thread_worker(start: int, end: int, results: list, index: int):
    results[index] = heavy_task(start, end)


def run_threading(total_size: int, num_threads: int) -> int:
    ranges = split_workload(total_size, num_threads)
    threads = []
    results = [0] * num_threads

    for idx, (start, end) in enumerate(ranges):
        t = threading.Thread(target=thread_worker, args=(start, end, results, idx))
        threads.append(t)
        t.start()

    for t in threads:
        t.join()

    return sum(results)


# =========================
# MULTIPROCESSING VERSION
# =========================
def process_worker(args):
    start, end = args
    return heavy_task(start, end)


def run_multiprocessing(total_size: int, num_processes: int) -> int:
    ranges = split_workload(total_size, num_processes)

    with mp.Pool(processes=num_processes) as pool:
        results = pool.map(process_worker, ranges)

    return sum(results)


# =========================
# METRIC CALCULATIONS
# =========================
def calculate_speedup(sequential_time: float, parallel_time: float) -> float:
    if parallel_time == 0:
        return 0.0
    return sequential_time / parallel_time


def calculate_efficiency(speedup: float, workers: int) -> float:
    if workers == 0:
        return 0.0
    return speedup / workers


# =========================
# SAVE RESULTS
# =========================
def save_results_to_csv(results):
    headers = [
        "Method",
        "Workers",
        "Execution Time (s)",
        "Speedup",
        "Efficiency",
        "CPU Usage (%)",
        "Memory Usage (MB)",
        "Result Check"
    ]

    with open(CSV_FILE, mode="w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(headers)

        for row in results:
            writer.writerow(row)


# =========================
# DISPLAY RESULTS
# =========================
def print_results_table(results):
    print("\n" + "=" * 95)
    print(f"{'Method':<18}{'Workers':<10}{'Time (s)':<15}{'Speedup':<12}{'Efficiency':<15}{'CPU (%)':<12}{'Memory (MB)':<13}")
    print("=" * 95)

    for row in results:
        method, workers, exec_time, speedup, efficiency, cpu, memory, _ = row
        print(f"{method:<18}{workers:<10}{exec_time:<15.4f}{speedup:<12.4f}{efficiency:<15.4f}{cpu:<12.2f}{memory:<13.2f}")

    print("=" * 95)


# =========================
# MAIN EXPERIMENT
# =========================
def main():
    print("\nModule 1 - Parallelism Module")
    print("Comparing Sequential vs Multithreading vs Multiprocessing")
    print(f"Workload Size: {WORKLOAD_SIZE:,}\n")

    results = []

    # -------------------------
    # Sequential baseline
    # -------------------------
    seq_result, seq_time, seq_cpu, seq_mem = measure_resources_during_run(run_sequential, WORKLOAD_SIZE)

    results.append([
        "Sequential",
        1,
        round(seq_time, 4),
        round(1.0, 4),
        round(1.0, 4),
        round(seq_cpu, 2),
        round(seq_mem, 2),
        seq_result
    ])

    print(f"Sequential completed. Time: {seq_time:.4f} s")

    # -------------------------
    # Threading runs
    # -------------------------
    for num_threads in THREAD_PROCESS_COUNTS:
        thr_result, thr_time, thr_cpu, thr_mem = measure_resources_during_run(
            run_threading, WORKLOAD_SIZE, num_threads
        )

        speedup = calculate_speedup(seq_time, thr_time)
        efficiency = calculate_efficiency(speedup, num_threads)

        results.append([
            "Threading",
            num_threads,
            round(thr_time, 4),
            round(speedup, 4),
            round(efficiency, 4),
            round(thr_cpu, 2),
            round(thr_mem, 2),
            thr_result
        ])

        print(f"Threading ({num_threads}) completed. Time: {thr_time:.4f} s")

    # -------------------------
    # Multiprocessing runs
    # -------------------------
    for num_processes in THREAD_PROCESS_COUNTS:
        proc_result, proc_time, proc_cpu, proc_mem = measure_resources_during_run(
            run_multiprocessing, WORKLOAD_SIZE, num_processes
        )

        speedup = calculate_speedup(seq_time, proc_time)
        efficiency = calculate_efficiency(speedup, num_processes)

        results.append([
            "Multiprocessing",
            num_processes,
            round(proc_time, 4),
            round(speedup, 4),
            round(efficiency, 4),
            round(proc_cpu, 2),
            round(proc_mem, 2),
            proc_result
        ])

        print(f"Multiprocessing ({num_processes}) completed. Time: {proc_time:.4f} s")

    # -------------------------
    # Check correctness
    # -------------------------
    baseline = results[0][7]
    for row in results:
        if row[7] != baseline:
            print("\nWarning: Result mismatch detected!")
            break

    # Save and display
    save_results_to_csv(results)
    print_results_table(results)

    print(f"\nResults saved to:\n{CSV_FILE}")


if __name__ == "__main__":
    mp.freeze_support()  # Important for Windows
    main()