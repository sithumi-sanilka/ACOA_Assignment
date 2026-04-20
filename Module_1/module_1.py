from __future__ import annotations

import multiprocessing as mp
import random
import threading
import time
from typing import Dict, List, Tuple

import psutil


def _build_matrix(size: int, seed: int) -> List[List[float]]:
	rng = random.Random(seed)
	return [[rng.uniform(0.0, 1.0) for _ in range(size)] for _ in range(size)]


def _transpose(matrix: List[List[float]]) -> List[List[float]]:
	return [list(col) for col in zip(*matrix)]


def _multiply_rows(
	matrix_a_rows: List[List[float]], matrix_b_t: List[List[float]]
) -> List[List[float]]:
	result_rows: List[List[float]] = []
	for row in matrix_a_rows:
		result_row = [sum(a * b for a, b in zip(row, col)) for col in matrix_b_t]
		result_rows.append(result_row)
	return result_rows


def run_sequential(size: int) -> float:
	matrix_a = _build_matrix(size, seed=size)
	matrix_b = _build_matrix(size, seed=size + 1)
	matrix_b_t = _transpose(matrix_b)

	start = time.perf_counter()
	_ = _multiply_rows(matrix_a, matrix_b_t)
	return time.perf_counter() - start


def run_threaded(size: int, threads: int) -> float:
	matrix_a = _build_matrix(size, seed=size)
	matrix_b = _build_matrix(size, seed=size + 1)
	matrix_b_t = _transpose(matrix_b)

	row_count = len(matrix_a)
	chunk = max(1, row_count // threads)
	thread_list: List[threading.Thread] = []
	results: List[List[List[float]]] = [None] * threads  # type: ignore[assignment]

	def worker(index: int, start_row: int, end_row: int) -> None:
		results[index] = _multiply_rows(matrix_a[start_row:end_row], matrix_b_t)

	start = time.perf_counter()
	for index in range(threads):
		start_row = index * chunk
		end_row = row_count if index == threads - 1 else min(row_count, start_row + chunk)
		if start_row >= row_count:
			break
		thread = threading.Thread(target=worker, args=(index, start_row, end_row))
		thread.start()
		thread_list.append(thread)

	for thread in thread_list:
		thread.join()

	_ = [row for part in results if part for row in part]
	return time.perf_counter() - start


def _process_worker(args: Tuple[List[List[float]], List[List[float]]]) -> List[List[float]]:
	matrix_a_rows, matrix_b_t = args
	return _multiply_rows(matrix_a_rows, matrix_b_t)


def run_multiprocess(size: int, processes: int) -> float:
	matrix_a = _build_matrix(size, seed=size)
	matrix_b = _build_matrix(size, seed=size + 1)
	matrix_b_t = _transpose(matrix_b)

	row_count = len(matrix_a)
	chunk = max(1, row_count // processes)
	tasks: List[Tuple[List[List[float]], List[List[float]]]] = []

	for index in range(processes):
		start_row = index * chunk
		end_row = row_count if index == processes - 1 else min(row_count, start_row + chunk)
		if start_row >= row_count:
			break
		tasks.append((matrix_a[start_row:end_row], matrix_b_t))

	start = time.perf_counter()
	with mp.Pool(processes=processes) as pool:
		parts = pool.map(_process_worker, tasks)
	_ = [row for part in parts for row in part]
	return time.perf_counter() - start


def _resource_snapshot() -> Tuple[float, float]:
	process = psutil.Process()
	cpu_percent = psutil.cpu_percent(interval=0.1)
	memory_mb = process.memory_info().rss / (1024 * 1024)
	return cpu_percent, memory_mb


def run_parallelism_experiment(
	matrix_sizes: List[int], worker_counts: List[int]
) -> List[Dict[str, float | int | str]]:
	records: List[Dict[str, float | int | str]] = []

	for size in matrix_sizes:
		seq_time = run_sequential(size)
		cpu_pct, mem_mb = _resource_snapshot()
		records.append(
			{
				"module": "Module_1",
				"scenario": "matrix_multiplication",
				"mode": "sequential",
				"workers": 1,
				"input_size": size,
				"execution_time_s": seq_time,
				"cpu_percent": cpu_pct,
				"memory_mb": mem_mb,
			}
		)

		for workers in worker_counts:
			thr_time = run_threaded(size, threads=workers)
			cpu_pct, mem_mb = _resource_snapshot()
			records.append(
				{
					"module": "Module_1",
					"scenario": "matrix_multiplication",
					"mode": "threading",
					"workers": workers,
					"input_size": size,
					"execution_time_s": thr_time,
					"cpu_percent": cpu_pct,
					"memory_mb": mem_mb,
				}
			)

			mp_time = run_multiprocess(size, processes=workers)
			cpu_pct, mem_mb = _resource_snapshot()
			records.append(
				{
					"module": "Module_1",
					"scenario": "matrix_multiplication",
					"mode": "multiprocessing",
					"workers": workers,
					"input_size": size,
					"execution_time_s": mp_time,
					"cpu_percent": cpu_pct,
					"memory_mb": mem_mb,
				}
			)

	return records