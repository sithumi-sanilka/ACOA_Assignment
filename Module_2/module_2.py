from __future__ import annotations

import queue
import threading
import time
from typing import Dict, List

import psutil


def _resource_snapshot() -> tuple[float, float]:
	process = psutil.Process()
	cpu_percent = psutil.cpu_percent(interval=0.1)
	memory_mb = process.memory_info().rss / (1024 * 1024)
	return cpu_percent, memory_mb


def _simulate_static(task_durations: List[float], processors: int) -> float:
	processors = max(1, processors)
	chunks: List[List[float]] = [[] for _ in range(processors)]
	for index, duration in enumerate(task_durations):
		chunks[index % processors].append(duration)

	def worker(durations: List[float]) -> None:
		for duration in durations:
			time.sleep(duration)

	threads: List[threading.Thread] = []
	start = time.perf_counter()
	for chunk in chunks:
		thread = threading.Thread(target=worker, args=(chunk,))
		thread.start()
		threads.append(thread)
	for thread in threads:
		thread.join()
	return time.perf_counter() - start


def _simulate_dynamic(task_durations: List[float], processors: int) -> float:
	processors = max(1, processors)
	tasks: queue.Queue[float] = queue.Queue()
	for duration in task_durations:
		tasks.put(duration)

	def worker() -> None:
		while True:
			try:
				duration = tasks.get_nowait()
			except queue.Empty:
				return
			time.sleep(duration)
			tasks.task_done()

	threads: List[threading.Thread] = []
	start = time.perf_counter()
	for _ in range(processors):
		thread = threading.Thread(target=worker)
		thread.start()
		threads.append(thread)
	for thread in threads:
		thread.join()
	return time.perf_counter() - start


def run_scheduling_experiment(
	task_sets: Dict[str, List[float]], processor_counts: List[int]
) -> List[Dict[str, float | int | str]]:
	records: List[Dict[str, float | int | str]] = []

	for scenario_name, durations in task_sets.items():
		for processors in processor_counts:
			static_time = _simulate_static(durations, processors)
			cpu_pct, mem_mb = _resource_snapshot()
			records.append(
				{
					"module": "Module_2",
					"scenario": scenario_name,
					"mode": "static",
					"workers": processors,
					"input_size": len(durations),
					"execution_time_s": static_time,
					"cpu_percent": cpu_pct,
					"memory_mb": mem_mb,
				}
			)

			dynamic_time = _simulate_dynamic(durations, processors)
			cpu_pct, mem_mb = _resource_snapshot()
			records.append(
				{
					"module": "Module_2",
					"scenario": scenario_name,
					"mode": "dynamic",
					"workers": processors,
					"input_size": len(durations),
					"execution_time_s": dynamic_time,
					"cpu_percent": cpu_pct,
					"memory_mb": mem_mb,
				}
			)

	return records