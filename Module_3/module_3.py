from __future__ import annotations

import random
import threading
import time
from typing import Dict, List

import psutil


def _resource_snapshot() -> tuple[float, float]:
	process = psutil.Process()
	cpu_percent = psutil.cpu_percent(interval=0.1)
	memory_mb = process.memory_info().rss / (1024 * 1024)
	return cpu_percent, memory_mb


def _requests_for_level(level: str) -> int:
	if level == "low":
		return 5
	if level == "medium":
		return 12
	return 20


def _simulate_bus(
	processors: int,
	request_level: str,
	controlled: bool,
	transfer_time_s: float = 0.003,
	arbitration_delay_s: float = 0.001,
) -> float:
	bus_lock = threading.Lock()
	requests = _requests_for_level(request_level)

	def uncontrolled_worker() -> None:
		for _ in range(requests):
			with bus_lock:
				time.sleep(transfer_time_s)

	def controlled_worker() -> None:
		for _ in range(requests):
			while True:
				acquired = bus_lock.acquire(blocking=False)
				if acquired:
					try:
						time.sleep(arbitration_delay_s)
						time.sleep(transfer_time_s)
					finally:
						bus_lock.release()
					break
				time.sleep(arbitration_delay_s + random.uniform(0.0, 0.002))

	worker = controlled_worker if controlled else uncontrolled_worker
	thread_list: List[threading.Thread] = []

	start = time.perf_counter()
	for _ in range(processors):
		thread = threading.Thread(target=worker)
		thread.start()
		thread_list.append(thread)
	for thread in thread_list:
		thread.join()
	return time.perf_counter() - start


def run_bus_experiment(
	processor_counts: List[int], request_levels: List[str]
) -> List[Dict[str, float | int | str]]:
	records: List[Dict[str, float | int | str]] = []

	for request_level in request_levels:
		for processors in processor_counts:
			contended_time = _simulate_bus(processors, request_level, controlled=False)
			cpu_pct, mem_mb = _resource_snapshot()
			records.append(
				{
					"module": "Module_3",
					"scenario": f"{request_level}_requests",
					"mode": "contended",
					"workers": processors,
					"input_size": _requests_for_level(request_level),
					"execution_time_s": contended_time,
					"cpu_percent": cpu_pct,
					"memory_mb": mem_mb,
				}
			)

			controlled_time = _simulate_bus(processors, request_level, controlled=True)
			cpu_pct, mem_mb = _resource_snapshot()
			records.append(
				{
					"module": "Module_3",
					"scenario": f"{request_level}_requests",
					"mode": "controlled",
					"workers": processors,
					"input_size": _requests_for_level(request_level),
					"execution_time_s": controlled_time,
					"cpu_percent": cpu_pct,
					"memory_mb": mem_mb,
				}
			)

	return records