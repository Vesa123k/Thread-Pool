#include <iostream>
#include <vector>
#include <thread>
#include <condition_variable>
#include <queue>
#include <latch>
#include <span>
#include <atomic>
#include <Windows.h>
#include <chrono>
#include <functional>

//

// Copyright (c) 2026 Vesa123k

//

// Simple namespace thread pool
namespace ThreadPool {

#pragma once

#include <chrono>

	class Timer
	{
	private:

		using clock = std::chrono::steady_clock;

		std::chrono::time_point<clock> mark_time;

	public:

		Timer()
		{
			Mark();
		}

		void Mark()
		{
			mark_time = clock::now();
		}

		double PeekSeconds() const
		{
			return std::chrono::duration<double>(
				clock::now() - mark_time
			).count();
		}

		double PeekMs() const
		{
			return std::chrono::duration<
				double,
				std::milli
			>(
				clock::now() - mark_time
			).count();
		}

		double PeekMicro() const
		{
			return std::chrono::duration<
				double,
				std::micro
			>(
				clock::now() - mark_time
			).count();
		}

		double PeekNano() const
		{
			return std::chrono::duration<
				double,
				std::nano
			>(
				clock::now() - mark_time
			).count();
		}
	};

	class Pool {
	private:
		std::vector<std::jthread> workers_jthread;
		std::condition_variable cv;
		std::condition_variable cv_polling;
		std::condition_variable cv_done;
		std::mutex mtx;
		std::queue<std::span<int>> works_jthread;
		int worker_count = 0;
		std::atomic<bool> died = false;

		bool done_ss = false;
		std::atomic<int> work_count = 0;

		struct alignas(std::hardware_destructive_interference_size) BenchmarkResult

		{
			float time_per_items;
			float time_took;
			float calcualte_number;
			int thread_index;
		};

		void _PollingDone() {
			std::unique_lock ul{ mtx };
			cv_polling.wait(ul, [this] {
				return work_count.load() == worker_count || works_jthread.empty();
			});

			done_ss = true;
			cv_done.notify_one();
		}

		std::vector<BenchmarkResult> result;

		void _ComputeAsync(std::span<int> task_chunck, int worker_index) {
			// Thread index
			result[worker_index].thread_index = worker_index;

			for (size_t i = 0; i < 1000000; i++) {
				for (auto& number : task_chunck) {
					result[worker_index].calcualte_number += std::sqrt(number);
				}
			}

			work_count.fetch_add(1);
			cv_polling.notify_one();
		}

		void _Run(int worker_index) {
			while (true) {

				std::unique_lock ul{ mtx };

				if (died == true)
					break;

				cv.wait(ul, [this] {
					return !works_jthread.empty() || died;
				});

				if (died == true)
					break;


				auto task_chunck = works_jthread.front();
				works_jthread.pop();

				ul.unlock();
				_ComputeAsync(task_chunck, worker_index);
			}
		}

	public:

		Pool(int workers) {

			std::cout << "[INF]: Thread pool (pro version) v.0.1.2" << std::endl;

			worker_count = workers;
			result.resize(worker_count);

			workers_jthread.push_back(std::jthread{ &Pool::_PollingDone, this });

			for (size_t i = 0; i < workers; i++) {
				workers_jthread.push_back(std::jthread{ &Pool::_Run, this, i });
			}

		}

		void SetWork(std::span<int> work) {
			{
				std::lock_guard lg{ mtx };
				works_jthread.push(work);
			}
			cv.notify_one();
		}

		auto& GetbenchmarkResult() {
			{
				std::lock_guard lg{ mtx };
				return result;
			}
		}

		bool& GetFinish() {
			return done_ss;
		}

		void WaitUntilDone() {
			std::unique_lock lock(mtx);

			cv_done.wait(lock, [this] {
				return done_ss;
			});

			died = true;

			cv.notify_all();

		}

	};

	class MasterPoolLamda {
		std::condition_variable cv;
		std::mutex mtx;

		int task_count = 0;
		int done_count = 0;

	public:

		void WaitAllDone()
		{
			std::unique_lock ul{ mtx };
			cv.wait(ul, [this] {
				return done_count == task_count;
			});

			// Reset value
			done_count = 0;
			task_count = 0;
		}
		
		void SignalTask()
		{
			{
				std::lock_guard lg{ mtx };
				++task_count;
			}
		}

		void SignalDone() 
		{
			{
				std::lock_guard lg{ mtx };
				++done_count;
			}
			cv.notify_one();
		}
	};

	class ThreadPoolLamda {
	private:
		std::queue<std::function<void()>> task_jthread;
		MasterPoolLamda* pMaster;
		std::vector<std::jthread> worker_jthread;
		bool dying = false;
		std::condition_variable cv;
		std::mutex mtx;

		void Run_() {
			while (true) {
				std::unique_lock ul{ mtx };

				cv.wait(ul, [this]{
					return !task_jthread.empty() || dying;
				});

				if (dying && task_jthread.empty())
				{
					break;
				}
				// Refrence to task function
				auto task = std::move(task_jthread.front());
				task_jthread.pop(); // Delete one component from queue

				ul.unlock();
				task();

				pMaster->SignalDone();
			}
		}
	public:

		ThreadPoolLamda(int workers, MasterPoolLamda* pMaster) : pMaster{pMaster} 
		{
			std::cout << "Thread pool (free version)" << std::endl;

			for (size_t i = 0; i < workers; i++) {
				worker_jthread.push_back(std::jthread{&ThreadPoolLamda::Run_, this});
			}

		}

		void SetWork(std::function<void()> task) 
		{
			{
				std::lock_guard lg{ mtx };
				task_jthread.push(
					std::move(task)
				);
			}
			pMaster->SignalTask();
			cv.notify_one();
		}

		void Kill()
		{
			{
				std::lock_guard lg{ mtx };
				dying = true;
			}
			cv.notify_all();
		}
		
	};

}


void DoSmallies() {
	using timer = ThreadPool::Timer;

	size_t worker_count = 2;
	ThreadPool::MasterPoolLamda MasterLamda;
	ThreadPool::ThreadPoolLamda lamda{ worker_count, &MasterLamda };
	
	struct alignas(std::hardware_destructive_interference_size) Accumulation
	{
		float accmulation_total = 0.0;
	};

	std::vector<Accumulation> acc(worker_count);

	timer t;
	t.Mark();

	lamda.SetWork([&] {

		for (size_t i = 0; i < 10000000; i++)
		{
			acc[0].accmulation_total += std::sqrt(i);
		}

	});

	lamda.SetWork([&] {

		for (size_t i = 0; i < 10000000; i++)
		{
			acc[1].accmulation_total += std::sqrt(i);
		}

	});

	MasterLamda.WaitAllDone();
	
	const auto time_total = t.PeekSeconds();
	std::cout << "Time took " << time_total << " Seconds" << std::endl;
	std::cout << "Total calculation " << ( acc[0].accmulation_total+acc[1].accmulation_total ) << std::endl;

	lamda.Kill();

}

void DoBiggie() {
	int arr[] = { 121,2121,1231213,411 };
	int arr2[] = { 121,2121,1231213,411 };

	ThreadPool::Timer timer;

	timer.Mark();

	ThreadPool::Pool pool{ 2 };

	pool.SetWork(arr);
	pool.SetWork(arr2);

	pool.WaitUntilDone();

	const auto& time_took = timer.PeekSeconds();

	auto& vector_benchmark = pool.GetbenchmarkResult();

	for (size_t i = 0; i < 2; i++) {
		std::cout << "Calculate result in thread " << vector_benchmark[i].thread_index << " : " << vector_benchmark[i].calcualte_number << std::endl;
	}

	std::cout << "Time took " << time_took << " Seconds" << std::endl;
}

int main() {

	DoBiggie();

	return 0;
}
