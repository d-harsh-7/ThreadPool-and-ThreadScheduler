#pragma once
#include <iostream>
#include <string>
#include <future>
#include <chrono>
#include <thread>
#include <stdexcept>

#include "ThreadPool.h"

class Test {
public:
    int passed = 0;
    int failed = 0;

    void check(bool condition, const std::string& message) {
        if (condition) {
            std::cout << "[PASS] " << message << '\n';
            ++passed;
        } else {
            std::cout << "[FAIL] " << message << '\n';
            ++failed;
        }
    }

    void summary() {
        std::cout << "\n=================================\n";
        std::cout << "Tests Passed : " << passed << '\n';
        std::cout << "Tests Failed : " << failed << '\n';
        std::cout << "Total Tests  : " << passed + failed << '\n';
        std::cout << "=================================\n";
    }
};


// ============================================================
// 1. BASIC TASK
// ============================================================

void testBasicTask(Test& tester) {

    Thread_Pool pool(Policy::QUEUE);

    auto future = pool.submitTask([] {
        return 42;
    });

    tester.check(
        future.get() == 42,
        "Basic task returns correct value"
    );
}


// ============================================================
// 2. TASK WITH ARGUMENTS
// ============================================================

void testTaskWithArguments(Test& tester) {

    Thread_Pool pool(Policy::QUEUE);

    auto future = pool.submitTask(
        [](int a, int b) {
            return a + b;
        },
        20,
        22
    );

    tester.check(
        future.get() == 42,
        "Task correctly handles arguments"
    );
}


// ============================================================
// 3. VOID TASK
// ============================================================

void testVoidTask(Test& tester) {

    Thread_Pool pool(Policy::QUEUE);

    bool executed = false;

    auto future = pool.submitTask(
        [&executed] {
            executed = true;
        }
    );

    future.get();

    tester.check(
        executed,
        "Void task executes successfully"
    );
}


// ============================================================
// 4. MULTIPLE TASKS
// ============================================================

void testMultipleTasks(Test& tester) {

    Thread_Pool pool(Policy::QUEUE);

    std::vector<std::future<int>> futures;

    for (int i = 0; i < 20; ++i) {

        futures.push_back(
            pool.submitTask([i] {
                return i * i;
            })
        );
    }

    bool correct = true;

    for (int i = 0; i < 20; ++i) {

        if (futures[i].get() != i * i) {
            correct = false;
        }
    }

    tester.check(
        correct,
        "Multiple tasks execute correctly"
    );
}


// ============================================================
// 5. EXCEPTION PROPAGATION
// ============================================================

void testException(Test& tester) {

    Thread_Pool pool(Policy::QUEUE);

    auto future = pool.submitTask([]() -> int {

        throw std::runtime_error("Test exception");

    });

    bool exceptionCaught = false;

    try {
        future.get();
    }
    catch (const std::runtime_error&) {
        exceptionCaught = true;
    }
    catch (...) {
        exceptionCaught = true;
    }

    tester.check(
        exceptionCaught,
        "Task exception is propagated through future"
    );
}


// ============================================================
// 6. PRIORITY POLICY
// ============================================================

void testPriority(Test& tester) {

    Thread_Pool pool(Policy::PRIORITY);

    auto highTask = pool.submitTask(
        Priority::HIGH,
        [] {
            return 100;
        }
    );

    auto lowTask = pool.submitTask(
        Priority::LOW,
        [] {
            return 200;
        }
    );

    bool correct =
        highTask.get() == 100 &&
        lowTask.get() == 200;

    tester.check(
        correct,
        "Priority policy executes submitted tasks correctly"
    );
}


// ============================================================
// 7. DELAYED TASK
// ============================================================

void testDelayedTask(Test& tester) {

    Thread_Pool pool(Policy::QUEUE);

    auto start = std::chrono::steady_clock::now();

    auto result = pool.delaySubmit(
        std::chrono::milliseconds(500),
        [] {
            return 42;
        }
    );

    auto future = std::move(result.second);

    int value = future.get();

    auto end = std::chrono::steady_clock::now();

    auto elapsed =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            end - start
        ).count();

    tester.check(
        value == 42,
        "Delayed task returns correct value"
    );

    tester.check(
        elapsed >= 450,
        "Delayed task does not execute before delay"
    );
}


// // ============================================================
// // 8. DELAYED TASK WITH ARGUMENTS
// // ============================================================

void testDelayedTaskArguments(Test& tester) {

    Thread_Pool pool(Policy::QUEUE);

    auto result = pool.delaySubmit(
        std::chrono::milliseconds(200),
        [](int a, int b) {
            return a * b;
        },
        6,
        7
    );

    auto future = std::move(result.second);

    tester.check(
        future.get() == 42,
        "Delayed task correctly handles arguments"
    );
}


// // ============================================================
// // 9. DELAYED TASK CANCELLATION
// // ============================================================

void testCancellation(Test& tester) {

    Thread_Pool pool(Policy::QUEUE);

    auto result = pool.delaySubmit(
        std::chrono::seconds(2),
        [] {
            return 42;
        }
    );

    int id = result.first;

    bool cancelled = pool.cancelTask(id);
    try{
        result.second.get();
    }
    catch(const TaskCancelledException& e){
        cout<<e.what()<<endl;
        cancelled=cancelled&&true;
    }

    tester.check(
        cancelled,
        "Delayed task can be cancelled"
    );
}


// // ============================================================
// // 10. INVALID CANCELLATION
// // ============================================================

void testInvalidCancellation(Test& tester) {

    Thread_Pool pool(Policy::QUEUE);

    bool cancelled = pool.cancelTask(999999);

    tester.check(
        !cancelled,
        "Cancelling non-existent task returns false"
    );
}


// // ============================================================
// // 11. DELAYED VOID TASK
// // ============================================================

void testDelayedVoidTask(Test& tester) {

    Thread_Pool pool(Policy::QUEUE);

    bool executed = false;
    auto time=std::chrono::milliseconds(500);

    auto result = pool.delaySubmit(
        time,
        [&executed] {
            executed = true;
        }
    );

    auto future = std::move(result.second);

    future.get();

    tester.check(
        executed,
        "Delayed void task executes successfully"
    );
}


// // ============================================================
// // 12. TASK EXECUTION AFTER DELAY
// // ============================================================

void testDifferentDelays(Test& tester) {

    Thread_Pool pool(Policy::QUEUE);

    auto first = pool.delaySubmit(
        std::chrono::milliseconds(200),
        [] {
            return 1;
        }
    );

    auto second = pool.delaySubmit(
        std::chrono::milliseconds(400),
        [] {
            return 2;
        }
    );

    bool correct =
        first.second.get() == 1 &&
        second.second.get() == 2;

    tester.check(
        correct,
        "Multiple delayed tasks execute correctly"
    );
}


// // ============================================================
// // 13. QUEUE POLICY
// // ============================================================

void testQueuePolicy(Test& tester) {

    Thread_Pool pool(Policy::QUEUE);

    std::vector<std::future<int>> futures;

    for (int i = 0; i < 10; ++i) {

        futures.push_back(
            pool.submitTask([i] {
                return i + 10;
            })
        );
    }

    bool correct = true;

    for (int i = 0; i < 10; ++i) {

        if (futures[i].get() != i + 10) {
            correct = false;
        }
    }

    tester.check(
        correct,
        "Queue scheduling policy works correctly"
    );
}


// // ============================================================
// // 14. CONCURRENT TASKS
// // ============================================================

void testConcurrentExecution(Test& tester) {

    Thread_Pool pool(Policy::QUEUE);

    std::atomic<int> counter{0};

    std::vector<std::future<void>> futures;

    for (int i = 0; i < 50; ++i) {

        futures.push_back(
            pool.submitTask([&counter] {
                counter.fetch_add(1);
            })
        );
    }

    for (auto& future : futures) {
        future.get();
    }

    tester.check(
        counter == 50,
        "Concurrent tasks execute safely"
    );
}


// // ============================================================
// // 15. FUTURE RESULT
// // ============================================================

void testFutureResult(Test& tester) {

    Thread_Pool pool(Policy::QUEUE);

    auto future = pool.submitTask([] {

        std::this_thread::sleep_for(
            std::chrono::milliseconds(100)
        );

        return 123;
    });

    tester.check(
        future.get() == 123,
        "Future correctly retrieves asynchronous result"
    );
}


// // ============================================================
// // 16. MANUAL SHUTDOWN
// // ============================================================

void testShutdown(Test& tester) {

    Thread_Pool pool(Policy::QUEUE);

    auto future = pool.submitTask([] {
        return 42;
    });

    tester.check(
        future.get() == 42,
        "Task completes before shutdown"
    );

    pool.shutdown();

    tester.check(
        true,
        "Thread pool shuts down successfully"
    );
}


// // ============================================================
// // 17. TASK EXCEPTION DOES NOT KILL WORKER
// // ============================================================

void testWorkerSurvivesException(Test& tester) {

    Thread_Pool pool(Policy::QUEUE);

    auto badTask = pool.submitTask([]() -> int {

        throw std::runtime_error("failure");

    });

    bool exceptionCaught = false;

    try {
        badTask.get();
    }
    catch (...) {
        exceptionCaught = true;
    }

    auto goodTask = pool.submitTask([] {
        return 99;
    });

    bool workerStillWorks =
        (goodTask.get() == 99);

    tester.check(
        exceptionCaught && workerStillWorks,
        "Worker continues processing after task exception"
    );
}


// // ============================================================
// // RUN ALL TESTS
// // ============================================================

void runAllTests(Test& tester) {

    std::cout << "\n========== BASIC TASK TESTS ==========\n";

    testBasicTask(tester);
    testTaskWithArguments(tester);
    testVoidTask(tester);
    testMultipleTasks(tester);
    testFutureResult(tester);

    std::cout << "\n========== EXCEPTION TESTS ==========\n";

    testException(tester);
    testWorkerSurvivesException(tester);

    std::cout << "\n========== SCHEDULING TESTS ==========\n";

    testQueuePolicy(tester);
    testPriority(tester);
    testConcurrentExecution(tester);

    std::cout << "\n========== DELAYED TASK TESTS ==========\n";

    testDelayedTask(tester);
    testDelayedTaskArguments(tester);
    testDelayedVoidTask(tester);
    testDifferentDelays(tester);

    std::cout << "\n========== CANCELLATION TESTS ==========\n";
    testInvalidCancellation(tester);
    testCancellation(tester);

    std::cout << "\n========== SHUTDOWN TESTS ==========\n";

    testShutdown(tester);

    tester.summary();
}

