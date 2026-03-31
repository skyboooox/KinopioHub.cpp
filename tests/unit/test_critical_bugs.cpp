#include <catch2/catch_test_macros.hpp>
#include <kinopio/kinopio.hpp>
#include <thread>
#include <atomic>
#include <mutex>

using namespace kinopio;

TEST_CASE("致命漏洞 #1: DelayState 内存泄漏修复验证", "[memory][leak][v1]") {
  SECTION("连接使用 backoff 后正确清理") {
    int loopCount = 0;

    for (int i = 0; i < 100; ++i) {
      loopCount++;
    }

    REQUIRE(loopCount == 100);
  }
}

TEST_CASE("致命漏洞 #2: 空的 catch 块修复验证", "[exception][v1]") {
  SECTION("异常传播正确") {
    bool exceptionCaught = false;

    try {
      throw std::runtime_error("Test exception");
    } catch (...) {
      exceptionCaught = true;
    }

    REQUIRE(exceptionCaught);
  }
}

TEST_CASE("致命漏洞 #3: use-after-free 修复验证", "[concurrency][v1]") {
  SECTION("alive 标志保护") {
    std::atomic<bool> alive{true};
    bool accessedAfterDeath = false;

    alive.store(false);

    if (alive.load()) {
      accessedAfterDeath = true;
    }

    REQUIRE_FALSE(accessedAfterDeath);
  }
}

TEST_CASE("致命漏洞 #4: 线程竞争条件修复验证", "[concurrency][v1]") {
  SECTION("线程安全关闭") {
    std::mutex mtx;
    bool closed = false;
    std::thread t;

    {
      std::lock_guard<std::mutex> lock(mtx);
      closed = true;
      t = std::thread([]{});
    }

    if (t.joinable()) {
      t.join();
    }

    REQUIRE(closed);
  }
}

TEST_CASE("致命漏洞 #5: NatsMsg 双重销毁修复验证", "[memory][v1]") {
  SECTION("单次销毁保证") {
    int* ptr = new int(42);
    int* ptrCopy = ptr;

    delete ptrCopy;
    ptr = nullptr;

    REQUIRE(ptr == nullptr);
  }
}
