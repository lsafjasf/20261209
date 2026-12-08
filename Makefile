CXX ?= g++
CXXFLAGS ?= -std=c++17 -O3 -g -Wall -Wextra -Wpedantic -pthread
SANITIZE ?=
ifneq ($(SANITIZE),)
CXXFLAGS += -fsanitize=$(SANITIZE) -fno-omit-frame-pointer
endif

HEADERS := include/shared_queue.hpp
TEST_BIN := build/test_shared_queue
BENCH_BIN := build/bench_queue

.PHONY: all test bench stress clean

all: $(TEST_BIN) $(BENCH_BIN)

build:
	mkdir -p build

$(TEST_BIN): tests/test_shared_queue.cpp $(HEADERS) | build
	$(CXX) $(CXXFLAGS) $< -o $@

$(BENCH_BIN): src/bench_queue.cpp $(HEADERS) | build
	$(CXX) $(CXXFLAGS) $< -o $@

test: $(TEST_BIN)
	./$(TEST_BIN)

bench: $(BENCH_BIN)
	./$(BENCH_BIN) --producers 3 --messages 1000000 --payload 64 \
		--capacity 64 --pin --fast-verify --require-slo

correctness-bench: $(BENCH_BIN)
	./$(BENCH_BIN) --producers 3 --messages 1200000 --payload 64 \
		--capacity 64 --pin --rate-per-producer 200000

stress: test correctness-bench
	./$(TEST_BIN) --stress
	./$(BENCH_BIN) --producers 16 --messages 2000000 --payload 256 \
		--capacity 65536

verify: test bench correctness-bench

test-tsan:
	mkdir -p build
	$(CXX) $(CXXFLAGS) -O1 -g -fsanitize=thread -fno-omit-frame-pointer \
		tests/test_shared_queue.cpp -o build/test_tsan
	TSAN_OPTIONS='halt_on_error=1,history_size=7' ./build/test_tsan

test-asan:
	mkdir -p build
	$(CXX) $(CXXFLAGS) -O1 -g -fsanitize=address,undefined -fno-omit-frame-pointer \
		tests/test_shared_queue.cpp -o build/test_asan
	ASAN_OPTIONS='detect_leaks=1:halt_on_error=1' \
	UBSAN_OPTIONS='halt_on_error=1:print_stacktrace=1' ./build/test_asan

clean:
	rm -rf build

