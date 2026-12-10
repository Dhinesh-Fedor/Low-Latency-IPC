BUILD_DIR := build
ITERATIONS ?= 10000
SIZE ?= 1024

.PHONY: all test test-all test-ring test-socket test-shm-mutex test-spsc \
	test-spsc-unpadded test-spsc-eventfd test-spsc-unpadded-eventfd clean

all:
	cmake -S . -B $(BUILD_DIR)
	cmake --build $(BUILD_DIR)

test: test-all

test-all: test-ring test-socket test-shm-mutex test-spsc test-spsc-unpadded \
	test-spsc-eventfd test-spsc-unpadded-eventfd

test-ring: all
	ctest --test-dir $(BUILD_DIR) --output-on-failure

test-socket: all
	./$(BUILD_DIR)/ipc_bench --mode socket --size $(SIZE) --iterations $(ITERATIONS)

test-shm-mutex: all
	./$(BUILD_DIR)/ipc_bench --mode shm-mutex --size $(SIZE) --iterations $(ITERATIONS)

test-spsc: all
	./$(BUILD_DIR)/ipc_bench --mode spsc --size $(SIZE) --iterations $(ITERATIONS)

test-spsc-unpadded: all
	./$(BUILD_DIR)/ipc_bench --mode spsc-unpadded --size $(SIZE) --iterations $(ITERATIONS)

test-spsc-eventfd: all
	./$(BUILD_DIR)/ipc_bench --mode spsc-eventfd --size $(SIZE) --iterations $(ITERATIONS)

test-spsc-unpadded-eventfd: all
	./$(BUILD_DIR)/ipc_bench --mode spsc-unpadded-eventfd --size $(SIZE) --iterations $(ITERATIONS)

clean:
	rm -rf $(BUILD_DIR)
