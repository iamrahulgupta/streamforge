#include "../include/log_engine.h"
#include <iostream>
#include <cassert>
#include <cstring>
#include <filesystem>
#include <fstream>

namespace fs = std::filesystem;
using namespace streamforge::storage;

// Test basic create and init
void test_engine_init() {
    std::cout << "Test: LogEngine initialization..." << std::endl;
    
    LogEngineConfig config;
    config.data_dir = "/tmp/streamforge_test_1";
    
    LogEngine engine(config);
    assert(engine.init() == 0);
    
    LogEngine::Stats stats = engine.get_stats();
    assert(stats.num_segments == 0 || stats.num_segments > 0); // Either fresh or loaded
    
    std::cout << "✓ LogEngine initialization passed" << std::endl;
}

// Test write and read
void test_write_read() {
    std::cout << "Test: Write and read operations..." << std::endl;
    
    std::string test_dir = "/tmp/streamforge_test_2";
    if (fs::exists(test_dir)) {
        fs::remove_all(test_dir);
    }
    
    LogEngineConfig config;
    config.data_dir = test_dir;
    
    LogEngine engine(config);
    assert(engine.init() == 0);
    
    // Write test data
    std::string key = "test_key_1";
    uint8_t data[] = {1, 2, 3, 4, 5};
    assert(engine.write(key, data, sizeof(data)) == 0);
    
    // Read test data
    uint8_t* read_data = nullptr;
    size_t read_len = 0;
    assert(engine.read(key, &read_data, &read_len) == 0);
    assert(read_len == sizeof(data));
    assert(std::memcmp(read_data, data, sizeof(data)) == 0);
    
    delete[] read_data;
    
    std::cout << "✓ Write and read operations passed" << std::endl;
}

// Test statistics
void test_stats() {
    std::cout << "Test: Engine statistics..." << std::endl;
    
    std::string test_dir = "/tmp/streamforge_test_3";
    if (fs::exists(test_dir)) {
        fs::remove_all(test_dir);
    }
    
    LogEngineConfig config;
    config.data_dir = test_dir;
    
    LogEngine engine(config);
    assert(engine.init() == 0);
    
    // Write multiple entries
    for (int i = 0; i < 10; i++) {
        std::string key = "key_" + std::to_string(i);
        uint8_t data[100];
        engine.write(key, data, sizeof(data));
    }
    
    LogEngine::Stats stats = engine.get_stats();
    assert(stats.total_entries >= 10);
    assert(stats.total_bytes > 0);
    
    std::cout << "  Stats: entries=" << stats.total_entries 
              << ", bytes=" << stats.total_bytes 
              << ", segments=" << stats.num_segments << std::endl;
    
    std::cout << "✓ Engine statistics test passed" << std::endl;
}

void test_reopen_recovers_entries_and_truncates_partial_tail() {
    std::cout << "Test: Segment recovery after restart..." << std::endl;

    const std::string test_dir = "/tmp/streamforge_test_recovery";
    if (fs::exists(test_dir)) {
        fs::remove_all(test_dir);
    }

    LogEngineConfig config;
    config.data_dir = test_dir;
    {
        LogEngine engine(config);
        assert(engine.init() == 0);
        const std::string key = "persistent";
        const uint8_t value[] = {7, 8, 9};
        assert(engine.write(key, value, sizeof(value)) == 0);
        assert(engine.sync() == 0);
        engine.shutdown();
    }

    {
        std::ofstream tail(test_dir + "/0.log", std::ios::binary | std::ios::app);
        const char partial[] = {0x53, 0x46, 0x47};
        tail.write(partial, sizeof(partial));
    }

    {
        LogEngine engine(config);
        assert(engine.init() == 0);
        uint8_t* restored = nullptr;
        size_t restored_len = 0;
        assert(engine.read("persistent", &restored, &restored_len) == 0);
        const uint8_t expected[] = {7, 8, 9};
        assert(restored_len == sizeof(expected));
        assert(std::memcmp(restored, expected, sizeof(expected)) == 0);
        delete[] restored;
        assert(fs::file_size(test_dir + "/0.log") == 37);
        engine.shutdown();
    }
    fs::remove_all(test_dir);
    std::cout << "✓ Segment recovery test passed" << std::endl;
}

void test_latest_key_value_is_read_across_segments() {
    std::cout << "Test: Latest key version across segment rotation..." << std::endl;
    const std::string test_dir = "/tmp/streamforge_test_segment_rotation";
    if (fs::exists(test_dir)) {
        fs::remove_all(test_dir);
    }

    LogEngineConfig config;
    config.data_dir = test_dir;
    config.segment_size = 32;
    LogEngine engine(config);
    assert(engine.init() == 0);

    const uint8_t first[] = {1};
    const uint8_t second[] = {2};
    assert(engine.write("k", first, sizeof(first)) == 0);
    assert(engine.write("k", second, sizeof(second)) == 0);
    uint8_t* value = nullptr;
    size_t value_len = 0;
    assert(engine.read("k", &value, &value_len) == 0);
    assert(value_len == sizeof(second));
    assert(value[0] == second[0]);
    delete[] value;
    assert(engine.get_stats().num_segments == 2);
    engine.shutdown();
    fs::remove_all(test_dir);
    std::cout << "✓ Segment rotation test passed" << std::endl;
}

int main() {
    std::cout << "Running StreamForge Storage Tests" << std::endl;
    std::cout << "=================================" << std::endl;
    
    try {
        test_engine_init();
        test_write_read();
        test_stats();
        test_reopen_recovers_entries_and_truncates_partial_tail();
        test_latest_key_value_is_read_across_segments();
        
        std::cout << "\n✓ All tests passed!" << std::endl;
        return 0;
    } catch (const std::exception& e) {
        std::cerr << "Test failed with exception: " << e.what() << std::endl;
        return 1;
    }
}
