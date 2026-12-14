#pragma once

#include <cstdio>
#include <cstdlib>
#include <functional>
#include <string>
#include <utility>
#include <vector>

namespace edge_ipc_test {

struct TestCase {
    std::string name;
    std::function<void()> fn;
};

inline std::vector<TestCase>& registry() {
    static std::vector<TestCase> cases;
    return cases;
}

inline int& current_failures() {
    static int fails = 0;
    return fails;
}

struct Registrar {
    Registrar(const char* name, std::function<void()> fn) {
        registry().push_back({name, std::move(fn)});
    }
};

inline int run_all_tests() {
    int passed = 0;
    int failed = 0;
    for (const auto& tc : registry()) {
        current_failures() = 0;
        std::printf("[ RUN      ] %s\n", tc.name.c_str());
        tc.fn();
        if (current_failures() == 0) {
            std::printf("[       OK ] %s\n", tc.name.c_str());
            ++passed;
        } else {
            std::printf("[  FAILED  ] %s\n", tc.name.c_str());
            ++failed;
        }
    }
    std::printf("[==========] %d passed, %d failed\n", passed, failed);
    return failed == 0 ? 0 : 1;
}

}  // namespace edge_ipc_test

#define TEST_CASE(name)                                                        \
    static void test_fn_##name();                                              \
    static ::edge_ipc_test::Registrar test_reg_##name(#name, test_fn_##name);  \
    static void test_fn_##name()

#define EXPECT_TRUE(cond)                                                      \
    do {                                                                       \
        if (!(cond)) {                                                         \
            std::fprintf(stderr, "  EXPECT_TRUE failed (%s:%d): %s\n",         \
                         __FILE__, __LINE__, #cond);                           \
            ++::edge_ipc_test::current_failures();                             \
        }                                                                      \
    } while (0)

#define EXPECT_FALSE(cond) EXPECT_TRUE(!(cond))

#define EXPECT_EQ(a, b)                                                        \
    do {                                                                       \
        const auto va = (a);                                                   \
        const auto vb = (b);                                                   \
        if (!(va == vb)) {                                                     \
            std::fprintf(stderr, "  EXPECT_EQ failed (%s:%d): %s != %s\n",     \
                         __FILE__, __LINE__, #a, #b);                          \
            ++::edge_ipc_test::current_failures();                             \
        }                                                                      \
    } while (0)

#define ASSERT_TRUE(cond)                                                      \
    do {                                                                       \
        if (!(cond)) {                                                         \
            std::fprintf(stderr, "  ASSERT_TRUE failed (%s:%d): %s\n",         \
                         __FILE__, __LINE__, #cond);                           \
            ++::edge_ipc_test::current_failures();                             \
            return;                                                            \
        }                                                                      \
    } while (0)

#define ASSERT_EQ(a, b)                                                        \
    do {                                                                       \
        const auto va = (a);                                                   \
        const auto vb = (b);                                                   \
        if (!(va == vb)) {                                                     \
            std::fprintf(stderr, "  ASSERT_EQ failed (%s:%d): %s != %s\n",     \
                         __FILE__, __LINE__, #a, #b);                          \
            ++::edge_ipc_test::current_failures();                             \
            return;                                                            \
        }                                                                      \
    } while (0)
