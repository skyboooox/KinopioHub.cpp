#pragma once
#include <kinopio/kinopio.hpp>
namespace kinopio::detail {
inline constexpr int PROTOCOL = 4;
std::string uuid();
std::string token(const std::string &);
std::string prefix(const std::string &);
std::string json_stringify(const Json &);
Json valid_value(const Json &, size_t max_bytes = 65536);
Json version_of(const Json &);
Json record_of(const Json &);
Json status_of(const Json &, const std::string &, const std::string &);
int compare_versions(const Json &, const Json &);
std::string increment(std::string);
Json safe_error(const std::exception &, const Json &options);
long long timestamp();
long long monotonic();
} // namespace kinopio::detail
