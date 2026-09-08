#pragma once
#include <kinopio/kinopio.hpp>
#include <stop_token>
#include <string>
namespace kinopio::detail {
std::string broker_binary(const Json &, std::stop_token = {});
std::string http_get(const std::string &, long timeout, std::size_t limit,
                     std::stop_token = {});

} // namespace kinopio::detail
