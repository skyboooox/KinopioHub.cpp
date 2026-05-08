#pragma once

#include <optional>
#include <stdexcept>
#include <string>

namespace kinopio {

class KinopioError : public std::runtime_error {
public:
  explicit KinopioError(std::string message, std::optional<int> nativeStatus = std::nullopt);

  [[nodiscard]] const std::optional<int>& nativeStatus() const noexcept;

private:
  std::optional<int> nativeStatus_;
};

class ConnectionError : public KinopioError {
public:
  using KinopioError::KinopioError;
};

class TimeoutError : public KinopioError {
public:
  using KinopioError::KinopioError;
};

class NoRespondersError : public KinopioError {
public:
  using KinopioError::KinopioError;
};

class CodecError : public KinopioError {
public:
  using KinopioError::KinopioError;
};

class DisposedError : public KinopioError {
public:
  using KinopioError::KinopioError;
};

class TransportError : public KinopioError {
public:
  using KinopioError::KinopioError;
};

class LeafRuntimeError : public KinopioError {
public:
  using KinopioError::KinopioError;
};

}  // namespace kinopio
