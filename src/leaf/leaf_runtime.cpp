#include "kinopio/leaf.hpp"

#include <array>
#include <chrono>
#include <cctype>
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <mutex>
#include <optional>
#include <random>
#include <sstream>
#include <stdexcept>
#include <string_view>
#include <thread>
#include <utility>

#include <nlohmann/json.hpp>

#include "leaf/leaf_runtime_detail.hpp"

#if defined(_WIN32)
#include <winsock2.h>
#include <ws2tcpip.h>
#include <windows.h>
#pragma comment(lib, "Ws2_32.lib")
#else
#include <arpa/inet.h>
#include <fcntl.h>
#include <netdb.h>
#include <signal.h>
#include <spawn.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>
extern char **environ;
#endif

namespace kinopio::leaf {
namespace {

constexpr std::string_view kLatestReleaseApiUrl = "https://api.github.com/repos/nats-io/nats-server/releases/latest";
constexpr std::string_view kLatestReleasePageUrl = "https://github.com/nats-io/nats-server/releases/latest";

struct ProcessResult final {
  int exitCode{0};
  std::string stdoutText;
  std::string stderrText;
};

#if defined(_WIN32)
struct NativeProcessHandle final {
  HANDLE processHandle{nullptr};
  HANDLE threadHandle{nullptr};
  DWORD processId{0};
};
#else
struct NativeProcessHandle final {
  pid_t processId{0};
};
#endif

struct HttpResponse final {
  int statusCode{0};
  std::string body;
};

[[nodiscard]] std::filesystem::path makeUniquePath(const std::filesystem::path& parent, std::string_view prefix) {
  const auto now = std::chrono::steady_clock::now().time_since_epoch().count();
  std::mt19937_64 randomEngine{std::random_device{}()};
  std::uniform_int_distribution<std::uint64_t> distribution;
  return parent / (std::string(prefix) + "-" + std::to_string(now) + "-" + std::to_string(distribution(randomEngine)));
}

[[nodiscard]] std::string trim(std::string value) {
  auto first = value.begin();
  while (first != value.end() && std::isspace(static_cast<unsigned char>(*first)) != 0) {
    ++first;
  }

  auto last = value.end();
  while (last != first && std::isspace(static_cast<unsigned char>(*(last - 1))) != 0) {
    --last;
  }
  return std::string(first, last);
}

[[nodiscard]] std::string configQuoted(std::string_view value) {
  std::string escaped;
  escaped.reserve(value.size() + 2);
  escaped.push_back('"');
  for (const char ch : value) {
    if (ch == '\\' || ch == '"') {
      escaped.push_back('\\');
    }
    escaped.push_back(ch);
  }
  escaped.push_back('"');
  return escaped;
}

[[nodiscard]] std::string pathString(const std::filesystem::path& path) {
  if (path.empty()) {
    return {};
  }
  return path.lexically_normal().string();
}

#if defined(_WIN32)
[[nodiscard]] std::wstring toWide(std::string_view value) {
  if (value.empty()) {
    return {};
  }
  const auto size = MultiByteToWideChar(CP_UTF8, 0, value.data(), static_cast<int>(value.size()), nullptr, 0);
  if (size <= 0) {
    throw LeafRuntimeError("Failed to convert UTF-8 string to UTF-16");
  }
  std::wstring wide(static_cast<std::size_t>(size), L'\0');
  MultiByteToWideChar(CP_UTF8, 0, value.data(), static_cast<int>(value.size()), wide.data(), size);
  return wide;
}

[[nodiscard]] std::wstring toWide(const std::filesystem::path& path) {
  return path.wstring();
}

[[nodiscard]] std::wstring quoteWindowsArgument(std::wstring value) {
  if (value.find_first_of(L" \t\"") == std::wstring::npos) {
    return value;
  }

  std::wstring quoted;
  quoted.push_back(L'"');
  unsigned int backslashes = 0;
  for (const wchar_t ch : value) {
    if (ch == L'\\') {
      ++backslashes;
      continue;
    }
    if (ch == L'"') {
      quoted.append(backslashes * 2 + 1, L'\\');
      quoted.push_back(L'"');
      backslashes = 0;
      continue;
    }
    quoted.append(backslashes, L'\\');
    backslashes = 0;
    quoted.push_back(ch);
  }
  quoted.append(backslashes * 2, L'\\');
  quoted.push_back(L'"');
  return quoted;
}

void closeHandle(HANDLE& handle) noexcept {
  if (handle != nullptr && handle != INVALID_HANDLE_VALUE) {
    CloseHandle(handle);
    handle = nullptr;
  }
}

class WinsockRuntime final {
public:
  WinsockRuntime() {
    WSADATA data{};
    if (WSAStartup(MAKEWORD(2, 2), &data) != 0) {
      throw LeafRuntimeError("Failed to initialize WinSock");
    }
  }

  ~WinsockRuntime() {
    WSACleanup();
  }
};
#endif

class SocketRuntime final {
public:
  SocketRuntime() {
#if defined(_WIN32)
    static const WinsockRuntime runtime;
    (void) runtime;
#endif
  }
};

class ScopedSocket final {
public:
#if defined(_WIN32)
  using Handle = SOCKET;
  static constexpr SOCKET invalid = INVALID_SOCKET;
#else
  using Handle = int;
  static constexpr int invalid = -1;
#endif

  explicit ScopedSocket(Handle handle = invalid) : handle_(handle) {}
  ScopedSocket(const ScopedSocket&) = delete;
  ScopedSocket& operator=(const ScopedSocket&) = delete;
  ScopedSocket(ScopedSocket&& other) noexcept : handle_(std::exchange(other.handle_, invalid)) {}
  ScopedSocket& operator=(ScopedSocket&& other) noexcept {
    if (this != &other) {
      close();
      handle_ = std::exchange(other.handle_, invalid);
    }
    return *this;
  }
  ~ScopedSocket() {
    close();
  }

  [[nodiscard]] Handle get() const noexcept { return handle_; }
  [[nodiscard]] bool valid() const noexcept { return handle_ != invalid; }

private:
  void close() noexcept {
    if (!valid()) {
      return;
    }
#if defined(_WIN32)
    closesocket(handle_);
#else
    ::close(handle_);
#endif
    handle_ = invalid;
  }

  Handle handle_{invalid};
};

[[nodiscard]] std::uint16_t reserveEphemeralPort(std::string_view host) {
  SocketRuntime runtime;

  addrinfo hints{};
  hints.ai_family = AF_UNSPEC;
  hints.ai_socktype = SOCK_STREAM;
  hints.ai_flags = AI_PASSIVE;

  addrinfo* addresses = nullptr;
  const auto hostString = std::string(host);
  const auto status = getaddrinfo(hostString.c_str(), "0", &hints, &addresses);
  if (status != 0) {
    throw LeafRuntimeError("Failed to resolve listen address for local leaf runtime");
  }

  std::uint16_t selectedPort = 0;
  for (auto* address = addresses; address != nullptr; address = address->ai_next) {
    ScopedSocket socket(::socket(address->ai_family, address->ai_socktype, address->ai_protocol));
    if (!socket.valid()) {
      continue;
    }

    int enable = 1;
    setsockopt(socket.get(), SOL_SOCKET, SO_REUSEADDR, reinterpret_cast<const char*>(&enable), sizeof(enable));

    if (::bind(socket.get(), address->ai_addr, static_cast<int>(address->ai_addrlen)) != 0) {
      continue;
    }

    sockaddr_storage storage{};
    socklen_t storageLength = sizeof(storage);
    if (getsockname(socket.get(), reinterpret_cast<sockaddr*>(&storage), &storageLength) != 0) {
      continue;
    }

    if (storage.ss_family == AF_INET) {
      selectedPort = ntohs(reinterpret_cast<sockaddr_in*>(&storage)->sin_port);
      break;
    }
    if (storage.ss_family == AF_INET6) {
      selectedPort = ntohs(reinterpret_cast<sockaddr_in6*>(&storage)->sin6_port);
      break;
    }
  }

  freeaddrinfo(addresses);

  if (selectedPort == 0) {
    throw LeafRuntimeError("Failed to reserve an ephemeral port for local leaf runtime");
  }
  return selectedPort;
}

[[nodiscard]] HttpResponse httpGet(std::string_view host, std::uint16_t port, std::string_view target) {
  SocketRuntime runtime;

  addrinfo hints{};
  hints.ai_family = AF_UNSPEC;
  hints.ai_socktype = SOCK_STREAM;

  addrinfo* addresses = nullptr;
  const auto portString = std::to_string(port);
  const auto status = getaddrinfo(std::string(host).c_str(), portString.c_str(), &hints, &addresses);
  if (status != 0) {
    throw LeafRuntimeError("Failed to resolve local monitoring endpoint");
  }

  ScopedSocket socket;
  for (auto* address = addresses; address != nullptr; address = address->ai_next) {
    ScopedSocket attempt(::socket(address->ai_family, address->ai_socktype, address->ai_protocol));
    if (!attempt.valid()) {
      continue;
    }
    if (::connect(attempt.get(), address->ai_addr, static_cast<int>(address->ai_addrlen)) == 0) {
      socket = std::move(attempt);
      break;
    }
  }
  freeaddrinfo(addresses);

  if (!socket.valid()) {
    throw LeafRuntimeError("Failed to connect to local monitoring endpoint");
  }

  const auto request = "GET " + std::string(target) + " HTTP/1.1\r\nHost: " + std::string(host) +
                       "\r\nConnection: close\r\nAccept: application/json\r\n\r\n";

  const auto sendResult = ::send(socket.get(), request.data(), static_cast<int>(request.size()), 0);
  if (sendResult < 0) {
    throw LeafRuntimeError("Failed to query local monitoring endpoint");
  }

  std::string response;
  std::array<char, 4096> buffer{};
  while (true) {
    const auto received = ::recv(socket.get(), buffer.data(), static_cast<int>(buffer.size()), 0);
    if (received == 0) {
      break;
    }
    if (received < 0) {
      throw LeafRuntimeError("Failed to read local monitoring endpoint");
    }
    response.append(buffer.data(), static_cast<std::size_t>(received));
  }

  const auto headerSeparator = response.find("\r\n\r\n");
  if (headerSeparator == std::string::npos) {
    throw LeafRuntimeError("Invalid HTTP response from local monitoring endpoint");
  }

  std::istringstream headerStream(response.substr(0, headerSeparator));
  std::string protocol;
  int code = 0;
  headerStream >> protocol >> code;

  HttpResponse parsed;
  parsed.statusCode = code;
  parsed.body = response.substr(headerSeparator + 4);
  return parsed;
}

[[nodiscard]] std::filesystem::path readEnvPath(const char* name) {
  const auto* value = std::getenv(name);
  if (value == nullptr || *value == '\0') {
    return {};
  }
  return std::filesystem::path(value);
}

[[nodiscard]] std::string readTextFile(const std::filesystem::path& path) {
  std::ifstream input(path, std::ios::binary);
  if (!input) {
    return {};
  }
  std::ostringstream buffer;
  buffer << input.rdbuf();
  return buffer.str();
}

void writeTextFile(const std::filesystem::path& path, std::string_view text) {
  std::ofstream output(path, std::ios::binary | std::ios::trunc);
  if (!output) {
    throw LeafRuntimeError("Failed to write file: " + pathString(path));
  }
  output.write(text.data(), static_cast<std::streamsize>(text.size()));
}

[[nodiscard]] std::string generateServerName() {
  std::mt19937_64 randomEngine{std::random_device{}()};
  std::uniform_int_distribution<std::uint64_t> distribution;
  return "kinopio-leaf-" + std::to_string(distribution(randomEngine));
}

[[nodiscard]] ProcessResult runProcessCapture(
    const std::vector<std::string>& arguments,
    const std::filesystem::path& workingDirectory = {}) {
  if (arguments.empty()) {
    throw LeafRuntimeError("Cannot launch an empty process");
  }

  (void) workingDirectory;

  const auto tempRoot = makeUniquePath(std::filesystem::temp_directory_path(), "kinopio-leaf-cmd");
  std::filesystem::create_directories(tempRoot);
  const auto stdoutPath = tempRoot / "stdout.txt";
  const auto stderrPath = tempRoot / "stderr.txt";

#if defined(_WIN32)
  std::wstring commandLine;
  for (std::size_t index = 0; index < arguments.size(); ++index) {
    if (index > 0) {
      commandLine.push_back(L' ');
    }
    commandLine += quoteWindowsArgument(toWide(arguments[index]));
  }

  SECURITY_ATTRIBUTES securityAttributes{};
  securityAttributes.nLength = sizeof(securityAttributes);
  securityAttributes.bInheritHandle = TRUE;

  HANDLE stdoutHandle = CreateFileW(
      toWide(stdoutPath).c_str(),
      GENERIC_WRITE,
      FILE_SHARE_READ | FILE_SHARE_WRITE,
      &securityAttributes,
      CREATE_ALWAYS,
      FILE_ATTRIBUTE_NORMAL,
      nullptr);
  if (stdoutHandle == INVALID_HANDLE_VALUE) {
    throw LeafRuntimeError("Failed to create temporary stdout file");
  }

  HANDLE stderrHandle = CreateFileW(
      toWide(stderrPath).c_str(),
      GENERIC_WRITE,
      FILE_SHARE_READ | FILE_SHARE_WRITE,
      &securityAttributes,
      CREATE_ALWAYS,
      FILE_ATTRIBUTE_NORMAL,
      nullptr);
  if (stderrHandle == INVALID_HANDLE_VALUE) {
    closeHandle(stdoutHandle);
    throw LeafRuntimeError("Failed to create temporary stderr file");
  }

  STARTUPINFOW startupInfo{};
  startupInfo.cb = sizeof(startupInfo);
  startupInfo.dwFlags = STARTF_USESTDHANDLES;
  startupInfo.hStdInput = GetStdHandle(STD_INPUT_HANDLE);
  startupInfo.hStdOutput = stdoutHandle;
  startupInfo.hStdError = stderrHandle;

  PROCESS_INFORMATION processInfo{};
  std::wstring mutableCommandLine = commandLine;
  const auto created = CreateProcessW(
      nullptr,
      mutableCommandLine.data(),
      nullptr,
      nullptr,
      TRUE,
      0,
      nullptr,
      workingDirectory.empty() ? nullptr : toWide(workingDirectory).c_str(),
      &startupInfo,
      &processInfo);

  closeHandle(stdoutHandle);
  closeHandle(stderrHandle);

  if (!created) {
    throw LeafRuntimeError("Failed to launch process: " + arguments.front());
  }

  WaitForSingleObject(processInfo.hProcess, INFINITE);
  DWORD exitCode = 0;
  GetExitCodeProcess(processInfo.hProcess, &exitCode);
  closeHandle(processInfo.hThread);
  closeHandle(processInfo.hProcess);

  ProcessResult result;
  result.exitCode = static_cast<int>(exitCode);
#else
  posix_spawn_file_actions_t actions;
  posix_spawn_file_actions_init(&actions);
  posix_spawn_file_actions_addopen(&actions, STDOUT_FILENO, stdoutPath.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
  posix_spawn_file_actions_addopen(&actions, STDERR_FILENO, stderrPath.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);

  std::vector<char*> argv;
  argv.reserve(arguments.size() + 1);
  for (const auto& argument : arguments) {
    argv.push_back(const_cast<char*>(argument.c_str()));
  }
  argv.push_back(nullptr);

  pid_t processId = 0;
  const auto spawnStatus = posix_spawnp(
      &processId,
      arguments.front().c_str(),
      &actions,
      nullptr,
      argv.data(),
      environ);
  posix_spawn_file_actions_destroy(&actions);
  if (spawnStatus != 0) {
    throw LeafRuntimeError("Failed to launch process: " + arguments.front() + " (" + std::strerror(spawnStatus) + ")");
  }

  int statusValue = 0;
  if (waitpid(processId, &statusValue, 0) < 0) {
    throw LeafRuntimeError("Failed to wait for process: " + arguments.front());
  }

  ProcessResult result;
  if (WIFEXITED(statusValue)) {
    result.exitCode = WEXITSTATUS(statusValue);
  } else {
    result.exitCode = 1;
  }
#endif

  result.stdoutText = readTextFile(stdoutPath);
  result.stderrText = readTextFile(stderrPath);
  std::error_code ignoreError;
  std::filesystem::remove_all(tempRoot, ignoreError);
  return result;
}

[[nodiscard]] NativeProcessHandle spawnServerProcess(
    const std::filesystem::path& binary,
    const std::vector<std::string>& arguments,
    const std::filesystem::path& logFile) {
#if defined(_WIN32)
  std::wstring commandLine = quoteWindowsArgument(toWide(binary));
  for (const auto& argument : arguments) {
    commandLine.push_back(L' ');
    commandLine += quoteWindowsArgument(toWide(argument));
  }

  SECURITY_ATTRIBUTES securityAttributes{};
  securityAttributes.nLength = sizeof(securityAttributes);
  securityAttributes.bInheritHandle = TRUE;

  HANDLE logHandle = CreateFileW(
      toWide(logFile).c_str(),
      FILE_APPEND_DATA,
      FILE_SHARE_READ | FILE_SHARE_WRITE,
      &securityAttributes,
      OPEN_ALWAYS,
      FILE_ATTRIBUTE_NORMAL,
      nullptr);
  if (logHandle == INVALID_HANDLE_VALUE) {
    throw LeafRuntimeError("Failed to open log file for local leaf runtime");
  }
  SetFilePointer(logHandle, 0, nullptr, FILE_END);

  STARTUPINFOW startupInfo{};
  startupInfo.cb = sizeof(startupInfo);
  startupInfo.dwFlags = STARTF_USESTDHANDLES;
  startupInfo.hStdInput = GetStdHandle(STD_INPUT_HANDLE);
  startupInfo.hStdOutput = logHandle;
  startupInfo.hStdError = logHandle;

  PROCESS_INFORMATION processInfo{};
  std::wstring mutableCommandLine = commandLine;
  const auto created = CreateProcessW(
      nullptr,
      mutableCommandLine.data(),
      nullptr,
      nullptr,
      TRUE,
      CREATE_NO_WINDOW,
      nullptr,
      nullptr,
      &startupInfo,
      &processInfo);
  closeHandle(logHandle);

  if (!created) {
    throw LeafRuntimeError("Failed to start local leaf runtime process");
  }

  NativeProcessHandle handle;
  handle.processHandle = processInfo.hProcess;
  handle.threadHandle = processInfo.hThread;
  handle.processId = processInfo.dwProcessId;
  return handle;
#else
  posix_spawn_file_actions_t actions;
  posix_spawn_file_actions_init(&actions);
  posix_spawn_file_actions_addopen(&actions, STDOUT_FILENO, logFile.c_str(), O_WRONLY | O_CREAT | O_APPEND, 0644);
  posix_spawn_file_actions_addopen(&actions, STDERR_FILENO, logFile.c_str(), O_WRONLY | O_CREAT | O_APPEND, 0644);

  std::vector<char*> argv;
  argv.reserve(arguments.size() + 2);
  argv.push_back(const_cast<char*>(binary.c_str()));
  for (const auto& argument : arguments) {
    argv.push_back(const_cast<char*>(argument.c_str()));
  }
  argv.push_back(nullptr);

  pid_t processId = 0;
  const auto status = posix_spawn(
      &processId,
      binary.c_str(),
      &actions,
      nullptr,
      argv.data(),
      environ);
  posix_spawn_file_actions_destroy(&actions);
  if (status != 0) {
    throw LeafRuntimeError("Failed to start local leaf runtime process: " + std::string(std::strerror(status)));
  }

  NativeProcessHandle handle;
  handle.processId = processId;
  return handle;
#endif
}

[[nodiscard]] bool processRunning(const NativeProcessHandle& handle) noexcept {
#if defined(_WIN32)
  if (handle.processHandle == nullptr) {
    return false;
  }
  DWORD exitCode = 0;
  if (!GetExitCodeProcess(handle.processHandle, &exitCode)) {
    return false;
  }
  return exitCode == STILL_ACTIVE;
#else
  if (handle.processId <= 0) {
    return false;
  }
  const auto status = kill(handle.processId, 0);
  return status == 0 || errno != ESRCH;
#endif
}

void waitForExit(NativeProcessHandle& handle, std::chrono::milliseconds timeout) noexcept {
#if defined(_WIN32)
  if (handle.processHandle == nullptr) {
    return;
  }
  const auto waitStatus = WaitForSingleObject(handle.processHandle, static_cast<DWORD>(timeout.count()));
  if (waitStatus == WAIT_TIMEOUT) {
    TerminateProcess(handle.processHandle, 1);
    WaitForSingleObject(handle.processHandle, static_cast<DWORD>(timeout.count()));
  }
  closeHandle(handle.threadHandle);
  closeHandle(handle.processHandle);
  handle.processId = 0;
#else
  if (handle.processId <= 0) {
    return;
  }
  const auto deadline = std::chrono::steady_clock::now() + timeout;
  int statusValue = 0;
  while (std::chrono::steady_clock::now() < deadline) {
    const auto result = waitpid(handle.processId, &statusValue, WNOHANG);
    if (result == handle.processId) {
      handle.processId = 0;
      return;
    }
    if (result < 0 && errno == ECHILD) {
      handle.processId = 0;
      return;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds{25});
  }

  kill(handle.processId, SIGKILL);
  waitpid(handle.processId, &statusValue, 0);
  handle.processId = 0;
#endif
}

void requestStop(NativeProcessHandle& handle) noexcept {
#if defined(_WIN32)
  if (handle.processHandle == nullptr) {
    return;
  }
  TerminateProcess(handle.processHandle, 0);
#else
  if (handle.processId > 0) {
    kill(handle.processId, SIGTERM);
  }
#endif
}

[[nodiscard]] std::filesystem::path binaryFileName() {
#if defined(_WIN32)
  return "nats-server.exe";
#else
  return "nats-server";
#endif
}

[[nodiscard]] std::string currentPlatformAssetSuffix() {
#if defined(_WIN32)
  constexpr std::string_view platform = "windows";
#elif defined(__APPLE__)
  constexpr std::string_view platform = "darwin";
#elif defined(__linux__)
  constexpr std::string_view platform = "linux";
#else
  throw LeafRuntimeError("Current platform is not supported by the optional leaf runtime");
#endif

#if defined(__aarch64__) || defined(_M_ARM64) || defined(__arm64__)
  constexpr std::string_view architecture = "arm64";
#elif defined(__x86_64__) || defined(_M_X64) || defined(__amd64__)
  constexpr std::string_view architecture = "amd64";
#else
  throw LeafRuntimeError("Current CPU architecture is not supported by the optional leaf runtime");
#endif

#if defined(_WIN32)
  return std::string(platform) + "-" + std::string(architecture) + ".zip";
#else
  return std::string(platform) + "-" + std::string(architecture) + ".tar.gz";
#endif
}

[[nodiscard]] std::string makeUrl(std::string_view scheme, std::string_view host, std::uint16_t port) {
  return std::string(scheme) + "://" + std::string(host) + ":" + std::to_string(port);
}

[[nodiscard]] std::string nullDevicePath() {
#if defined(_WIN32)
  return "NUL";
#else
  return "/dev/null";
#endif
}

[[nodiscard]] std::filesystem::path resolveHomeDirectory() {
#if defined(_WIN32)
  if (const auto localAppData = readEnvPath("LOCALAPPDATA"); !localAppData.empty()) {
    return localAppData;
  }
  if (const auto userProfile = readEnvPath("USERPROFILE"); !userProfile.empty()) {
    return userProfile / "AppData" / "Local";
  }
#else
  if (const auto home = readEnvPath("HOME"); !home.empty()) {
    return home;
  }
#endif
  throw LeafRuntimeError("Unable to resolve a user cache directory for local leaf runtime");
}

[[nodiscard]] std::filesystem::path makeRuntimeDirectory() {
  const auto runtimeRoot = std::filesystem::temp_directory_path() / "kinopiohub-leaf-runtime";
  std::filesystem::create_directories(runtimeRoot);
  const auto runtimeDirectory = makeUniquePath(runtimeRoot, "runtime");
  std::filesystem::create_directories(runtimeDirectory);
  return runtimeDirectory;
}

[[nodiscard]] ProcessResult queryLatestReleaseJson() {
  return runProcessCapture({
      "curl",
      "-fsSL",
      "-H",
      "Accept: application/vnd.github+json",
      "-H",
      "User-Agent: KinopioHub.cpp",
      std::string(kLatestReleaseApiUrl),
  });
}

[[nodiscard]] std::string queryLatestReleaseTagFromRedirect() {
  const auto result = runProcessCapture({
      "curl",
      "-fsSIL",
      "-o",
      nullDevicePath(),
      "-w",
      "%{url_effective}",
      std::string(kLatestReleasePageUrl),
  });
  if (result.exitCode != 0) {
    throw LeafRuntimeError(
        "Failed to resolve the latest stable nats-server release redirect: " +
        trim(result.stderrText.empty() ? result.stdoutText : result.stderrText));
  }

  const auto parsed = detail::parseReleaseTagFromRedirectUrl(trim(result.stdoutText));
  if (!parsed.has_value()) {
    throw LeafRuntimeError("Unable to determine the latest stable nats-server release tag from GitHub");
  }
  return *parsed;
}

void extractArchive(const std::filesystem::path& archivePath, const std::filesystem::path& destinationDirectory) {
  std::filesystem::create_directories(destinationDirectory);
#if defined(_WIN32)
  const auto result = runProcessCapture({
      "powershell",
      "-NoProfile",
      "-Command",
      "Expand-Archive -Path " + configQuoted(pathString(archivePath)) +
          " -DestinationPath " + configQuoted(pathString(destinationDirectory)) + " -Force",
  });
#else
  const auto result = runProcessCapture({
      "tar",
      "-xzf",
      pathString(archivePath),
      "-C",
      pathString(destinationDirectory),
  });
#endif

  if (result.exitCode != 0) {
    throw LeafRuntimeError(
        "Failed to extract downloaded nats-server archive: " + trim(result.stderrText.empty() ? result.stdoutText : result.stderrText));
  }
}

[[nodiscard]] std::filesystem::path findExtractedBinary(const std::filesystem::path& root) {
  const auto expectedName = binaryFileName();
  for (const auto& entry : std::filesystem::recursive_directory_iterator(root)) {
    if (!entry.is_regular_file()) {
      continue;
    }
    if (entry.path().filename() == expectedName) {
      return entry.path();
    }
  }
  throw LeafRuntimeError("Downloaded nats-server archive did not contain the expected binary");
}

void ensureExecutable(const std::filesystem::path& binaryPath) {
#if !defined(_WIN32)
  std::filesystem::permissions(
      binaryPath,
      std::filesystem::perms::owner_exec | std::filesystem::perms::group_exec | std::filesystem::perms::others_exec,
      std::filesystem::perm_options::add);
#else
  (void) binaryPath;
#endif
}

void validateConfig(const std::filesystem::path& binary, const std::filesystem::path& configFile) {
  const auto result = runProcessCapture({
      pathString(binary),
      "-c",
      pathString(configFile),
      "-t",
  });
  if (result.exitCode != 0) {
    throw LeafRuntimeError(
        "Generated local leaf runtime configuration is invalid: " +
        trim(result.stderrText.empty() ? result.stdoutText : result.stderrText));
  }
}

[[nodiscard]] std::string validateBinaryAndReadVersion(const std::filesystem::path& binaryPath) {
  if (!std::filesystem::exists(binaryPath)) {
    throw LeafRuntimeError("nats-server binary does not exist: " + pathString(binaryPath));
  }

  const auto result = runProcessCapture({
      pathString(binaryPath),
      "--version",
  });
  if (result.exitCode != 0) {
    throw LeafRuntimeError(
        "Failed to execute nats-server binary: " +
        trim(result.stderrText.empty() ? result.stdoutText : result.stderrText));
  }

  const auto version = detail::parseNatsServerVersion(result.stdoutText + "\n" + result.stderrText);
  if (!version.has_value()) {
    throw LeafRuntimeError("Unable to determine nats-server version from binary output");
  }
  return *version;
}

[[nodiscard]] std::optional<std::vector<int>> parseVersionNumbers(std::string_view versionTag) {
  std::vector<int> parts;
  std::size_t index = 0;
  while (index < versionTag.size() && !std::isdigit(static_cast<unsigned char>(versionTag[index]))) {
    ++index;
  }
  while (index < versionTag.size()) {
    if (!std::isdigit(static_cast<unsigned char>(versionTag[index]))) {
      break;
    }

    int value = 0;
    while (index < versionTag.size() && std::isdigit(static_cast<unsigned char>(versionTag[index]))) {
      value = value * 10 + (versionTag[index] - '0');
      ++index;
    }
    parts.push_back(value);

    if (index >= versionTag.size() || versionTag[index] != '.') {
      break;
    }
    ++index;
  }

  if (parts.empty()) {
    return std::nullopt;
  }
  return parts;
}

[[nodiscard]] bool isVersionGreater(const std::vector<int>& lhs, const std::vector<int>& rhs) {
  const auto commonSize = std::min(lhs.size(), rhs.size());
  for (std::size_t index = 0; index < commonSize; ++index) {
    if (lhs[index] != rhs[index]) {
      return lhs[index] > rhs[index];
    }
  }
  return lhs.size() > rhs.size();
}

[[nodiscard]] std::optional<std::filesystem::path> findCachedBinary(const std::filesystem::path& cacheDirectory) {
  if (!std::filesystem::exists(cacheDirectory)) {
    return std::nullopt;
  }

  std::optional<std::filesystem::path> bestBinary;
  std::optional<std::vector<int>> bestVersion;
  for (const auto& entry : std::filesystem::directory_iterator(cacheDirectory)) {
    if (!entry.is_directory()) {
      continue;
    }

    const auto version = parseVersionNumbers(entry.path().filename().string());
    if (!version.has_value()) {
      continue;
    }

    const auto candidateBinary = entry.path() / binaryFileName();
    if (!std::filesystem::exists(candidateBinary)) {
      continue;
    }

    if (!bestVersion.has_value() || isVersionGreater(*version, *bestVersion)) {
      bestVersion = version;
      bestBinary = candidateBinary;
    }
  }
  return bestBinary;
}

void downloadLatestBinaryIntoCache(const std::filesystem::path& cacheDirectory, std::filesystem::path* resolvedBinary) {
  std::string latestTag;
  std::optional<detail::ReleaseAsset> asset;

  const auto latestQuery = queryLatestReleaseJson();
  if (latestQuery.exitCode == 0) {
    const auto latest = detail::parseLatestReleaseJson(latestQuery.stdoutText);
    latestTag = latest.tagName;
    asset = detail::selectCurrentPlatformAsset(latest);
  } else {
    latestTag = queryLatestReleaseTagFromRedirect();
  }

  if (!asset.has_value()) {
    const auto assetName = "nats-server-" + latestTag + "-" + currentPlatformAssetSuffix();
    asset = detail::ReleaseAsset{
        assetName,
        "https://github.com/nats-io/nats-server/releases/download/" + latestTag + "/" + assetName,
    };
  }

  const auto versionDirectory = cacheDirectory / latestTag;
  std::filesystem::create_directories(versionDirectory);

  const auto cachedBinary = versionDirectory / binaryFileName();
  if (std::filesystem::exists(cachedBinary)) {
    (void) validateBinaryAndReadVersion(cachedBinary);
    *resolvedBinary = cachedBinary;
    return;
  }

  const auto archivePath = versionDirectory / asset->name;
  const auto download = runProcessCapture({
      "curl",
      "-fsSL",
      "-o",
      pathString(archivePath),
      asset->downloadUrl,
  });
  if (download.exitCode != 0) {
    throw LeafRuntimeError(
        "Failed to download the latest stable nats-server binary: " +
        trim(download.stderrText.empty() ? download.stdoutText : download.stderrText));
  }

  const auto extractRoot = versionDirectory / "extract";
  std::error_code cleanupError;
  std::filesystem::remove_all(extractRoot, cleanupError);
  extractArchive(archivePath, extractRoot);

  const auto extractedBinary = findExtractedBinary(extractRoot);
  std::filesystem::copy_file(extractedBinary, cachedBinary, std::filesystem::copy_options::overwrite_existing);
  ensureExecutable(cachedBinary);
  (void) validateBinaryAndReadVersion(cachedBinary);
  std::filesystem::remove_all(extractRoot, cleanupError);
  *resolvedBinary = cachedBinary;
}

void generateTlsMaterial(const LeafTlsMaterial& tls, std::string_view commonName) {
  const auto opensslResult = runProcessCapture({
      "openssl",
      "req",
      "-x509",
      "-newkey",
      "rsa:2048",
      "-keyout",
      pathString(tls.caCertificateFile.parent_path() / "ca-key.pem"),
      "-out",
      pathString(tls.caCertificateFile),
      "-sha256",
      "-days",
      "3650",
      "-nodes",
      "-subj",
      "/CN=KinopioHub Leaf Runtime CA",
  });
  if (opensslResult.exitCode != 0) {
    throw LeafRuntimeError(
        "Failed to generate runtime CA certificate: " +
        trim(opensslResult.stderrText.empty() ? opensslResult.stdoutText : opensslResult.stderrText));
  }

  const auto caKeyFile = tls.caCertificateFile.parent_path() / "ca-key.pem";
  const auto requestFile = tls.caCertificateFile.parent_path() / "server.csr";
  const auto extensionsFile = tls.caCertificateFile.parent_path() / "server.ext";

  writeTextFile(
      extensionsFile,
      "basicConstraints=CA:FALSE\n"
      "keyUsage=digitalSignature,keyEncipherment\n"
      "extendedKeyUsage=serverAuth\n"
      "subjectAltName=DNS:localhost,IP:127.0.0.1,IP:::1\n");

  const auto keyResult = runProcessCapture({
      "openssl",
      "req",
      "-new",
      "-newkey",
      "rsa:2048",
      "-keyout",
      pathString(tls.serverPrivateKeyFile),
      "-out",
      pathString(requestFile),
      "-sha256",
      "-nodes",
      "-subj",
      "/CN=" + std::string(commonName),
  });
  if (keyResult.exitCode != 0) {
    throw LeafRuntimeError(
        "Failed to generate runtime server certificate request: " +
        trim(keyResult.stderrText.empty() ? keyResult.stdoutText : keyResult.stderrText));
  }

  const auto certResult = runProcessCapture({
      "openssl",
      "x509",
      "-req",
      "-in",
      pathString(requestFile),
      "-CA",
      pathString(tls.caCertificateFile),
      "-CAkey",
      pathString(caKeyFile),
      "-CAcreateserial",
      "-out",
      pathString(tls.serverCertificateFile),
      "-days",
      "825",
      "-sha256",
      "-extfile",
      pathString(extensionsFile),
  });
  if (certResult.exitCode != 0) {
    throw LeafRuntimeError(
        "Failed to sign runtime server certificate: " +
        trim(certResult.stderrText.empty() ? certResult.stdoutText : certResult.stderrText));
  }

  std::error_code cleanupError;
  std::filesystem::remove(requestFile, cleanupError);
  std::filesystem::remove(extensionsFile, cleanupError);
  std::filesystem::remove(caKeyFile.parent_path() / "ca.srl", cleanupError);
}

void persistSnapshot(const LeafRuntimeSnapshot& snapshot) {
  if (snapshot.stateFile.empty()) {
    return;
  }

  nlohmann::json state = {
      {"processRunning", snapshot.processRunning},
      {"localReady", snapshot.localReady},
      {"bridgeReady", snapshot.bridgeReady},
      {"processId", snapshot.processId ? nlohmann::json(*snapshot.processId) : nlohmann::json(nullptr)},
      {"lastError", snapshot.lastError ? nlohmann::json(*snapshot.lastError) : nlohmann::json(nullptr)},
      {"version", snapshot.version},
      {"resolvedBinary", pathString(snapshot.resolvedBinary)},
      {"cacheDirectory", pathString(snapshot.cacheDirectory)},
      {"runtimeDirectory", pathString(snapshot.runtimeDirectory)},
      {"configFile", pathString(snapshot.configFile)},
      {"logFile", pathString(snapshot.logFile)},
      {"pidFile", pathString(snapshot.pidFile)},
      {"stateFile", pathString(snapshot.stateFile)},
      {"clientUrl", snapshot.clientUrl},
      {"monitoringUrl", snapshot.monitoringUrl},
      {"leafListenUrl", snapshot.leafListenUrl},
      {"tls",
       {
           {"caCertificateFile", pathString(snapshot.tls.caCertificateFile)},
           {"serverCertificateFile", pathString(snapshot.tls.serverCertificateFile)},
           {"serverPrivateKeyFile", pathString(snapshot.tls.serverPrivateKeyFile)},
       }},
  };
  writeTextFile(snapshot.stateFile, state.dump(2));
}

}  // namespace

namespace detail {

LatestRelease parseLatestReleaseJson(std::string_view jsonText) {
  const auto parsed = nlohmann::json::parse(jsonText.begin(), jsonText.end());
  LatestRelease release;
  release.tagName = parsed.at("tag_name").get<std::string>();
  if (const auto assets = parsed.find("assets"); assets != parsed.end() && assets->is_array()) {
    for (const auto& asset : *assets) {
      ReleaseAsset parsedAsset;
      parsedAsset.name = asset.at("name").get<std::string>();
      parsedAsset.downloadUrl = asset.at("browser_download_url").get<std::string>();
      release.assets.push_back(std::move(parsedAsset));
    }
  }
  return release;
}

std::optional<ReleaseAsset> selectCurrentPlatformAsset(const LatestRelease& release) {
  const auto suffix = currentPlatformAssetSuffix();
  for (const auto& asset : release.assets) {
    if (asset.name.find(suffix) != std::string::npos) {
      return asset;
    }
  }
  return std::nullopt;
}

std::optional<std::string> parseReleaseTagFromRedirectUrl(std::string_view url) {
  constexpr std::string_view marker = "/tag/";
  const auto markerPosition = url.rfind(marker);
  if (markerPosition == std::string_view::npos) {
    return std::nullopt;
  }

  const auto tagStart = markerPosition + marker.size();
  if (tagStart >= url.size()) {
    return std::nullopt;
  }

  auto tagEnd = url.find_first_of("?#", tagStart);
  if (tagEnd == std::string_view::npos) {
    tagEnd = url.size();
  }

  const auto tag = url.substr(tagStart, tagEnd - tagStart);
  if (tag.empty()) {
    return std::nullopt;
  }
  return std::string(tag);
}

std::optional<std::string> parseNatsServerVersion(std::string_view versionText) {
  for (std::size_t marker = 0; marker < versionText.size(); ++marker) {
    if (versionText[marker] != 'v') {
      continue;
    }

    const auto validPrefix = marker == 0 || std::isalnum(static_cast<unsigned char>(versionText[marker - 1])) == 0;
    const auto validStart = marker + 1 < versionText.size() &&
        std::isdigit(static_cast<unsigned char>(versionText[marker + 1])) != 0;
    if (!validPrefix || !validStart) {
      continue;
    }

    std::string version;
    for (std::size_t index = marker; index < versionText.size(); ++index) {
      const auto ch = versionText[index];
      if (std::isalnum(static_cast<unsigned char>(ch)) == 0 && ch != '.' && ch != '-' && ch != 'v') {
        break;
      }
      version.push_back(ch);
    }

    if (version.size() >= 2) {
      return version;
    }
  }
  return std::nullopt;
}

std::string renderLeafConfig(const ResolvedLeafRuntimeSettings& settings) {
  std::ostringstream config;
  config << "server_name: " << configQuoted(settings.serverName) << "\n";
  config << "listen: " << configQuoted(settings.clientListenHost + ":" + std::to_string(settings.clientPort)) << "\n";
  config << "http: " << configQuoted(settings.monitoringListenHost + ":" + std::to_string(settings.monitoringPort)) << "\n";
  config << "leafnodes {\n";
  config << "  listen: " << configQuoted(settings.leafListenHost + ":" + std::to_string(settings.leafPort)) << "\n";
  config << "  reconnect: " << settings.upstreamReconnectSeconds << "s\n";
  config << "  tls {\n";
  config << "    cert_file: " << configQuoted(pathString(settings.tls.serverCertificateFile)) << "\n";
  config << "    key_file: " << configQuoted(pathString(settings.tls.serverPrivateKeyFile)) << "\n";
  config << "    ca_file: " << configQuoted(pathString(settings.tls.caCertificateFile)) << "\n";
  config << "    timeout: 2\n";
  config << "  }\n";

  if (!settings.upstreamLeafUrls.empty()) {
    config << "  remotes: [\n";
    config << "    {\n";
    config << "      urls: [\n";
    for (std::size_t index = 0; index < settings.upstreamLeafUrls.size(); ++index) {
      config << "        " << configQuoted(settings.upstreamLeafUrls[index]);
      config << (index + 1 == settings.upstreamLeafUrls.size() ? "\n" : ",\n");
    }
    config << "      ]\n";
    if (!settings.upstreamCredentialsFile.empty()) {
      config << "      credentials: " << configQuoted(pathString(settings.upstreamCredentialsFile)) << "\n";
    }
    if (!settings.upstreamCaFile.empty() || settings.upstreamInsecure) {
      config << "      tls {\n";
      if (!settings.upstreamCaFile.empty()) {
        config << "        ca_file: " << configQuoted(pathString(settings.upstreamCaFile)) << "\n";
      }
      if (settings.upstreamInsecure) {
        config << "        insecure: true\n";
      }
      config << "      }\n";
    }
    config << "    }\n";
    config << "  ]\n";
  }
  config << "}\n";
  return config.str();
}

bool bridgeReadyFromVarz(const nlohmann::json& varz) noexcept {
  if (const auto leafnodes = varz.find("leafnodes"); leafnodes != varz.end() && leafnodes->is_number_integer()) {
    return leafnodes->get<int>() > 0;
  }
  if (const auto remotes = varz.find("remotes"); remotes != varz.end() && remotes->is_number_integer()) {
    return remotes->get<int>() > 0;
  }
  return false;
}

std::optional<std::string> versionFromVarz(const nlohmann::json& varz) {
  if (const auto version = varz.find("version"); version != varz.end() && version->is_string()) {
    return version->get<std::string>();
  }
  return std::nullopt;
}

class LeafRuntimeImpl final : public std::enable_shared_from_this<LeafRuntimeImpl> {
public:
  static std::shared_ptr<LeafRuntimeImpl> start(const LeafRuntimeOptions& options) {
    auto impl = std::shared_ptr<LeafRuntimeImpl>(new LeafRuntimeImpl());
    impl->startImpl(options);
    return impl;
  }

  ~LeafRuntimeImpl() {
    stop(std::chrono::seconds{2});
  }

  [[nodiscard]] LeafRuntimeSnapshot snapshot() const {
    std::scoped_lock lock(mutex_);

    LeafRuntimeSnapshot current = snapshot_;
    current.processRunning = processRunning(process_);
    current.processId = current.processRunning ? std::optional<std::uint64_t>(processId()) : std::nullopt;

    if (current.processRunning) {
      try {
        const auto monitoring = httpGet(monitoringHost_, monitoringPort_, "/varz");
        if (monitoring.statusCode == 200) {
          const auto parsed = nlohmann::json::parse(monitoring.body);
          current.localReady = true;
          current.bridgeReady = bridgeReadyFromVarz(parsed);
          if (const auto version = versionFromVarz(parsed); version.has_value()) {
            current.version = *version;
          }
          current.lastError.reset();
        } else {
          current.localReady = false;
        }
      } catch (const std::exception& error) {
        current.localReady = false;
        current.lastError = error.what();
      }
    } else {
      current.localReady = false;
      current.bridgeReady = false;
    }

    snapshot_ = current;
    persistSnapshot(snapshot_);
    return snapshot_;
  }

  void stop(std::chrono::milliseconds timeout) noexcept {
    std::scoped_lock lock(mutex_);
    if (stopped_) {
      return;
    }
    stopped_ = true;

    if (processRunning(process_)) {
      requestStop(process_);
      waitForExit(process_, timeout);
    }

    snapshot_.processRunning = false;
    snapshot_.localReady = false;
    snapshot_.bridgeReady = false;
    snapshot_.processId.reset();
    snapshot_.lastError.reset();
    try {
      persistSnapshot(snapshot_);
    } catch (...) {
    }

    if (ownsRuntimeDirectory_) {
      std::error_code ignoreError;
      std::filesystem::remove_all(snapshot_.runtimeDirectory, ignoreError);
    }
  }

  [[nodiscard]] bool valid() const noexcept {
    std::scoped_lock lock(mutex_);
    return !stopped_;
  }

private:
  LeafRuntimeImpl() = default;

  void startImpl(const LeafRuntimeOptions& options) {
    auto resolved = resolveSettings(options);

    writeTextFile(resolved.runtime.configFile, renderLeafConfig(resolved.runtime));
    validateConfig(resolved.runtime.resolvedBinary, resolved.runtime.configFile);

    process_ = spawnServerProcess(
        resolved.runtime.resolvedBinary,
        {
            "-c",
            pathString(resolved.runtime.configFile),
            "-P",
            pathString(resolved.runtime.pidFile),
        },
        resolved.runtime.logFile);

    snapshot_.resolvedBinary = resolved.runtime.resolvedBinary;
    snapshot_.cacheDirectory = resolved.runtime.cacheDirectory;
    snapshot_.runtimeDirectory = resolved.runtime.runtimeDirectory;
    snapshot_.configFile = resolved.runtime.configFile;
    snapshot_.logFile = resolved.runtime.logFile;
    snapshot_.pidFile = resolved.runtime.pidFile;
    snapshot_.stateFile = resolved.runtime.stateFile;
    snapshot_.tls = resolved.runtime.tls;
    snapshot_.clientUrl = makeUrl("nats", resolved.runtime.clientListenHost, resolved.runtime.clientPort);
    snapshot_.monitoringUrl =
        "http://" + resolved.runtime.monitoringListenHost + ":" + std::to_string(resolved.runtime.monitoringPort);
    snapshot_.leafListenUrl = makeUrl("tls", resolved.runtime.leafListenHost, resolved.runtime.leafPort);
    snapshot_.version = validateBinaryAndReadVersion(resolved.runtime.resolvedBinary);
    snapshot_.processRunning = true;
    snapshot_.processId = processId();
    monitoringHost_ = resolved.runtime.monitoringListenHost;
    monitoringPort_ = resolved.runtime.monitoringPort;
    ownsRuntimeDirectory_ = resolved.ownsRuntimeDirectory;
    persistSnapshot(snapshot_);

    const auto deadline = std::chrono::steady_clock::now() + options.localReadyTimeout;
    while (std::chrono::steady_clock::now() < deadline) {
      const auto current = snapshot();
      if (current.localReady) {
        return;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds{50});
    }

    const auto logTail = trim(readTextFile(snapshot_.logFile));
    stop(std::chrono::seconds{2});
    throw LeafRuntimeError(
        "Timed out waiting for local leaf runtime to become ready" +
        (logTail.empty() ? std::string() : std::string(": ") + logTail));
  }

  struct ResolvedSettings final {
    ResolvedLeafRuntimeSettings runtime;
    bool ownsRuntimeDirectory{false};
  };

  [[nodiscard]] ResolvedSettings resolveSettings(const LeafRuntimeOptions& options) {
    ResolvedSettings settings;
    settings.runtime.cacheDirectory = options.cacheDirectory.empty() ? defaultCacheDirectory() : options.cacheDirectory;
    std::filesystem::create_directories(settings.runtime.cacheDirectory);

    if (options.runtimeDirectory.empty()) {
      settings.runtime.runtimeDirectory = makeRuntimeDirectory();
      settings.ownsRuntimeDirectory = true;
    } else {
      settings.runtime.runtimeDirectory = options.runtimeDirectory;
      std::filesystem::create_directories(settings.runtime.runtimeDirectory);
    }

    settings.runtime.configFile = settings.runtime.runtimeDirectory / "leafnode.conf";
    settings.runtime.logFile = settings.runtime.runtimeDirectory / "leafnode.log";
    settings.runtime.pidFile = settings.runtime.runtimeDirectory / "leafnode.pid";
    settings.runtime.stateFile = settings.runtime.runtimeDirectory / "leafnode-state.json";
    settings.runtime.tls.caCertificateFile = settings.runtime.runtimeDirectory / "tls" / "ca.pem";
    settings.runtime.tls.serverCertificateFile = settings.runtime.runtimeDirectory / "tls" / "server-cert.pem";
    settings.runtime.tls.serverPrivateKeyFile = settings.runtime.runtimeDirectory / "tls" / "server-key.pem";
    std::filesystem::create_directories(settings.runtime.tls.caCertificateFile.parent_path());

    if (!options.natsServerBinary.empty()) {
      settings.runtime.resolvedBinary = options.natsServerBinary;
      (void) validateBinaryAndReadVersion(settings.runtime.resolvedBinary);
    } else {
      if (const auto cachedBinary = findCachedBinary(settings.runtime.cacheDirectory); cachedBinary.has_value()) {
        try {
          (void) validateBinaryAndReadVersion(*cachedBinary);
          settings.runtime.resolvedBinary = *cachedBinary;
        } catch (...) {
          if (!options.allowDownload) {
            throw;
          }
        }
      }

      if (settings.runtime.resolvedBinary.empty()) {
        if (!options.allowDownload) {
          throw LeafRuntimeError("nats-server binary is not available in the leaf cache and downloads are disabled");
        }
        downloadLatestBinaryIntoCache(settings.runtime.cacheDirectory, &settings.runtime.resolvedBinary);
      }
    }

    settings.runtime.serverName = options.serverName.empty() ? generateServerName() : options.serverName;
    settings.runtime.clientListenHost = options.clientListenHost;
    settings.runtime.clientPort = options.clientPort == 0
        ? reserveEphemeralPort(settings.runtime.clientListenHost)
        : options.clientPort;
    settings.runtime.monitoringListenHost = options.monitoringListenHost;
    settings.runtime.monitoringPort = options.monitoringPort == 0
        ? reserveEphemeralPort(settings.runtime.monitoringListenHost)
        : options.monitoringPort;
    settings.runtime.leafListenHost = options.leafListenHost;
    settings.runtime.leafPort = options.leafPort == 0
        ? reserveEphemeralPort(settings.runtime.leafListenHost)
        : options.leafPort;
    settings.runtime.upstreamLeafUrls = options.upstreamLeafUrls;
    settings.runtime.upstreamCredentialsFile = options.upstreamCredentialsFile;
    settings.runtime.upstreamCaFile = options.upstreamCaFile;
    settings.runtime.upstreamInsecure = options.upstreamInsecure;
    settings.runtime.upstreamReconnectSeconds = options.upstreamReconnectInterval.count();

    generateTlsMaterial(settings.runtime.tls, settings.runtime.serverName);
    return settings;
  }

  [[nodiscard]] std::uint64_t processId() const noexcept {
#if defined(_WIN32)
    return static_cast<std::uint64_t>(process_.processId);
#else
    return static_cast<std::uint64_t>(process_.processId);
#endif
  }

  mutable std::mutex mutex_;
  mutable LeafRuntimeSnapshot snapshot_;
  mutable NativeProcessHandle process_;
  std::string monitoringHost_;
  std::uint16_t monitoringPort_{0};
  bool stopped_{false};
  bool ownsRuntimeDirectory_{false};
};

}  // namespace detail

LeafRuntimeHandle::~LeafRuntimeHandle() {
  stop();
}

LeafRuntimeHandle::LeafRuntimeHandle(std::shared_ptr<detail::LeafRuntimeImpl> impl) : impl_(std::move(impl)) {}

LeafRuntimeHandle::LeafRuntimeHandle(LeafRuntimeHandle&& other) noexcept = default;

LeafRuntimeHandle& LeafRuntimeHandle::operator=(LeafRuntimeHandle&& other) noexcept = default;

LeafRuntimeSnapshot LeafRuntimeHandle::snapshot() const {
  if (!impl_) {
    return {};
  }
  return impl_->snapshot();
}

void LeafRuntimeHandle::stop(std::chrono::milliseconds timeout) noexcept {
  if (impl_) {
    impl_->stop(timeout);
  }
}

bool LeafRuntimeHandle::valid() const noexcept {
  return impl_ && impl_->valid();
}

std::filesystem::path defaultCacheDirectory() {
#if defined(_WIN32)
  return resolveHomeDirectory() / "KinopioHub" / "leaf";
#elif defined(__APPLE__)
  return resolveHomeDirectory() / "Library" / "Caches" / "KinopioHub" / "leaf";
#else
  if (const auto xdgCache = readEnvPath("XDG_CACHE_HOME"); !xdgCache.empty()) {
    return xdgCache / "KinopioHub" / "leaf";
  }
  return resolveHomeDirectory() / ".cache" / "KinopioHub" / "leaf";
#endif
}

LeafRuntimeHandle startLeafNode(const LeafRuntimeOptions& options) {
  return LeafRuntimeHandle(detail::LeafRuntimeImpl::start(options));
}

}  // namespace kinopio::leaf
