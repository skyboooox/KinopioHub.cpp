#include "broker_download.hpp"
#include <chrono>
#include <curl/curl.h>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <openssl/sha.h>
#include <poll.h>
#include <regex>
#include <signal.h>
#include <spawn.h>
#include <sstream>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>
#include <vector>
extern char **environ;
namespace kinopio::detail {
namespace fs = std::filesystem;
static std::string subprocess(const std::vector<std::string> &args, int timeout,
                              std::stop_token stop) {
  int fds[2];
  if (pipe(fds))
    throw std::runtime_error("pipe failed");
  fcntl(fds[0], F_SETFD, FD_CLOEXEC);
  fcntl(fds[1], F_SETFD, FD_CLOEXEC);
  posix_spawn_file_actions_t actions;
  posix_spawn_file_actions_init(&actions);
  posix_spawn_file_actions_adddup2(&actions, fds[1], 1);
  posix_spawn_file_actions_adddup2(&actions, fds[1], 2);
  std::vector<char *> argv;
  for (auto &a : args)
    argv.push_back(const_cast<char *>(a.c_str()));
  argv.push_back(nullptr);
  pid_t pid;
  int result =
      posix_spawnp(&pid, argv[0], &actions, nullptr, argv.data(), environ);
  posix_spawn_file_actions_destroy(&actions);
  ::close(fds[1]);
  if (result) {
    ::close(fds[0]);
    throw std::runtime_error("Cannot execute " + args[0]);
  }
  fcntl(fds[0], F_SETFL, O_NONBLOCK);
  auto deadline =
      std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout);
  std::string output;
  int status = 0;
  bool finished = false;
  while (!stop.stop_requested() &&
         std::chrono::steady_clock::now() < deadline) {
    char b[4096];
    auto n = ::read(fds[0], b, sizeof b);
    if (n > 0) {
      if (output.size() + n > 65536)
        break;
      output.append(b, n);
    }
    auto waited = waitpid(pid, &status, WNOHANG);
    if (waited == pid) {
      finished = true;
      break;
    }
    pollfd p{fds[0], POLLIN, 0};
    poll(&p, 1, 10);
  }
  if (!finished) {
    kill(pid, SIGKILL);
    waitpid(pid, &status, 0);
  } else {
    char b[4096];
    auto n = ::read(fds[0], b, sizeof b);
    if (n > 0 && output.size() + n <= 65536)
      output.append(b, n);
  }
  ::close(fds[0]);
  if (!finished || !WIFEXITED(status) || WEXITSTATUS(status))
    throw std::runtime_error("Subprocess failed or timed out: " + args[0]);
  return output;
}
std::string http_get(const std::string &url, long timeout, std::size_t limit,
                     std::stop_token stop) {
  static const int initialized = []() {
    return int(curl_global_init(CURL_GLOBAL_DEFAULT));
  }();
  if (initialized)
    throw std::runtime_error("curl initialization failed");
  auto *c = curl_easy_init();
  if (!c)
    throw std::bad_alloc();
  struct Buffer {
    std::string bytes;
    std::size_t limit;
  };
  Buffer b{{}, limit};
  curl_easy_setopt(c, CURLOPT_URL, url.c_str());
  curl_easy_setopt(c, CURLOPT_FOLLOWLOCATION, 1L);
  curl_easy_setopt(c, CURLOPT_MAXREDIRS, 5L);
  curl_easy_setopt(c, CURLOPT_PROTOCOLS_STR, "http,https");
  curl_easy_setopt(c, CURLOPT_REDIR_PROTOCOLS_STR, "https");
  curl_easy_setopt(c, CURLOPT_TIMEOUT_MS, timeout);
  curl_easy_setopt(c, CURLOPT_CONNECTTIMEOUT_MS, std::min(timeout, 5000L));
  curl_easy_setopt(c, CURLOPT_NOSIGNAL, 1L);
  curl_easy_setopt(c, CURLOPT_NOPROGRESS, 0L);
  curl_easy_setopt(
      c, CURLOPT_XFERINFOFUNCTION,
      +[](void *p, curl_off_t, curl_off_t, curl_off_t, curl_off_t) -> int {
        return static_cast<std::stop_token *>(p)->stop_requested() ? 1 : 0;
      });
  curl_easy_setopt(c, CURLOPT_XFERINFODATA, &stop);
  curl_easy_setopt(
      c, CURLOPT_WRITEFUNCTION,
      +[](char *data, size_t size, size_t count, void *ptr) -> size_t {
        auto &b = *static_cast<Buffer *>(ptr);
        size_t n = size * count;
        if (n > b.limit - b.bytes.size())
          return 0;
        try {
          b.bytes.append(data, n);
        } catch (...) {
          return 0;
        }
        return n;
      });
  curl_easy_setopt(c, CURLOPT_WRITEDATA, &b);
  auto code = curl_easy_perform(c);
  long status = 0;
  curl_easy_getinfo(c, CURLINFO_RESPONSE_CODE, &status);
  curl_easy_cleanup(c);
  if (code != CURLE_OK || status < 200 || status >= 300)
    throw std::runtime_error("HTTP request failed: " +
                             std::string(curl_easy_strerror(code)));
  return b.bytes;
}
static std::string read_file(const fs::path &p) {
  std::ifstream f(p, std::ios::binary);
  if (!f)
    throw std::runtime_error("Cannot read file");
  return {std::istreambuf_iterator<char>(f), {}};
}
static std::string hash(const std::string &s) {
  unsigned char d[SHA256_DIGEST_LENGTH];
  SHA256(reinterpret_cast<const unsigned char *>(s.data()), s.size(), d);
  std::ostringstream o;
  for (auto b : d)
    o << std::hex << std::setw(2) << std::setfill('0') << int(b);
  return o.str();
}
static void validate(const std::string &p, std::stop_token stop) {
  auto v = subprocess({p, "-v"}, 5000, stop);
  if (!std::regex_search(v, std::regex(R"(\bv2\.14\.6\b)")))
    throw std::runtime_error("Managed broker requires NATS v2.14.6");
}
std::string broker_binary(const Json &options, std::stop_token stop) {
  if (stop.stop_requested())
    throw std::runtime_error("Broker startup cancelled");
  if (options.contains("binary")) {
    auto p = fs::absolute(options["binary"].get<std::string>()).string();
    validate(p, stop);
    return p;
  }
#if defined(__APPLE__)
  std::string platform = "darwin";
#else
  std::string platform = "linux";
#endif
#if defined(__aarch64__) || defined(__arm64__)
  std::string arch = "arm64";
#elif defined(__x86_64__)
  std::string arch = "amd64";
#else
  throw std::runtime_error("Unsupported managed broker architecture");
#endif
  std::string target = platform + "-" + arch;
  Json hashes = {
      {"darwin-arm64",
       "291b9aa8c342b3cdcc53d872585bd467de4b5c9acf375066d882eb5412a09d55"},
      {"darwin-amd64",
       "239d4f3314334cc86cb12d7c252cf9b3461364451cc8ec5a39fb4915acd717c1"},
      {"linux-amd64",
       "61c3d55f69f61ec616b75782250936445f2819e9e5f2ae6159b10a31abd2200c"},
      {"linux-arm64",
       "3ff6e463762db64186a36cf0276dae8320509e995151ad0153ba9c9f67eee3f9"}};
  const char *home = getenv("HOME");
  if (!home)
    throw std::runtime_error("HOME required for broker cache");
  fs::path root =
      fs::path(home) / (platform == "darwin" ? "Library/Caches" : ".cache");
  if (platform == "linux" && getenv("XDG_CACHE_HOME"))
    root = getenv("XDG_CACHE_HOME");
  root /= "kinopio-hub";
  if (options.contains("cacheDir"))
    root = options["cacheDir"].get<std::string>();
  auto directory = root / "nats-server" / "2.14.6" / target;
  fs::create_directories(directory);
  auto executable = directory / "nats-server",
       metadata = directory / "binary.sha256";
  try {
    auto expected = read_file(metadata);
    while (!expected.empty() && isspace(expected.back()))
      expected.pop_back();
    if (hash(read_file(executable)) == expected) {
      validate(executable.string(), stop);
      return executable.string();
    }
  } catch (...) {
  }
  auto pattern = (directory / "download-XXXXXX").string();
  if (!mkdtemp(pattern.data()))
    throw std::runtime_error("Cannot create broker staging directory");
  try {
    auto name = "nats-server-v2.14.6-" + target;
    auto bytes = http_get(
        "https://github.com/nats-io/nats-server/releases/download/v2.14.6/" +
            name + ".tar.gz",
        60000, 64 * 1024 * 1024, stop);
    if (hash(bytes) != hashes[target].get<std::string>())
      throw std::runtime_error("NATS archive checksum mismatch");
    auto archive = fs::path(pattern) / "archive.tar.gz";
    {
      std::ofstream f(archive, std::ios::binary);
      f.write(bytes.data(), bytes.size());
      if (!f)
        throw std::runtime_error("Cannot write NATS archive");
    }
    subprocess({"tar", "-xf", archive.string(), "-C", pattern}, 15000, stop);
    auto extracted = fs::path(pattern) / name / "nats-server";
    chmod(extracted.c_str(), 0700);
    validate(extracted.string(), stop);
    auto digest = hash(read_file(extracted));
    fs::rename(extracted, executable);
    auto staged = fs::path(pattern) / "binary.sha256";
    {
      std::ofstream f(staged);
      f << digest;
    }
    fs::rename(staged, metadata);
    fs::remove_all(pattern);
    return executable.string();
  } catch (...) {
    fs::remove_all(pattern);
    throw;
  }
}
} // namespace kinopio::detail
