// Minimal C++ build-process adapter for the Python artifact-cache CLI.
//
// It is intentionally a thin process wrapper: a C++ code generator or build
// script can fork/exec the same local entry point used by the verification
// command.  stdout/stderr are inherited, so the JSON result and diagnostics
// are visible to the build system.  The child exit code is returned:
//
//   0  hit / committed / success
//   2  usage or destination already exists
//   3  cache miss (missing key or corrupt payload)
//   4  batch rejected by a capacity quota
//   1  other cache/I/O error
//
// Build:
//   g++ -std=c++17 -O2 examples/cpp_cache_client.cpp -o /tmp/cpp_cache_client
//
// Run with ARTIFACT_CACHE_BIN pointing at the repository entry or an
// installed console script.  Example (one shell command):
//   ARTIFACT_CACHE_BIN=/workspace/bin/artifact-cache /tmp/cpp_cache_client get --root /tmp/cache --dest /tmp/build-out --key codegen/version-header --key codegen/build-description
//
// The default keyed layout delivers:
//   /tmp/build-out/codegen/version-header/include/version.h
//   /tmp/build-out/codegen/build-description/build-description.json

#include <sys/wait.h>
#include <unistd.h>

#include <cstdlib>
#include <iostream>
#include <string>
#include <vector>

int main(int argc, char** argv) {
    if (argc < 2) {
        std::cerr << "usage: cpp_cache_client <artifact-cache CLI arguments...>\n";
        std::cerr << "Set ARTIFACT_CACHE_BIN to the artifact-cache executable.\n";
        return 2;
    }

    const char* configured = std::getenv("ARTIFACT_CACHE_BIN");
    std::string program = configured != nullptr && *configured != '\0'
                              ? std::string(configured)
                              : std::string("artifact-cache");

    std::vector<std::string> arguments;
    arguments.reserve(static_cast<std::size_t>(argc));
    arguments.push_back(program);
    for (int i = 1; i < argc; ++i) {
        arguments.emplace_back(argv[i]);
    }

    std::vector<char*> argv_posix;
    argv_posix.reserve(arguments.size() + 1);
    for (std::string& argument : arguments) {
        argv_posix.push_back(const_cast<char*>(argument.c_str()));
    }
    argv_posix.push_back(nullptr);

    pid_t child = fork();
    if (child < 0) {
        std::perror("fork");
        return 1;
    }

    if (child == 0) {
        execvp(program.c_str(), argv_posix.data());
        std::perror("execvp(artifact-cache)");
        _exit(127);
    }

    int status = 0;
    if (waitpid(child, &status, 0) < 0) {
        std::perror("waitpid");
        return 1;
    }
    if (WIFEXITED(status)) {
        return WEXITSTATUS(status);
    }
    if (WIFSIGNALED(status)) {
        std::cerr << "artifact-cache killed by signal " << WTERMSIG(status) << '\n';
        return 1;
    }
    return 1;
}
