#pragma once

#include <cerrno>
#include <filesystem>
#include <initializer_list>
#include <spawn.h>
#include <string>
#include <sys/wait.h>
#include <system_error>
#include <unistd.h>
#include <vector>

inline int runPythonHelper(const char *filename, std::initializer_list<const char *> arguments,
                           int fromFd = -1, int toFd = -1) {
    const auto script = std::filesystem::read_symlink("/proc/self/exe").parent_path() / filename;
    std::vector<char *> argv{const_cast<char *>("python3"), const_cast<char *>(script.c_str())};
    for (const auto *argument : arguments) argv.push_back(const_cast<char *>(argument));
    argv.push_back(nullptr);

    posix_spawn_file_actions_t actions;
    int error = posix_spawn_file_actions_init(&actions);
    pid_t pid;
    if (!error) {
        if (fromFd >= 0) error = posix_spawn_file_actions_adddup2(&actions, fromFd, toFd);
        if (!error) error = posix_spawnp(&pid, argv[0], &actions, nullptr, argv.data(), environ);
        posix_spawn_file_actions_destroy(&actions);
    }
    if (error)
        throw std::system_error(error, std::generic_category(), std::string("launch ") + filename);

    int status;
    while (waitpid(pid, &status, 0) < 0) {
        if (errno != EINTR)
            throw std::system_error(errno, std::generic_category(), std::string("wait for ") + filename);
    }
    return WIFEXITED(status) ? WEXITSTATUS(status) : -1;
}
