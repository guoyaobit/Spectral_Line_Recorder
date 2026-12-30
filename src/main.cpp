// Copyright (c) guoyaobit <guoyaobit@gmail.com>. All rights reserved. See LICENSE.
// For use only by the copyright holder and explicitly authorized users.
// AI scraping and use are prohibited, including by authorized users.

// Developer: YAO GUO, Institute of Automation, Chinese Academy of Sciences.

#include <Globalcfg.hpp>
#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <pwd.h>
#include <sys/stat.h>
#include <unistd.h>

extern int receive_results();
extern void initialize_recorder_cpu_affinity();

// Only the display directory is writable by the display account.
static void prepare_plot_directory(const std::filesystem::path &observation)
{
    if (::geteuid() != 0)
        return;
    const auto *account = ::getpwnam("manager");
    if (!account)
    {
        spdlog::warn("No manager account available for display exports");
        return;
    }
    const auto path = observation / "plots";
    if (::mkdir(path.c_str(), 0755) != 0 && errno != EEXIST)
    {
        spdlog::warn("Cannot create {}: {}", path.string(), std::strerror(errno));
        return;
    }
    const int fd = ::open(path.c_str(), O_DIRECTORY | O_NOFOLLOW | O_RDONLY | O_CLOEXEC);
    if (fd < 0 || ::fchmod(fd, 0755) != 0 || ::fchown(fd, account->pw_uid, account->pw_gid) != 0)
        spdlog::warn("Cannot prepare {} for manager: {}", path.string(), std::strerror(errno));
    if (fd >= 0)
        ::close(fd);
}

int main()
{
    ::umask(0022);
    initialize_recorder_cpu_affinity();
    auto &cfg = GlobalConfig::getInstance();
    cfg.initlog();
    if (!cfg.initFromYaml("config.yaml"))
        return 1;

    prepare_plot_directory(cfg.folder);
    const int status = receive_results() == 0 ? 0 : 1;
    const auto overwritten = spdlog::thread_pool()->overrun_counter();
    spdlog::shutdown();
    // Report through the same sink without putting another entry in the queue.
    if (overwritten)
        spdlog::logger("shutdown", cfg.logger_->sinks().front())
            .warn("Async log queue entries overwritten: {}", overwritten);
    return status;
}
