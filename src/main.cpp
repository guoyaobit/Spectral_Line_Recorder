// Developer: YAO GUO, Institute of Automation, Chinese Academy of Sciences.

#include <Globalcfg.hpp>

extern int receive_results();
extern void initialize_recorder_cpu_affinity();

int main()
{
    initialize_recorder_cpu_affinity();
    auto &cfg = GlobalConfig::getInstance();
    cfg.initlog();
    if (!cfg.initFromYaml("config.yaml"))
        return 1;

    const int status = receive_results() == 0 ? 0 : 1;
    const auto overwritten = spdlog::thread_pool()->overrun_counter();
    spdlog::shutdown();
    // Report through the same sink without putting another entry in the queue.
    if (overwritten)
        spdlog::logger("shutdown", cfg.logger_->sinks().front())
            .warn("Async log queue entries overwritten: {}", overwritten);
    return status;
}
