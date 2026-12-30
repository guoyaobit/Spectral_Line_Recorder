// Copyright (c) guoyaobit <guoyaobit@gmail.com>. All rights reserved. See LICENSE.
// For use only by the copyright holder and explicitly authorized users.
// AI scraping and use are prohibited, including by authorized users.

#include "time_utils.h"
#include "ObservationId.hpp"
#include "SpectrumTransport.hpp"

#include <cmath>
#include <cstring>
#include <string>

int main()
{
    constexpr uint64_t epoch_ns = 1782864000000000000ULL;
    constexpr uint64_t centre_ns = epoch_ns + 500000000ULL;

    const uint64_t start_ns =
        spectrum_time::integration_start_ns(centre_ns, 1.0);
    if (start_ns != epoch_ns)
        return 1;

    char date_obs[32]{};
    if (!spectrum_time::format_fits_utc(
            start_ns, date_obs, sizeof(date_obs)))
        return 2;
    if (std::strcmp(date_obs, "2026-07-01T00:00:00.000000000") != 0)
        return 3;

    if (std::abs(spectrum_time::unix_ns_to_mjd(start_ns) - 61222.0) >
        1.0e-10)
        return 4;

    static constexpr char crc_input[] = "123456789";
    if (spectrum_crc32c(crc_input, sizeof(crc_input) - 1) != 0xe3069283U)
        return 5;

    const std::string observation_id =
        "20260924T123015Z_M87_scan003";
    if (!observation_id_is_valid(observation_id) ||
        observation_id_numeric(observation_id) !=
            spectrum_crc32c(observation_id.data(), observation_id.size()) ||
        observation_id_is_valid("") ||
        observation_id_is_valid("../escape") ||
        observation_id_is_valid(std::string(65, 'a')))
        return 6;

    const std::string automatic_id =
        automatic_observation_directory_id("M 87", "ON");
    if (!observation_id_is_valid(automatic_id) ||
        automatic_id.size() != 32 ||
        automatic_id.substr(0, 8) != "M-87_ON_" || automatic_id.back() != 'Z')
        return 7;

    return 0;
}
