// Copyright (c) guoyaobit <guoyaobit@gmail.com>. All rights reserved. See LICENSE.
// For use only by the copyright holder and explicitly authorized users.
// AI scraping and use are prohibited, including by authorized users.

#pragma once

#include <cstdint>
#include <string>
#include <utility>
#include <vector>
#include <cmath>

#include <fitsio.h>

struct ContinuumMetadata {
    std::string object, telescope, instrument, obs_id, observer;
    double tcal = NAN;
    bool source_on = true;
    int inputs = 0;
    double ra = NAN, dec = NAN, lon = NAN, lat = NAN, height = NAN;
};

using ContinuumBands = std::vector<std::pair<double, double>>;

class ContinuumFits
{
public:
    ContinuumFits();
    ~ContinuumFits();

    bool create(const std::string &filename,
                const ContinuumMetadata &meta);

    // Explicit integration start, not centre minus half the live exposure.
    bool write(uint64_t start_ns,
               double total_power,
               double exposure_sec,
               int noise_state, uint64_t centre_ns, bool cal_mode,
               ContinuumBands &bands);

    bool needs_header() const { return m_row == 0; }

    void close();

    bool is_open() const
    {
        return m_fptr != nullptr;
    }

private:
    fitsfile *m_fptr;

    int m_status;
    uint64_t m_row;

    void write_band_header(ContinuumBands &bands);
};
