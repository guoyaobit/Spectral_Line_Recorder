// Copyright (c) guoyaobit <guoyaobit@gmail.com>. All rights reserved. See LICENSE.
// For use only by the copyright holder and explicitly authorized users.
// AI scraping and use are prohibited, including by authorized users.

#include "ContinuumFits.h"
#include "time_utils.h"

#include <algorithm>
#include <cstdio>
#include <cstdlib>

ContinuumFits::ContinuumFits()
    : m_fptr(nullptr),
      m_status(0),
      m_row(0)
{
}

ContinuumFits::~ContinuumFits()
{
    close();
}
bool ContinuumFits::create(const std::string &filename,
                           const ContinuumMetadata &meta)
{
    close();

    m_status = 0;
    m_row = 0;

    if (filename.empty() || filename.front() == '!')
        return false;

    fits_create_file(
        &m_fptr,
        filename.c_str(),
        &m_status);

    if (m_status)
    {
        fits_report_error(stderr, m_status);
        m_fptr = nullptr;
        return false;
    }

    // Primary HDU
    fits_create_img(
        m_fptr,
        BYTE_IMG,
        0,
        nullptr,
        &m_status);

    if (m_status)
    {
        fits_report_error(stderr, m_status);
        close();
        return false;
    }

    const auto text = [&](const char *key, const std::string &value) {
        if (!value.empty())
            fits_update_key_longstr(m_fptr, key, value.c_str(), nullptr, &m_status);
    };
    const auto number = [&](const char *key, double value, const char *comment) {
        if (std::isfinite(value))
            fits_update_key(m_fptr, TDOUBLE, key, &value, comment, &m_status);
    };
    text("OBJECT", meta.object);
    text("OBSERVER", meta.observer);
    number("TCAL", meta.tcal, "[K] Effective calibration temperature");
    text("TELESCOP", meta.telescope);
    text("INSTRUME", meta.instrument);
    text("OBSID", meta.obs_id);
    text("SRCSTATE", meta.source_on ? "ON" : "OFF");
    text("OBSMODE", "CONTINUUM");
    int inputs = meta.inputs;
    fits_update_key(m_fptr, TINT, "NINPUTS", &inputs, "Required subband/beam inputs per row", &m_status);
    if (std::isfinite(meta.ra) || std::isfinite(meta.dec)) text("RADESYS", "ICRS");
    number("RA", meta.ra, "[deg] Pointing right ascension");
    number("DEC", meta.dec, "[deg] Pointing declination");
    number("SITELONG", meta.lon, "[deg] East longitude");
    number("SITELAT", meta.lat, "[deg] Latitude");
    number("SITEELEV", meta.height, "[m] Elevation");

    char timesys[] = "UTC";
    fits_update_key(
        m_fptr,
        TSTRING,
        "TIMESYS",
        timesys,
        "Time scale for timestamps",
        &m_status);

    /*
     * Continuum Binary Table
     */
    char *ttype[] =
    {
        const_cast<char *>("TIME"),
        const_cast<char *>("EXPOSURE"),
        const_cast<char *>("DATA"),
        const_cast<char *>("CAL_ON")
    };

    char *tform[] =
    {
        const_cast<char *>("1D"),
        const_cast<char *>("1D"),
        const_cast<char *>("1D"),
        const_cast<char *>("1J")
    };

    char *tunit[] =
    {
        const_cast<char *>("d"),
        const_cast<char *>("s"),
        const_cast<char *>(""),
        const_cast<char *>("")
    };

    char extname[] = "CONTINUUM";

    fits_create_tbl(
        m_fptr,
        BINARY_TBL,
        0,
        4,
        ttype,
        tform,
        tunit,
        extname,
        &m_status);

    if (m_status)
    {
        fits_report_error(stderr, m_status);
        close();
        return false;
    }

    /*
     * Continuum data:
     *
     * NCHAN    = 1
     * NPOL     = 1
     * NSUBBAND = 1
     */
    double zero = 0;
    fits_update_key(m_fptr, TDOUBLE, "MJDREF", &zero, "TIME is absolute MJD", &m_status);
    fits_update_key(m_fptr, TSTRING, "TIMEUNIT", tunit[0], "Unit of TIME", &m_status);
    fits_update_key(m_fptr, TDOUBLE, "TIMEPIXR", &zero, "Window start", &m_status);
    int nchan = 1;
    int npol = 1;
    int nsubband = 1;

    fits_update_key(
        m_fptr,
        TINT,
        "NCHAN",
        &nchan,
        "Continuum channel",
        &m_status);

    fits_update_key(
        m_fptr,
        TINT,
        "NPOL",
        &npol,
        "Total power",
        &m_status);

    fits_update_key(
        m_fptr,
        TINT,
        "NSUBBAND",
        &nsubband,
        "Aggregated continuum",
        &m_status);

    fits_update_key(
        m_fptr,
        TSTRING,
        "TIMESYS",
        timesys,
        "Time scale for TIME",
        &m_status);

    if (m_status)
    {
        fits_report_error(stderr, m_status);
        close();
        return false;
    }

    fits_flush_file(m_fptr, &m_status);

    return m_status == 0;
}

// Merge overlapping RF bands so two beams do not double the bandwidth.
void ContinuumFits::write_band_header(ContinuumBands &bands)
{
    if (bands.empty()) return;
    for (const auto &[lo, hi] : bands)
        if (!std::isfinite(lo) || !std::isfinite(hi) || hi <= lo) return;
    std::sort(bands.begin(), bands.end());
    double low = bands.front().first, high = bands.front().second;
    double width = high - low;
    bool contiguous = true;
    for (const auto &[lo, hi] : bands) {
        if (lo > high) contiguous = false;
        if (hi > high) width += hi - std::max(high, lo);
        high = std::max(high, hi);
    }
    fits_update_key(m_fptr, TSTRING, "FREQTYPE", const_cast<char *>("RF"), nullptr, &m_status);
    fits_update_key(m_fptr, TDOUBLE, "FREQMIN", &low, "[Hz] Lowest input edge", &m_status);
    fits_update_key(m_fptr, TDOUBLE, "FREQMAX", &high, "[Hz] Highest input edge", &m_status);
    fits_update_key(m_fptr, TDOUBLE, "BANDWID", &width, "[Hz] Union of input bands", &m_status);
    if (contiguous) {
        double centre = low + width / 2;
        fits_update_key(m_fptr, TDOUBLE, "OBSFREQ", &centre, "[Hz] RF band centre", &m_status);
    }
}

bool ContinuumFits::write(uint64_t start_ns,
                          double total_power,
                          double exposure_sec,
                          int noise_state, uint64_t centre_ns, bool cal_mode,
                          ContinuumBands &bands)
{
    if (m_fptr == nullptr || centre_ns <= start_ns)
        return false;

    m_status = 0;

    double time_mjd = spectrum_time::unix_ns_to_mjd(start_ns);

    if (m_row == 0)
    {
        char date_obs[32]{};
        if (!spectrum_time::format_fits_utc(
                start_ns, date_obs, sizeof(date_obs)))
            return false;

        int table_hdu = 0;
        fits_get_hdu_num(m_fptr, &table_hdu);
        fits_movabs_hdu(m_fptr, 1, nullptr, &m_status);

        // Sender truncates the half-window to whole nanoseconds.
        double window_sec = 2.0 * (centre_ns - start_ns) / 1e9;
        char sync[] = "SYNC", off[] = "OFF";
        fits_update_key(m_fptr, TSTRING, "CAL_MODE", cal_mode ? sync : off,
                        "Noise diode switching mode", &m_status);
        write_band_header(bands);
        fits_update_key(
            m_fptr, TDOUBLE, "INTTIME", &window_sec,
            "[s] VDIF window duration, not live exposure", &m_status);
        fits_update_key(
            m_fptr, TSTRING, "DATE-OBS", date_obs,
            "UTC observation start", &m_status);
        fits_update_key_dbl(
            m_fptr, "MJD-OBS", time_mjd, 16,
            "UTC observation start [MJD]", &m_status);

        fits_movabs_hdu(m_fptr, table_hdu, nullptr, &m_status);
        if (m_status)
        {
            fits_report_error(stderr, m_status);
            return false;
        }
    }

    ++m_row;

    /*
     * TIME
     */
    fits_write_col(
        m_fptr,
        TDOUBLE,
        1,
        static_cast<long>(m_row),
        1,
        1,
        const_cast<double *>(&time_mjd),
        &m_status);

    /*
     * EXPOSURE
     */
    fits_write_col(
        m_fptr,
        TDOUBLE,
        2,
        static_cast<long>(m_row),
        1,
        1,
        &exposure_sec,
        &m_status);

    /*
     * DATA
     *
     * 连续谱：
     *
     * DATA = total_power
     */
    fits_write_col(
        m_fptr,
        TDOUBLE,
        3,
        static_cast<long>(m_row),
        1,
        1,
        &total_power,
        &m_status);

    /*
     * CAL_ON
     */
    fits_write_col(
        m_fptr,
        TINT,
        4,
        static_cast<long>(m_row),
        1,
        1,
        &noise_state,
        &m_status);
    fits_flush_file(m_fptr, &m_status);
    if (m_status)
    {
        fits_report_error(stderr, m_status);
        return false;
    }

    return true;
}
void ContinuumFits::close()
{
    if (m_fptr == nullptr)
        return;

    int status = 0;

    fits_close_file(
        m_fptr,
        &status);

    if (status)
        fits_report_error(stderr, status);

    m_fptr = nullptr;
}
