// Copyright (c) guoyaobit <guoyaobit@gmail.com>. All rights reserved. See LICENSE.
// For use only by the copyright holder and explicitly authorized users.
// AI scraping and use are prohibited, including by authorized users.

#pragma once

#include <iomanip>
#include <locale>
#include <sstream>
#include <string>

inline std::string frequency_filename_mhz(double frequency_hz)
{
    std::ostringstream stream;
    stream.imbue(std::locale::classic());
    stream << std::fixed << std::setprecision(6) << frequency_hz / 1e6;
    std::string value = stream.str();
    value.erase(value.find_last_not_of('0') + 1);
    if (value.back() == '.')
        value.pop_back();
    return value;
}
