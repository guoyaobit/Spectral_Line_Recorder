# Spectral Line Recorder

The recorder accepts complete spectral or continuum results over ZeroMQ/TCP
and writes SDFITS output. Every unique entry in `result_ports` opens one PULL
endpoint. Start Recorder before the processing servers. Their non-blocking
PUSH sockets discard results while disconnected and resume sending after
they connect. Each logical window has a
send high-water mark of one, so at most one already queued result can survive a
mid-run disconnect.

## Current data format

Processing nodes supply RF frequencies in Hz; new files use `FREQTYPE=RF`.
Recorder does not apply an LO or sideband conversion. Its current spectral
payload is four accumulated products per channel: XX, YY, Re(X)*Im(Y),
Im(X)*Re(Y), not full Stokes I/Q/U/V. There is no selectable `output_type`.
The 103-byte spectrum header remains version 3.

Native SDFITS keeps products fastest in DATA, with
`TDIM=(NPOL,NSUBBAND,NCHAN,1,1)`, `CTYPE1=CORRPROD`, and the first RF channel
centre in row `CRVAL3` (`CRPIX3=1`). Raw power is not in kelvin or Jy.
See [SDFITS_REDUCTION.md](SDFITS_REDUCTION.md) for calibration and the
`--obsfreq-reference band-center` frequency convention. Historical IF files
need their actual receiver setup; the RF label change does not rewrite old files.

## Observation directory

With a system controller, set `Observation_ID` in Recorder and every processing
node to the same value. Spectral-line and continuum modes write beneath
`Storage_folder/<Observation_ID>/`; Recorder does not alter the ID or append a
timestamp. The controller must write a new ID before each new observation.
If a spectral-line or continuum output file already exists, Recorder logs a
warning once and skips that output for the rest of the run. The existing file
is preserved.
The ID must contain 1-64 ASCII letters, digits, `.`, `_`, or `-`, and must not
be `.` or `..`. Incoming messages are accepted only when the CRC32C value in
`spectrum_header.obs_id` matches this configured ID.

Without a controller, omit `Observation_ID`, leave it null, or set it to an
empty string on both sides. Processing nodes then send `obs_id=0`; Recorder
accepts `obs_id=0` and creates a readable UTC directory containing the
target and pointing state, for example
`Storage_folder/M87_ON_2026-09-25_14-30-12.317Z/`. Unsafe target-name characters
are normalized for use in a path. Long target names are truncated to keep the name within 64 characters, preserving the timestamp and ON/OFF state. The generated folder name is local storage
metadata and is not sent back to processing nodes.

```yaml
Observation_ID: 20260924T123015Z_M87_scan003
Storage_folder: /data
```

## Offline SDFITS ON/OFF reduction

`make_class_onoff.py` combines one source ON scan and one reference OFF scan
into a single CLASS-readable FITS spectrum. It supports exposure-normalized
integration, XX or YY selection, noise-diode calibration, LSRK radio velocity,
Hanning/boxcar/Gaussian smoothing, and separate Python frequency and velocity
plots.

Install the Python dependencies and inspect the command-line options with:

```sh
python -m pip install -r requirements-sdfits.txt
python make_class_onoff.py --help
```

New files use `FREQTYPE=RF`: processing nodes must supply radio frequencies,
which Recorder stores without LO or sideband conversion. Do not add the LO
again when reducing these files. For historical IF files only, supply
`--lo-mhz`, `--if-start-mhz`, `--if-stop-mhz`, and the correct sideband. Supply
`--date-obs` in UTC when the input header does not contain the true observing
time.

The script does not perform baseline subtraction. See
[`SDFITS_REDUCTION.md`](SDFITS_REDUCTION.md) for calibration equations,
frequency and time metadata requirements, CLASS plotting commands, a complete
NH3(1,1) example, and the validation checklist.

## Local deployment on STORAGE

Run from this checkout on Debian or Ubuntu between observations. Stop
compute senders and any manually started Recorder first. Use root or a sudo-capable account.

```sh
bash deploy_local.sh
```

Use `bash deploy_local.sh --skip-deps` to skip APT when dependencies are installed.
The script builds and tests before stopping the installed service. It installs
the executable and FITS template under `/opt/Spectral_Line_Recorder`, updates the systemd
unit and leaves the service stopped with the existing boot policy.
Every local deployment, including `--skip-deps`, uses `config.yaml` from the
directory where you run the command. Missing, empty or unreadable files stop
deployment before installation. A changed installed configuration is backed
up as `config.yaml.~1~`, `config.yaml.~2~`, etc. No hostname lookup is used.
Run `git pull --ff-only`
and repeat the command to upgrade. Check the installed configuration and
data mounts before starting Recorder, then start the compute senders.

```sh
sudo systemctl start spectral-line-recorder
sudo systemctl status spectral-line-recorder --no-pager -l
```

This installs Recorder only. Display tools and log collection are separate.

## Deploy with Ansible

Use `../Spectral_line/ansible/deploy.yml` on the controller. See the Storage node
section in `../Spectral_line/ansible/README.md` for deployment instructions.
On the controller, keep both checkouts under the same parent directory.
Update the local Recorder checkout to the intended version before deployment.
The playbook uses the local files and does not fetch from GitHub.

Run from the `Spectral_line` repository root between scans. The inventory
must list STORAGE in `store_node` or `spectral_line_storage_servers`.
Stop the compute senders before upgrading Recorder.

```sh
ansible-playbook -i ansible/inventory.yml ansible/deploy.yml --tags recorder
```

Use `--tags storage` to include display tools, or `--tags storage_tools`
to update only those tools without stopping Recorder. An unfiltered deployment
also updates the compute nodes. For a different Recorder checkout, append
`-e spectral_line_recorder_source_dir=/absolute/path/to/Spectral_Line_Recorder`.

Ansible compiles and tests Recorder on STORAGE before stopping the installed
service. It replaces the executable, FITS template and systemd unit, reloads
systemd and leaves Recorder stopped. An existing
`/opt/Spectral_Line_Recorder/config.yaml` is preserved. On a new installation,
review the copied configuration before starting the service.

On STORAGE, verify the mounted data volume, result ports, observation mode
and observation ID. Start Recorder and confirm a new startup message for each
configured port before starting the compute nodes.

```sh
sudo systemctl start spectral-line-recorder
sudo systemctl status spectral-line-recorder --no-pager -l
sudo journalctl -u spectral-line-recorder -n 30 --no-pager
```

At scan end, stop the compute nodes first, then run
`sudo systemctl stop spectral-line-recorder` on STORAGE. The compute cluster's
`service-control.sh` does not control Recorder.

## Manage with systemd

The supplied system service uses systemd's default root account; no new user
or group is required. After building, install the runtime files from the
repository root (these commands are for a fresh installation):

```sh
sudo install -d -m 0755 /opt/Spectral_Line_Recorder/build
sudo install -m 0755 build/7mm_recorder /opt/Spectral_Line_Recorder/build/7mm_recorder
sudo install -m 0640 config.yaml vegas_SDFITS_template.txt /opt/Spectral_Line_Recorder/
sudo install -m 0644 systemd/spectral-line-recorder.service /etc/systemd/system/
sudo systemctl daemon-reload
```

New observations use directories with mode 0755 and files with mode 0644.
When running as root, Recorder prepares the plots subdirectory for the
existing manager account. No user is created. Raw files remain owned by
the recorder account. Existing observations retain their permissions.

On upgrades, stop the service before replacing the executable, and preserve
the deployed `config.yaml`.
The working directory must remain the installation directory: Recorder reads
both configuration and the FITS template there. Systemd captures console logs in the journal.

The Ansible Recorder deployment installs persistent journald storage and
archives new service messages to `/var/log/spectral-line/recorder.log`.
The project timer checks rotation every 10 minutes. Use
`systemctl list-timers spectral-line-logrotate.timer` to verify the schedule.
Each file rotates daily or at the first check above 128 MiB. Retention is
up to 1024 rotated files per log and 365 days. Monitor disk space separately.

`Debug: false` (the default) selects info and higher levels. Set `Debug: true`
to include debug messages on the next start. Existing configurations retain
their settings during deployment.

For manual installations, the following commands configure only journald.
The policy applies to the whole host journal. The configured
limits are 64 GiB total, 10 GiB free-space target, and 365 days of retention.
Files rotate at 128 MiB or after one day, with a file-count limit of 1024.
Space and file-count limits can shorten retention.

~~~sh
sudo install -D -m 0644 systemd/90-spectral-line-journal.conf /etc/systemd/journald.conf.d/90-spectral-line-journal.conf
sudo systemctl restart systemd-journald
sudo journalctl --flush
sudo journalctl --disk-usage
~~~

Before starting, edit `/opt/Spectral_Line_Recorder/config.yaml` and verify that
`Storage_folder` (default `/data`) is mounted and writable by root. No account
creation or ownership changes are needed. Root may still be restricted by
network filesystem permissions such as NFS root squashing. Update the unit's
`RequiresMountsFor` with `systemctl edit` if storage is on another mount.

After updating the unit on an existing installation, reinstall it and reload:

```sh
sudo install -m 0644 systemd/spectral-line-recorder.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl reset-failed spectral-line-recorder
```

```sh
sudo systemctl start spectral-line-recorder
sudo systemctl status spectral-line-recorder --no-pager -l
sudo journalctl -u spectral-line-recorder -f
sudo systemctl stop spectral-line-recorder
```

The unit deliberately uses `Restart=no`: a crash must remain visible, and an
unattended restart must not start a new manual observation. Boot startup is
opt-in with `sudo systemctl enable spectral-line-recorder`; it is not enabled
by installation. Configuration changes require stopping and starting the
service. Recorder and a manually started copy must not run on the same ports.

Stop the compute nodes first, then stop Recorder. SIGTERM and Ctrl+C let
each input drain until 50 ms of inactivity or a 500 ms limit. Recorder then
finishes queued writes and closes the FITS files. The service allows 10 s
for shutdown before forced termination. Transport has no disk acknowledgement.
Check the logs for drops, write errors and forced stops before using the data.

## Result ports

`result_ports` is only the set of TCP endpoints on which Recorder listens. It
may contain one or more arbitrary, unique, non-contiguous ports, and list order
has no meaning. A processing server's `subbands[].port` selects any one of
these endpoints. Multiple subbands, beams, servers, or windows may share the
same port.

Recorder does not derive data identity from the TCP port. It validates the
transport envelope and reads the global `subband_id`, `beam_id`, and
`window_id` from `spectrum_header`; these fields select the independent output
file and continuum input. Therefore changing or sharing destination ports does
not merge different results. Port changes require configuration changes only,
not recompilation.

## Continuum aggregation

In continuum mode each processing server sends one `float` scalar for every
physical-subband/beam input and integration. The receiver groups results by
the exact transmitted VDIF window start and noise state. ON and OFF may
share the same TIME. Their centre timestamps are checked within each group
with a 1 microsecond tolerance. Its identity is `(global subband ID, beam ID)`, so duplicates are
not counted twice. Power is accumulated in `double` precision and written only
when `continuum_inputs` unique values have arrived.

For all eight servers, `continuum_inputs` is `8 * 4 * 2 = 64`; for two enabled
servers it is 16. Non-finite values, inconsistent exposure/noise states, and
incomplete integrations are discarded. An incomplete integration times out
after five seconds; the recorder never writes a partial continuum sum.

### Continuum FITS headers

Each observation produces `tp.fits` with the original TIME, EXPOSURE, DATA and
CAL_ON columns. TIME is UTC MJD at the window start. The primary header
uses object, source_on, Observation_ID (when set), and sdfits_metadata
for the source, telescope, instrument, optional ICRS pointing and site.
Optional sdfits_metadata.observer and sdfits_metadata.tcal_k supply OBSERVER
and TCAL (effective temperature of the combined signal in K). Omit tcal_k
unless this calibration is known. NINPUTS counts subband/beam contributions. NSUBBAND=1 in the CONTINUUM
extension describes the single aggregated output.

The first complete group supplies DATE-OBS, MJD-OBS, CAL_MODE and INTTIME.
INTTIME is twice the transmitted centre minus start difference in seconds
(1 ns shorter for an odd nanosecond window). EXPOSURE remains the live
time of each state. RF edges FREQMIN/FREQMAX and BANDWID in Hz describe
the union of valid input bands in that group, counting overlapping beams
once. OBSFREQ is present only for contiguous coverage. Keep the input
mapping and window settings fixed throughout the observation.

## Build

On Debian or Ubuntu install the build dependencies, including ZeroMQ:

```sh
sudo apt install build-essential meson ninja-build pkg-config \
  libcfitsio-dev libspdlog-dev libyaml-cpp-dev libzmq3-dev
meson setup build --buildtype=release
ninja -C build
```

The result transport no longer requires a DPDK-bound NIC. The storage address
must belong to a kernel-managed interface, such as the 100G SR-IOV VF used by
the processing servers. Allow every configured `result_ports` value through
the host firewall.

For an existing Meson build directory, use `meson setup --reconfigure build`
before rebuilding when needed. Rebuild after writer source changes; updating
configuration or the service unit alone does not update an installed binary.

Transport version 2 removes message CRC32C calculation and validation. Update the sender and Recorder together; transport version 1 is rejected. The one-time Observation_ID hash is unchanged.

Each message contains a 24-byte transport envelope and a 103-byte version-3
`spectrum_header`, and one complete result payload. The receiver checks the
transport version, reserved field, server/subband mapping, payload size, and sequence number before a
result can enter a Writer queue. A full Writer queue drops the complete result
and records the drop; partial SDFITS rows are never written.

Version 3 adds an explicit integration start timestamp. Only spectral-line
processing applies the PFB delay correction to the current output.
The centre timestamp refers to the common window, including blanked time.
`EXPOSURE` remains the accumulated live time; blanked periods
and the other noise state are excluded. SDFITS `TIME` and the initial
`DATE-OBS`/`MJD-OBS`/`STTMJD` use the explicit start, even when a calibration
integration spans several switching cycles. Continuum output uses the same
explicit start. Sender and Recorder must be upgraded together; v2 is rejected.

On Linux the recorder reads its allowed process CPU mask and assigns separate
cores to the main thread, the ZeroMQ I/O pool, each configured PULL endpoint,
and each SDFITS Writer. With the default eight-port spectral configuration this
uses 25 cores; using fewer listening ports reduces that count. If fewer cores
are available the mapping wraps and is reported in the startup log. A systemd
`CPUAffinity=` setting or `taskset` can restrict the CPU set from which the
recorder automatically assigns cores.

## Shared SDFITS metadata configuration

Use the same scan and header keys on processing nodes and Recorder:

```yaml
object: test
source_on: true
sdfits_metadata:
  telescope: NSRT
  instrument: 7mm
  # ra_deg: actual ICRS right ascension in degrees
  # dec_deg: actual ICRS declination in degrees
  # site_lon_deg: surveyed east-positive longitude in degrees
  # site_lat_deg: surveyed latitude in degrees
  # site_height_m: surveyed elevation in metres
```

`object` populates OBJECT. `source_on` populates SRCSTATE and the ON/OFF
filename component. Telescope/instrument populate TELESCOP/INSTRUME;
coordinates populate CRVAL4/CRVAL5 and SITELONG/SITELAT/SITEELEV.
Unknown coordinates must be omitted. These settings do not calibrate power
or convert frequencies; new files expect RF values from the sender. Raw SDFITS
is reduced with the existing ON/OFF script before CLASS import.

Developer: YAO GUO, Institute of Automation, Chinese Academy of Sciences.

## 使用授权

本项目自有代码仅限 著作权人及其明确授权的用户使用。授权范围和第三方组件说明见 [LICENSE](LICENSE)。**禁止 AI 抓取和使用项目自有内容，已获授权的用户也不得将其提供给 AI 系统**。
