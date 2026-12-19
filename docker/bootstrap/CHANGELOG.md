# Changelog

List of changes between bootstrap image versions. 

## [1] - 2020-12-18
### Changes
- Update bootstrap image to build binaries using golang 1.15

## [2] - 2021-06-21
### Changes
- Update build to golang 1.16

## [3] - 2021-08-18
### Changes
- Update build to golang 1.17

## [4] - 2022-01-18
### Changes
- Import new keys after Oracle rotated the PGP keys for their APT repository for MySQL 8.0+.

## [5] - 2022-03-15
### Changes
- Update build to golang 1.18

## [6] - 2022-04-15
### Changes
- Update build to golang 1.18.1
 
## [7] - N/A
- Skipped because new images did not change `bootstrap-version` in `test.go`

## [8] - 2022-04-22
### Changes
- Update versions of zookeeper and consul
- Get `make tools` working on M1 mac

## [9] - 2022-06-02
### Changes
- Update build to golang 1.18.3

## [10] - 2022-07-13
### Changes
- Update build to golang 1.18.4

## [11] - 2022-08-31
### Changes
- Update build to golang 1.18.5

## [12] - 2022-10-14
### Changes
- Update build to golang 1.18.7

## [13] - 2022-12-08
### Changes
- Update build to golang 1.19.4

## [14] - 2023-02-21
### Changes
- Update build to golang 1.20.1

## [16] - 2023-03-24
### Changes
- Update build to golang 1.20.2

## [17] - 2023-04-05
### Changes
- Update build to golang 1.20.3

## [18] - 2023-05-09
### Changes
- Update build to golang 1.20.4

## [19] - 2023-06-07
### Changes
- Update build to golang 1.20.5

## [20] - 2023-08-03
### Changes
- Bump all images to bullseye base image

## [21] - 2023-08-25
### Changes
- Update build to golang 1.21.0

## [22] - 2023-09-07
### Changes
- Update build to golang 1.21.1

## [23] - 2023-10-05
### Changes
- Update build to golang 1.21.2

## [24] - 2023-10-10
### Changes
- Update build to golang 1.21.3

## [25] - 2023-11-08
### Changes
- Update build to golang 1.21.4

## [26] - 2023-12-06
### Changes
- Update build to golang 1.21.5

## [27] - 2024-01-10
### Changes
- Update build to golang 1.21.6

## [28] - 2024-02-07
### Changes
- Update build to golang 1.22.0

## [29] - 2024-03-05
### Changes
- Update build to golang 1.22.1

## [30] - 2024-04-01
### Changes
- Move the bootstrap phase to the common image so other Dockerfiles don't have to rely on the version based tags.

## [31] - 2024-04-03
### Changes
- Update build to golang 1.22.2

## [32] - 2024-05-07
### Changes
- Update build to golang 1.22.3

## [33] - 2024-06-05
### Changes
- Update build to golang 1.22.4

## [34] - 2024-07-02
### Changes
- Update build to golang 1.22.5

## [35] - 2024-08-14
### Changes
- Update build to golang 1.23.0
- MySQL57 and Percona57 tags will be removed thereafter

## [36] - 2024-09-05
### Changes
- Update build to golang 1.23.1

## [37] - 2024-10-04
### Changes
- Update build to golang 1.23.2

## [38] - 2024-11-10
### Changes
- Update build to golang 1.23.3

## [39] - 2024-12-04
### Changes
- Update build to golang 1.23.4

## [40] - 2025-01-17
### Changes
- Update build to golang 1.23.5

## [41] - 2025-01-15
### Changes
- Update base image to bookworm
- Add MySQL84 image

## [42] - 2025-02-14
- Update build to golang 1.24.0


## [43] - 2025-03-04
### Changes
- Update build to golang 1.24.1

## [44] - 2025-04-02
### Changes
- Update build to golang 1.24.2

## [45] - 2025-05-07
### Changes
- Update build to golang 1.24.3

## [46] - 2025-06-06
### Changes
- Update build to golang 1.24.4

## [47] - 2025-08-25
### Changes
- Update build to golang 1.25.0

## [48] - 2025-09-04
### Changes
- Update build to golang 1.25.1

## [49] - 2025-10-14
### Changes
- Update build to golang 1.25.3

## [50] - 2026-01-19
### Changes
- Update build to golang 1.25.6

## [51] - 2026-01-30
### Changes
- Upgrade Zookeeper to v3.9.4 (using prebuilt binaries)
- Upgrade etcd to v3.6.7
- Remove toxiproxy
- Remove consul from bootstrap build
- Remove chromium and xvfb (no longer needed after vtctld2 web tests removal)
- Remove percona-telemetry-agent from Percona images (CVE-2025-22871)
- Use default-jdk-headless instead of default-jdk (removes ~50 CVEs from GUI libs)
- Add SHA256 checksum verification for downloaded tools
- Exclude Go module cache from image
- Remove Maven from base image (CVE-2024-47554)

## [52] - 2026-02-08
### Changes
- Update build to golang 1.25.7

## [53] - 2026-02-11
### Changes
- Update build to golang 1.26.0

## [54] - 2026-03-10
### Changes
- Update build to golang 1.26.1
- Use default-jre-headless instead of default-jdk-headless. A full Java Development Kit is not needed.


## [55] - 2026-04-09
### Changes
- Update build to golang 1.26.2

## [56] - 2026-05-08
### Changes
- Update build to golang 1.26.3

## [57] - 2026-06-16
### Changes
- Update build to golang 1.26.4

## [58] - 2026-07-08
### Changes
- Update build to golang 1.26.5

## [59] - 2026-08-15
### Changes
- Update build to golang 1.26.6

## [60] - 2026-08-21
### Changes
- Update build to golang 1.27.0

## [61] - 2026-09-04
### Changes
- Update build to golang 1.27.1

## [62] - 2026-10-09
### Changes
- Update build to golang 1.27.2

## [63] - 2026-10-21
### Changes
- Update build to golang 1.27.3

## [64] - 2026-11-11
### Changes
- Update build to golang 1.27.4

## [65] - 2026-12-14
### Changes
- Update build to golang 1.27.5

## [66] - 2026-12-19
### Changes
- Update build to golang 1.28rc1
