# Data sources

All data is Queensland Government open data from data.qld.gov.au.
Raw files are not committed to this repo; they live in the Databricks
volume `bronze.landing`. Check each dataset page's licence before use and
attribute it here.

| File | Department | Period | Dataset page | Licence | Downloaded |
|---|---|---|---|---|---|
| `dhlgppw-contract-disclosure-report-2025-financial-year-version-5.csv` | Housing (DHLGPPW: Housing, Local Government, Planning and Public Works) | 2025 financial year; latest award 31/10/2024 (note 1) | [page](https://www.data.qld.gov.au/dataset/contract-disclosure-report-department-of-housing/resource/9aa68c1b-10f8-4a26-8e6d-53f2171d9e4f) | [Creative Commons Attribution 4.0](https://creativecommons.org/licenses/by/4.0/) | 17/12/2026 |
| `2024-25-contract-disclosure-report.csv` | Environment, Tourism, Science and Innovation (DETSI) | 2024–25 financial year | [page](https://www.data.qld.gov.au/dataset/detsi-contract-disclosure-report/resource/44cf146d-bb0c-4ce6-afab-5b207384c316) | [Creative Commons Attribution 4.0](https://creativecommons.org/licenses/by/4.0/) | 17/12/2026 |
| `contract-disclosure-qps-igem-2024.csv` | Queensland Police Service (QPS) and IGEM | "2024" on the page; awards from 03/07/2023 to 28/06/2024 | [page](https://www.data.qld.gov.au/dataset/contract-disclosure-qps-igem/resource/eaf99102-a77c-4a54-97f0-9d8235382527) | [Creative Commons Attribution 4.0](https://creativecommons.org/licenses/by/4.0/) | 17/12/2026 |
| `contract-disclosure-extract-jan-jun-2024-dec-final.csv` | Energy and Climate (DEC) | 2023/24 on the portal; January to June 2024 in the file name | [page](https://www.data.gov.au/data/dataset/department-of-energy-and-climate-contract-disclosure-reporting/resource/b69c6852-ccd2-479a-9f4f-e87e91894506) | [Creative Commons Attribution 4.0](https://creativecommons.org/licenses/by/4.0/) (note 2) | 17/12/2026 |

## Notes

- Contract disclosure reports list awarded contracts over $10,000.
- Each department publishes its own layout: column names, date formats and
  value formats differ. Conforming them is the silver layer's main job.

1. The Housing page says its data only covers 01/11/2024 to 30/06/2025 and that
   earlier contracts are in the DHLGPPW 2025 report. This file is that earlier
   report: its awards run from 09/02/2018 to 31/10/2024.
2. data.gov.au blocked the automated check of the Energy page (HTTP 403). The
   licence comes from the same dataset on the
   [Queensland portal](https://www.data.qld.gov.au/dataset/department-of-energy-and-climate-contract-disclosure-reporting),
   read through its API. The resource ID and file name there match this file.
