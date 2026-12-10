# Australian Business Register (ABR) Range-Indexed Lookup

Automated weekly open-data index built from the official Australian Government **ABN Bulk Extract** on [data.gov.au](https://data.gov.au/data/dataset/abn-bulk-extract).

Designed for fast, zero-database-bloat HTTP `Range` lookups of Australian Business Numbers (ABNs), active/cancelled status, GST registration status, ACN, entity types, DGR charity status, and active business names.

## Data Source & Attribution

- **Source:** Australian Business Register (ABR) ABN Bulk Extract via [data.gov.au](https://data.gov.au/data/dataset/abn-bulk-extract) (Commonwealth of Australia)
- **License:** [Creative Commons Attribution 3.0 Australia (CC BY 3.0 AU)](https://creativecommons.org/licenses/by/3.0/au/)
- **Update cadence:** Rebuilt automatically every week via GitHub Actions after the ABR publishes fresh weekly extract files.
- **Note:** Bulk extract snapshots reflect the ABR as of the `extractDate` timestamp recorded in `manifest.json`.

## Release Assets

Each immutable weekly release (`vYYYY-MM-DD`) contains:

- `manifest.json`: Extract timestamp, record counts, official ABR entity type dictionary, and SHA-256 checksums.
- `abr-abn.v1.idx.gz`: Compact gzipped block directory (`firstAbn\tlastAbn\toffset\tlength`) for O(log N) binary search across all Active and Cancelled ABNs.
- `abr-abn.v1.dat`: Concatenated independently gzipped blocks (2,000 sorted ABN records per block, ~30 KB each) readable via standard HTTP `Range` requests (`206 Partial Content`).
- `abr-name.v1.idx.gz`: Compact gzipped block directory (`firstKey\tlastKey\toffset\tlength`) for O(log N) active Australian business and trading name prefix search.
- `abr-name.v1.dat`: Concatenated independently gzipped blocks (2,500 sorted active business name entries per block).

The `latest` release holds the current `manifest.json` pointer referencing the latest verified immutable release tag so clients never experience byte-offset races during weekly updates.
