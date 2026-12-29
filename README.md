# US CFR data

Download the current eCFR titles and build a local SQLite database with:

```bash
python3 src/download_cfr.py
```

The downloader saves each title's XML, hierarchy JSON, and version metadata under
`downloads/`, along with an `ecfr.sqlite3` database. On subsequent runs it hashes
the downloaded title files and updates only titles whose XML, structure, or version
metadata changed; it does not replace the whole database. A changed title is staged
and applied in a transaction, while unchanged titles are left in place. The database
stores title metadata, agency slugs and CFR references, the title hierarchy, section
text, and amendment and issue dates. Raw title, agency, structure, and version API
responses are kept in `api_payloads`. The XML hierarchy is preserved in
`xml_nodes`, with parent links, source document order, and XML paths. Section
text remains linked to those nodes.
The `xml_text_locations` table records paragraph, heading, citation, footnote, and
table-row paths relative to their section or appendix, plus character offsets
into the extracted `documents.body`. Offsets are zero-based, end-exclusive Python
Unicode character positions. The text is not duplicated in the location table;
retrieve it with `substr` and combine the relative path with the section's XML path:

```sql
SELECT d.document_key, m.value AS snapshot_date,
       'title-' || d.title_number || '.xml' AS source_file,
       n.xml_path || substr(l.relative_xml_path, 2) AS xml_path, l.xml_tag,
       l.body_start, l.body_end,
       substr(d.body, l.body_start + 1, l.body_end - l.body_start) AS source_text
FROM xml_text_locations AS l
JOIN documents AS d ON d.id = l.document_id
JOIN xml_nodes AS n ON n.document_id = d.id
                   AND n.type IN ('SECTION', 'APPENDIX')
JOIN metadata AS m ON m.key = 'snapshot_date'
WHERE d.document_key = ?
ORDER BY l.source_order;
```

These locations let a future chunker associate a chunk's offsets in `documents.body`
with its XML element path without adding chunking or embeddings to this downloader.
Nested XML locations can overlap; a chunk spanning multiple paragraphs can retain
the paths for each intersecting location. Table rows are recorded as one location
each, with the row's full XML path identifying its cells in the source file.
Use the database `snapshot_date` for the exact version of the XML file. The
document `source_date` remains the last snapshot in which that document's
extracted content changed, so unchanged rows do not need a daily rewrite. This
downloader does not create vector chunks or embeddings.
The full-text index covers structure labels and section text.

Each run compares the downloaded XML, structure JSON, and version JSON hashes
with the last applied files. It stages only changed titles, then updates,
inserts, or removes only the affected document rows inside a transaction. It
refreshes the XML hierarchy rows for a changed title so paths remain current;
unchanged document IDs and text rows stay in place. FTS triggers keep the search
index synchronized with document inserts, updates, and removals. Agency links
are rebuilt only when agency metadata changes.

The `sync_changes` table compares changed-title content with the previous SQLite
data and tags each changed hierarchy item as `NEW`, `CHANGED`, or
`REMOVE`. It stores the old state for changed or removed items; the new state is
available by joining `sync_changes.document_key` to `documents.document_key`.
Added items have no old state, and removed items have no current document row.
The `pending_changes` view joins those states for downstream processing:

```sql
SELECT change_tag, document_key, title_number, document_type, identifier,
       old_state_json, new_document_id, new_label, new_body, new_path_json
FROM pending_changes
ORDER BY title_number, document_type, identifier;
```

After the other project successfully uploads a change, mark it as consumed:

```sql
UPDATE sync_changes
SET upload_status = 'uploaded'
WHERE document_key = ?;
```

The next daily run removes acknowledged tags. Unacknowledged tags are coalesced
against the newest download, keeping only the original old state and latest new
state; if a pending change is reversed before upload, its tag is cleared. This
keeps the feed bounded to one outstanding old/new comparison per item rather than
storing a full snapshot history.

For a persistent audit list, `change_log` appends one row for each document that
actually changed between snapshots. It is not cleared when upload tags are
acknowledged, and it contains no rows for unchanged documents. It records the
change type, changed fields, old/new labels and hierarchy, and old/new text hashes;
it does not duplicate full section text. View the log with:

```sql
SELECT snapshot_date, change_tag, title_number, document_type, identifier,
       changed_fields_json, old_label, new_label,
       old_path_json, new_path_json, old_body_sha256, new_body_sha256
FROM change_log
ORDER BY change_id DESC;
```

To read section text in the original title order, join each XML node to its text:

```sql
SELECT n.title_number, n.identifier, n.heading, d.body
FROM xml_nodes AS n
JOIN documents AS d ON d.id = n.document_id
WHERE n.type = 'SECTION'
ORDER BY n.title_number, n.source_order;
```

To apply any changes in files already in `downloads/` without fetching the titles
again, run:

```bash
python3 src/download_cfr.py --build-database-only
```

Search the local database by text and agency:

```bash
python3 src/search_ecfr_db.py "emissions" --agency-slugs environmental-protection-agency
```

The search command also accepts `--date`, `--last-modified-after`,
`--last-modified-on-or-after`, `--last-modified-before`, and
`--last-modified-on-or-before`, all using `YYYY-MM-DD`. The database contains one
eCFR snapshot, so `--date` must match the snapshot date printed by the downloader.
Modification filters use each section's latest issue date, falling back to its
amendment date when no issue date is available.

## CFR vectorization and upload

The CFR pipeline reads the extracted text and hierarchy from
`downloads/ecfr.sqlite3`; it does not use the FAA manifests, metadata, or text
extraction stages. To estimate the initial workload without embedding or
uploading anything, run:

```bash
python3 -m src_uploader.start_cfr --estimate-only
```

To download the latest snapshot, apply it to the CFR database, then vectorize
and upload changes:

```bash
python3 -m src_uploader.start_cfr
```

If the downloader has already run, use `--skip-download` to resume vectorization
and uploads from the current local database. The default tracking database is
`downloads/ecfr_vectors.sqlite3`; vectors are stored there as compact float32
blobs along with chunk text, source locations, hashes, and retryable stage
statuses. The CFR source database stays separate.

The CFR pipeline uses the existing `GROUP_UUID` and `QDRANT_COLLECTION`
settings in the project-root `.env`. `CFR_QDRANT_VECTOR_NAME` selects the dense
vector when the target collection has multiple named dense vectors.
`CFR_QDRANT_SPARSE_VECTOR_NAME` sets the sparse BM25 vector name and defaults to
`QDRANT_SPARSE_VECTOR_NAME` (`text-sparse` by default). `QDRANT_SPARSE_MODEL`
defaults to `Qdrant/bm25`. The uploader adds that named sparse vector to the
existing collection with Qdrant's IDF modifier, then stores it beside each
chunk's dense vector. A vector configuration change queues existing chunks for
upload again without regenerating their dense embeddings.

The pipeline embeds nonempty `section` and `appendix` text. Each chunk's
embedding input includes its title, structural headings, citation, and agency
names followed by the chunk text. Structural rows with no text are not embedded
on their own. Qdrant stores both the dense embedding and a sparse BM25 vector
computed from the chunk text, along with the chunk text and fields useful for
search and filtering: `metadata_group` (`CFR`), title number, document type,
section or appendix value, subtitle/chapter/subchapter/part/subpart, and the
Cosmos item ID. It does not store the redundant `identifier` field or paragraph
XML paths. The uploader creates a keyword payload index for `metadata_group`
along with the other filter indexes. The section hierarchy and Blob reference
are in Cosmos rather than repeated in every Qdrant payload.

Set `CFR_MAX_CHUNKS` in `.env` to cap a trial run; `0` (the default) means no
cap. For example, `CFR_MAX_CHUNKS=100` embeds and uploads at most the first 100
chunks in stable title/document order. The pipeline still uploads all Part-level
and standalone XML fragments plus CFR group metadata, while Cosmos source
records are limited to documents with selected chunks. It still scans the full corpus to prepare local chunk records
before applying the cap. Changing this setting re-evaluates the selection,
uploads newly selected chunks, and removes points that are no longer selected.

Cosmos receives one source item per section or appendix. Each item contains
`id`, `groupID`, `documentType` (`CFR`), `fullName` (`U.S. Code of Federal
Regulations`), and `documentName` (the XML filename without the group prefix).
`xmlHierarchy` contains the applicable CFR identifiers; `fullNameXmlHierarchy`
contains the corresponding XML headings, with the same keys. The Blob path is
formed from `groupID` and `documentName`; the Blob container comes from backend
configuration. Each Title has its own deterministic `groupID`, derived from
`GROUP_UUID`. The item does not duplicate chunk locations or other source
metadata. Qdrant's `cosmos_id` resolves the Cosmos item, whose `xmlHierarchy`
gives the section-level location in its XML fragment.

The Cosmos document-groups container has one CFR group item per Title. Its CFR
metadata entry has `metadata_group: "CFR"` and `metadata_subgroup: "Title N"`
to identify the Title represented by that entry. Each keeps the existing
general/specific metadata shape and uses CFR identifiers. Its hierarchy covers
Title, Subtitle, Chapter, Subchapter, Part, Subpart, and Section. Sections are
nested beneath their Subpart when one exists; when an optional level is absent,
the tree skips it and nests the Section under the nearest available parent.
The specific content-type filters include CFR Sections and CFR Appendices.
Agency filters are omitted. Other metadata groups on the legacy shared group
item are preserved when it is retired.

Each title XML file is split into Part-level XML fragments and uploaded directly
under that Title's group prefix, with no subfolders. Each fragment retains its
Title, Subtitle, Chapter, and other ancestor wrappers and headings. Sections or
appendices without a Part ancestor become individual fragments. Unchanged fragments reuse their
content-addressed Blobs. Changed fragments get new names, and replaced Blobs are
removed only after active Cosmos items and Qdrant points have been updated.
The XML remains private in Blob Storage. A frontend should request a short-lived
SAS URL or a rendered excerpt through its backend; it should not contain the
storage connection string. It can use the Qdrant `cosmos_id` to fetch the Cosmos
source item, build the Blob path from `groupID` and `documentName`, and use
`xmlHierarchy` to locate the relevant section in the XML fragment.

Each title group's general CFR filters use the CFR hierarchy identifiers, so
Title values are `1`, `2`, and so on. Section choices are scoped to the title
group. Each Cosmos source item stores the section hierarchy including Subject
Group. Qdrant stores chunk text and searchable/filterable section-level fields
without paragraph paths.

The first run processes all text-bearing sections and appendices. Later runs
use the CFR database's `sync_changes` feed, re-embedding changed text while
refreshing metadata-only changes without an embedding request. Removed sections
have their Qdrant points and Cosmos items deleted. A change is acknowledged in
`sync_changes` only after its title's upload stages succeed; failed work remains
available for a retry. The sidecar database can grow by multiple gigabytes for
the full corpus because it retains the chunk text and dense vectors.
