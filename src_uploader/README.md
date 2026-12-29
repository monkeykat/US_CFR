# CFR and FAA ingestion scripts

## CFR vectorization and upload

The CFR pipeline reads the hierarchy and extracted text from the project's
`downloads/ecfr.sqlite3`. It skips FAA manifests, PDF/text extraction, and
FAA-specific metadata. See the project [README](../README.md#cfr-vectorization-and-upload)
for the CFR data model, Blob/XML frontend flow, and update behavior.

Estimate the initial local workload without making embedding or upload requests:

```bash
python3 -m src_uploader.start_cfr --estimate-only
```

Run download, incremental SQLite update, vectorization, and uploads:

```bash
python3 -m src_uploader.start_cfr
```

CFR Qdrant points include both dense embeddings and sparse BM25 vectors. The
sparse vector uses `CFR_QDRANT_SPARSE_VECTOR_NAME` (defaulting to
`QDRANT_SPARSE_VECTOR_NAME`, then `text-sparse`) and `QDRANT_SPARSE_MODEL`
(`Qdrant/bm25` by default). The uploader configures the named sparse vector
with Qdrant's IDF modifier and re-uploads existing points when those vector
settings change.

If the downloader already ran, resume from the current local database:

```bash
python3 -m src_uploader.start_cfr --skip-download
```

Check whether a selected CFR source item exists in the configured Cosmos target
without changing remote data:

```bash
python3 -m src_uploader.check_cfr_cosmos
```

The CFR vector ledger is `downloads/ecfr_vectors.sqlite3` by default. Its
location, chunk size, overlap, embedding model, Qdrant collection, and service
settings are configured by project-root `example.env` variables. The CFR
pipeline uses the existing `GROUP_UUID` and `QDRANT_COLLECTION` settings.
`GROUP_UUID` is the namespace used to derive stable Title-specific group IDs. Set
`CFR_COSMOS_DATABASE` and `CFR_COSMOS_DOCS_CONTAINER` for its Cosmos destination
(default to `document-db` / `document-docs`, separate from the FAA settings). Set
`CFR_MAX_CHUNKS` to a positive number
for a limited embedding/Qdrant trial; `0` means unlimited. That limit still
uploads all split CFR XML blobs and group metadata, while Cosmos source records
are limited to documents with selected chunks. Runtime credentials are read from
the project-root `.env` file. Each Title has a distinct group ID used for its
document-group item, Cosmos source items, and Blob prefix. Title XML blobs are
split into Part-level XML fragments stored directly under
`{TITLE_GROUP_ID}/`, with no nested folders. Each fragment keeps the XML wrappers
and headings for its Title, Subtitle, Chapter, and other ancestors. Sections or
appendices without a Part ancestor are stored as their own fragments. Replaced fragments are removed after Cosmos
items have been updated to reference the new blob names.

The remaining sections below describe the imported FAA pipeline. Its FAA
metadata is not used by the CFR runner.

This folder contains the FAA preprocessing, embedding, and upload pipeline. It
reads FAA JSON manifests and downloaded files, extracts or reuses their text,
creates chunks and OpenAI embeddings, and uploads document records to Cosmos,
chunk vectors to Qdrant, and original files to Azure Blob Storage. SQLite tracks
each file's progress and errors.

## Run the pipeline

From the project root, run:

```bash
python -m src_uploader.start_faa
```

The launcher runs setup, text extraction, chunking/embedding, Cosmos group
filter aggregation, Qdrant upload, Blob upload, and Cosmos document upload in
order. Cosmos document items are created after Blob upload succeeds. It reads
OpenAI, Qdrant, Cosmos, and Azure Blob settings from the project's root `.env`
file.

To rebuild completed text and embeddings and re-upload completed items:

```bash
python -m src_uploader.start_faa --rebuild
```

Each stage can also be run by itself:

```bash
python3 -m src_uploader.setup_faa
python3 -m src_uploader.extract_text_faa
python3 -m src_uploader.chunk_embed_faa
python3 -m src_uploader.cosmos_group_filters_faa
python3 -m src_uploader.upload_qdrant_faa
python3 -m src_uploader.upload_blob_faa
python3 -m src_uploader.upload_cosmos_faa
python3 -m src_uploader.reset_qdrant_upload_status
```

Delete qdrant points:

```bash
python3 -m src_uploader.delete_qdrant_points
```

Delete all Cosmos document items from `COSMOS_DOCS_CONTAINER`:

```bash
python3 -m src_uploader.delete_cosmos_documents
```

The extraction and embedding scripts accept `--rebuild` when run separately.
The extraction script also accepts `--file PATH` to process one matched source
file. The Cosmos, Qdrant, and Blob upload scripts accept `--force` to process
completed items again. The launcher passes `--force` to these upload scripts
when `--rebuild` is set.

Setup creates `src_uploader/faa_ingestion.sqlite3` if it does not exist. The database
records manifest metadata, matched files, stage statuses, output paths, upload
results, and errors. During processing, each stage prints each file's position
and remaining file count, then reports its processing steps. Embedding also
reports its OpenAI request batches.

## Inputs and file matching

Settings are in [config_faa.py](config_faa.py). Paths are relative to the
project root by default. For each enabled entry in `DOCUMENT_TYPES`, setup
loads the matching `<TYPE>.json` file under `JSONS_FOLDER` and reads its
`documents` list. It uses each item's `documentGuid` to match all files whose
names begin with that GUID in the corresponding input type folder. For
example, `Jsons/FAA/AC.json` maps to `Input/FAA/AC/`.

Only types set to `True` in `DOCUMENT_TYPES` are processed. Missing manifests
and malformed manifest entries are recorded as setup errors. Manifest records
without a local matching file are skipped because the full FAA manifests can
contain documents that are not downloaded into `INPUT_FOLDER`.

## Text extraction

Extracted text is stored under `TXT_FOLDER`, preserving the input folder tree
and replacing the source extension with `.txt`.

- **PDF:** PDFs are not read or OCRed here. Their corresponding text file must
  already exist under `InputTXT` with the same relative path and a `.txt`
  extension. The existing text is left unchanged. A missing text file is
  recorded as an extraction error.
- **DOCX:** Text is read from the Word document. LibreOffice is used to render
  page boundaries when available; otherwise explicit page breaks in the DOCX
  are used.
- **DOC:** Text is converted using an available `libreoffice`/`soffice`,
  `textutil`, or `antiword` executable. LibreOffice provides page boundaries;
  the text converters preserve page breaks when they emit them.
- **HTM, HTML, XML:** Markup is stripped. Recognizable page markers are kept
  when present.
- **XLSX:** Cell text is extracted row by row. `XLSX_PAGE_SIZE` controls how
  many rows are grouped into each output page.

Source integrity is checked before existing extraction results are reused.
Corrupt or unreadable inputs, and legacy `.doc` conversions that return binary
data instead of readable text, are marked as extraction failures and skipped
by embedding and Blob upload.

Generated text files start with the source filename, followed by page markers
in the form `=== Page 1 ===`. The chunking stage ignores the filename line and
does not embed page marker lines.

## Chunking, embeddings, and metadata

`CHUNK_BY` can be `Chunks` or `Pages`. `Chunks` uses `CHUNK_SIZE` characters
with `OVERLAP_SIZE` characters of overlap. `Pages` makes one chunk per page.
`MAX_CHUNKS_PER_FILE` caps chunks per file; files over the cap are marked in
the `chunk_limit_exceeded` database column and skipped before any embedding
request is made. The measured count is stored in `chunk_count`. If the cap is
later raised to include a previously skipped file's recorded count, the next
normal run retries that file automatically. Each chunk is embedded using
`OPENAI_EMBEDDING_MODEL` and the OpenAI API.

For each text file, the pipeline writes a JSON file under `OUTPUT_VECTORS`,
preserving the same folder tree. Each JSON contains the source filename, a UUID,
the configured FAA metadata and filters from `metadata.json`, and its chunks.
Each chunk stores its text, vector, sequence number, and starting and ending
page numbers. A prior UUID is preserved when that vector JSON is rebuilt.

Filter values are deduplicated within each filter entry. `_EMPTY_` values are
removed; Part Number values keep only the number, Sub Part values keep only the
letter, and Section Number values keep only the section number. Values are
sorted alphabetically without regard to case in vector JSON and at every level
of the nested Cosmos group filter hierarchy. General and specific filters are
stored as sibling fields in each vector JSON.

## Uploads

- **Cosmos group filters:** Reads metadata for successfully embedded local FAA
  documents and aggregates unique filter values for each metadata definition.
  `metadata_specific` is stored as an object containing its `display_name` and
  an `include_vector_db` array of document type definitions.
  General filter values can set their `initial_on` boolean through each filter
  definition's `initial_on_true` and `initial_on_false` value lists.
  Each definition's `values` is an array of objects with `name` and `sub`. A
  non-leaf `sub` contains the child definition's `name`/`names`,
  `display_name`, any other definition options such as `show_display_name`, and
  nested `values`; leaf values use `sub: []`. Other metadata options on the
  `metadata_specific` object and document type definitions are preserved too.
  It upserts the FAA entry in the Cosmos group's `metadata` array while
  preserving entries for other metadata groups. The group item uses `GROUP_UUID`
  as its `id`.
- **Cosmos documents:** Upserts one item per successfully uploaded Blob file to
  `COSMOS_DOCS_CONTAINER`. Each item includes a stable per-file `id`,
  `documentGuid`, `documentType`, `fullName` (from the matching document type
  in `metadata.json`), `groupID`, `title`, `documentNumber`, and `documentName`
  (the filename component of that file's Blob name).
  `fileUUIDs` contains that file's vector JSON UUID when it was embedded, so a
  Qdrant payload's `uuid` can be resolved to the corresponding Cosmos item. The
  stage runs after Blob upload and omits files whose Blob upload did not
  succeed. After migrating from the earlier one-item-per-GUID format, delete
  the old Cosmos document items and rerun this stage with `--force` to recreate
  one item per uploaded file.
- **Qdrant:** Uploads one point per chunk to the configured existing
  `QDRANT_COLLECTION`. Each point contains its existing dense vector and a
  sparse BM25 vector generated from chunk text by FastEmbed's `Qdrant/bm25`
  model. Set `QDRANT_VECTOR_NAME` if the collection has multiple named dense
  vectors. `QDRANT_SPARSE_VECTOR_NAME` names the sparse vector and defaults to
  `text-sparse`; `QDRANT_SPARSE_MODEL` selects the sparse model and defaults to
  `Qdrant/bm25`. The uploader adds the sparse vector definition to the existing
  collection with the IDF modifier and refreshes prior points when its vector
  settings change. Point IDs are deterministic so retries update the same
  points.
  Payloads contain the document UUID, its `cosmos_id` reference, chunk number,
  page range, chunk `text`, and the existing `specific_filters` array. They
  also contain `document_type`, `metadata_group`, and a `metadata_general`
  array of per-document filter definitions with `display_name`, `values`, and
  nested `sub` values. Specific metadata remains in the `specific_filters` array; no separate
  `metadata_specific` field is added. Empty `sub` arrays are omitted. General
  source names and section-level fields are omitted, as is the redundant flat
  `general_filters` array from vector JSON. If a file is re-embedded with fewer
  chunks, stale points for that file are removed after its current points are
  uploaded. Run this stage with `--force` to add `cosmos_id` to points that
  were already uploaded.
  Run `python -m src_uploader.qdrant_payload_indexing` to create any missing keyword
  indexes for these filter fields in the existing collection.
- **Azure Blob Storage:** Uploads the original source file as
  `{GROUP_UUID}/{filename}` to `AZURE_STORAGE_CONTAINER`. For successfully
  embedded files, it also uploads the corresponding vector JSON beneath
  `{GROUP_UUID}_Jsons/`, preserving the `OUTPUT_VECTORS` subfolder structure.
  JSON Blob metadata includes `group_id`, `document_id`, and `artifact_type`.
  A source file is uploaded only after successful integrity checking and text
  extraction; files without a vector JSON still upload their source file.

The upload stages use `qdrant_status`, `cosmos_status`, and `blob_status` with
matching error and result columns in SQLite. Completed uploads are skipped on
normal runs; failures are retried on the next run. Each stage can also be run
independently with the commands above.

To make the normal Qdrant uploader retry every file row, run
`python -m src_uploader.reset_qdrant_upload_status` and confirm with `RESET QDRANT`.
This resets local SQLite upload statuses only; the Qdrant uploader still only
processes rows whose setup, extraction, and embedding stages succeeded.
